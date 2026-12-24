"""Pre-paste refusals and stale question notices must not stop durable queues."""
from __future__ import annotations

import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telegram.error import NetworkError, TimedOut

from starling.bot import Bridge
from starling.config import Config
from starling.i18n import tr
from starling.starling import StarlingClient, StarlingControlNotSent
from test_attachment_queue import FakeBot


class ControlQuestionRetryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.config = Config(
            telegram_bot_token="test", allowed_user_id=1,
            starling_bin=Path("/bin/false"), data_dir=Path(self.directory.name) / "data",
            groq_api_key="test", groq_base_url="https://example.invalid",
            groq_model="test", max_voice_seconds=1200,
            max_voice_bytes=1024, poll_seconds=1,
        )
        self.bridge = Bridge(self.config)
        self.addCleanup(lambda: self.bridge.state.close())
        self.bridge.state.set_owner_chat(1)
        self.bot = SimpleNamespace(send_message=AsyncMock())

    def control_delivery(self, kind="effort", value="high"):
        self.bridge.state.claim_attachment(
            1, "s-one", "", f"/{kind}", json.dumps({"kind": kind, "value": value}),
            1, file_id=None, kind="control",
        )
        self.bridge._inspect_ready = AsyncMock(return_value={
            "id": "s-one", "claude": {"status": "idle"},
        })
        self.bridge._snapshot_for_info = Mock(return_value=None)
        self.bridge._transcript_for_info = Mock(return_value=None)
        self.bridge._wait_control_result = AsyncMock(return_value=(True, "Effort high"))
        self.bridge._audit_control_result = AsyncMock(return_value=True)
        delivery = self.bridge.state.prepare_attachment_delivery("s-one", force=True)
        # Preflight owns a pending row; Bridge claims immediately before starling.
        return delivery

    @staticmethod
    def process(stderr=b"", rc=0):
        # Exercise the real StarlingClient error boundary without running tmux or
        # touching any live helper state. Every mocked child has completed.
        return SimpleNamespace(
            returncode=rc, communicate=AsyncMock(return_value=(b"", stderr)),
        )

    async def test_pre_paste_modal_or_draft_refusal_waits_then_delivers(self):
        delivery = self.control_delivery()
        refused = self.process(
            b"Claude input is not empty or a modal dialog is open; control command was not sent\n", 3,
        )
        with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
            side_effect=[refused, self.process(), self.process()],
        )), patch.object(StarlingClient, "capture", new=AsyncMock(return_value="")):
            await self.bridge._deliver_control(delivery, self.bot)
            item = self.bridge.state.attachment_items(session_id="s-one")[0]
            self.assertEqual(item["status"], "blocked")
            self.assertIn("повторю автоматически", item["last_error"])
            self.assertIsNone(self.bridge.state.prepare_attachment_delivery("s-one"))
            retry = self.bridge.state.prepare_attachment_delivery(
                "s-one", now=time.time() + 10,
            )
            self.assertEqual(retry["id"], delivery["id"])
            await self.bridge._deliver_control(retry, self.bot)
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "delivered")

    async def test_control_recovery_gate_and_spawn_failure_prove_no_paste(self):
        client = self.bridge.starling
        client._recovery_pending.add("s-one")
        with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock()) as spawn:
            with self.assertRaises(StarlingControlNotSent):
                await client._run("control-send", "s-one", stdin=b"/compact")
            spawn.assert_not_awaited()
        client._recovery_pending.clear()
        with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
            side_effect=FileNotFoundError("helper unavailable"),
        )):
            with self.assertRaises(StarlingControlNotSent):
                await client._run("control-send", "s-one", stdin=b"/compact")

    async def test_pre_paste_compact_refusal_clears_compaction_guard(self):
        delivery = self.control_delivery("compact", "")
        transcript = Path(self.directory.name) / "transcript.jsonl"
        transcript.write_text("")
        self.bridge._inspect_idle_stable = self.bridge._inspect_ready
        self.bridge._transcript_for_info.return_value = transcript
        refused = self.process(
            b"Claude input is not empty or a modal dialog is open; control command was not sent", 3,
        )
        with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
            side_effect=[refused, self.process()],
        )):
            await self.bridge._deliver_control(delivery, self.bot)
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "blocked")
        self.assertEqual(self.bridge.state.get_setting("compact_pending:s-one"), "0")

    async def test_pre_paste_refusal_is_retryable_before_telegram_notice(self):
        delivery = self.control_delivery()
        for _ in range(2):
            self.bridge.state.defer_control_delivery(
                delivery["id"], tr("bridge.control.retry_when_free"), blocked=True,
            )

        async def notify(**kwargs):
            retry = self.bridge.state.prepare_attachment_delivery("s-one", force=True)
            self.assertIsNotNone(retry)
            self.assertEqual(retry["id"], delivery["id"])
            raise TimedOut("Telegram acknowledgement lost")

        self.bot.send_message.side_effect = notify
        self.bridge._eligible_session = AsyncMock(return_value=True)
        refused = self.process(
            b"Claude input is not empty or a modal dialog is open; control command was not sent", 3,
        )
        with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
            side_effect=[refused, self.process()],
        )), patch.object(StarlingClient, "capture", new=AsyncMock(return_value="")):
            await self.bridge._deliver_control(delivery, self.bot)
            with self.assertLogs("starling.bot", level="WARNING"):
                await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "blocked")
        self.assertTrue(self.bridge.state.attachment_batches(dirty_only=True))

    async def test_post_paste_or_unknown_helper_failure_remains_uncertain(self):
        for message, rc in (
            (b"Claude input or dialog changed before submission; Enter withheld", 4),
            (b"unexpected helper failure", 3),
            (b"unexpected helper failure", 2),
            (b"Control command is too large", 3),
            (b"Refusing an unsupported control command: changed diagnostic", 2),
            # A partial/changed diagnostic is not proof of pre-paste refusal.
            (b"control command was not sent", 3),
        ):
            with self.subTest(message=message):
                self.bridge.state.close()
                self.config.state_db.unlink()
                self.bridge = Bridge(self.config)
                delivery = self.control_delivery()
                with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
                    side_effect=[self.process(message, rc), self.process()],
                )), patch.object(StarlingClient, "capture", new=AsyncMock(return_value="")):
                    await self.bridge._deliver_control(delivery, self.bot)
                self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "uncertain")
                self.assertIsNone(self.bridge.state.prepare_attachment_delivery("s-one", force=True))

    async def test_validation_refusals_fail_visibly_and_next_text_delivers(self):
        for message in (
            b"Refusing an unsupported control command",
            b"Control command is too large",
            b"Control /model and /effort require an argument; no keys were sent",
        ):
            with self.subTest(message=message):
                self.bridge.state.close()
                self.config.state_db.unlink()
                self.bridge = Bridge(self.config)
                self.bridge.state.set_owner_chat(1)
                self.bot = FakeBot()
                delivery = self.control_delivery()
                self.bridge.state.enqueue_attachment_text("s-one", "next", telegram_message_id=2)
                self.bridge._eligible_session = AsyncMock(return_value=True)
                with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
                    side_effect=[self.process(message, 2), self.process()],
                )), patch.object(StarlingClient, "capture", new=AsyncMock(return_value="")):
                    await self.bridge._deliver_control(delivery, self.bot)
                self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "failed")
                await self.bridge._update_attachment_summaries(self.bot)
                cards = [m for m in self.bot.messages if m.reply_markup]
                self.assertEqual(len(cards), 1)
                self.assertIn(message.decode(), cards[0].text)
                remove = next(button for row in cards[0].reply_markup.inline_keyboard
                              for button in row if button.text == "Очистить очередь")
                action = self.bridge.state.consume_action(remove.callback_data.split(":", 1)[1])
                self.assertEqual(action, ("attachment_clear", {"session_id": "s-one"}))
                transcript = Path(self.directory.name) / "next.jsonl"
                transcript.write_text("")
                self.bridge._inspect_attachment_session = AsyncMock(return_value={
                    "id": "s-one", "active": True,
                    "claude": {"sessionId": "uuid-one", "transcript": str(transcript)},
                })
                self.bridge._baseline_session = AsyncMock()
                with patch.object(StarlingClient, "send", new=AsyncMock()) as send:
                    await self.bridge._deliver_attachments("s-one", now=time.time(), force=False, bot=self.bot)
                self.assertEqual(send.await_args.args[:2], ("s-one", "next"))
                self.assertEqual(self.bridge.state.attachment_items()[1]["status"], "delivered")

    def test_explicit_retry_of_failed_control_uses_new_receipt(self):
        delivery = self.control_delivery()
        self.bridge.state.finish_attachment_delivery(delivery["id"], "unsupported", permanent=True)
        item = self.bridge.state.attachment_for_message(1)
        self.bridge.state.retry_attachments("s-one", failed_ids=(item["id"],))
        retry = self.bridge.state.prepare_attachment_delivery("s-one", force=True)
        self.assertIsNotNone(retry)
        self.assertNotEqual(retry["id"], delivery["id"])
        self.assertEqual(retry["prompt"], delivery["prompt"])

    async def test_modal_wait_backoff_caps_at_three_seconds_with_one_notice(self):
        delivery = self.control_delivery()
        self.bot = FakeBot()
        self.bridge._eligible_session = AsyncMock(return_value=True)
        refused = self.process(
            b"Claude input is not empty or a modal dialog is open; control command was not sent", 3,
        )
        delays = []
        with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
            side_effect=[p for _ in range(8) for p in (refused, self.process())],
        )), patch.object(StarlingClient, "capture", new=AsyncMock(return_value="")):
            for attempt in range(8):
                now = 1000 + attempt * 100
                with patch("starling.state.time.time", return_value=now):
                    await self.bridge._deliver_control(delivery, self.bot)
                    retry = self.bridge.state._db.execute(
                        "SELECT next_attempt_at FROM attachment_deliveries WHERE id=?", (delivery["id"],),
                    ).fetchone()[0]
                    delays.append(retry - now)
                    await self.bridge._update_attachment_summaries(self.bot)
                    self.assertIsNone(self.bridge.state.prepare_attachment_delivery("s-one", now=retry - 0.01))
                    delivery = self.bridge.state.prepare_attachment_delivery("s-one", now=retry)
        self.assertEqual(delays, [2, 3, 3, 3, 3, 3, 3, 3])
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bot.edits, [])
        self.assertIn("закрытия окна", self.bot.messages[0].text)
        self.assertIn("освобождения поля", self.bot.messages[0].text)

    async def test_helper_timeout_remains_uncertain(self):
        delivery = self.control_delivery()
        timed_out = self.process()
        timed_out.communicate.side_effect = asyncio.TimeoutError
        with patch("starling.starling.asyncio.create_subprocess_exec", new=AsyncMock(
            side_effect=[timed_out, self.process()],
        )), patch.object(StarlingClient, "capture", new=AsyncMock(return_value="")), patch.object(
            StarlingClient, "_kill_process_group", new=AsyncMock(),
        ):
            await self.bridge._deliver_control(delivery, self.bot)
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "uncertain")
        self.assertIsNone(self.bridge.state.prepare_attachment_delivery("s-one", force=True))

    def question_input(self, item_id, event_id):
        payload = {"event_id": event_id, "session_id": "s-one", "index": 0,
                   "expires_at": time.time() + 300}
        return self.bridge.state.claim_attachment(
            item_id, "s-one", "", "Текст", f"Answer {item_id}", item_id,
            file_id=None, kind="text", inbox_only=True,
            question_route={"kind": "question", "payload": payload, "chat_id": 1},
        )

    async def test_closed_question_release_precedes_failed_notice_and_unblocks_next(self):
        first = self.question_input(1, "closed")
        second = self.question_input(2, "closed-too")

        async def notify(**kwargs):
            # Persistence must happen before even starting the Telegram call.
            row = next(row for row in self.bridge.state.attachment_items()
                       if row["id"] == first["id"])
            self.assertEqual(row["status"], "failed")
            raise NetworkError("offline")

        self.bot.send_message.side_effect = notify
        with self.assertLogs("starling.bot", level="WARNING"):
            await self.bridge._deliver_question_inputs(self.bot, "s-one")
        self.assertEqual(self.bridge.state.pending_question_inputs("s-one"), [])
        rows = {row["id"]: row for row in self.bridge.state.attachment_items()}
        self.assertEqual(rows[second["id"]]["status"], "failed")
        self.assertEqual(rows[first["id"]]["caption"], "Answer 1")
        self.assertEqual(self.bot.send_message.await_count, 2)

    async def test_closed_question_timed_out_notice_not_repeated_after_restart(self):
        self.question_input(1, "closed")
        received = []

        async def send_then_timeout(**kwargs):
            received.append(kwargs["text"])
            raise TimedOut("acknowledgement lost after send")

        self.bot.send_message.side_effect = send_then_timeout
        with self.assertLogs("starling.bot", level="WARNING"):
            await self.bridge._deliver_question_inputs(self.bot, "s-one")
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        await self.bridge._deliver_question_inputs(self.bot, "s-one")
        self.assertEqual(len(received), 1)
        saved = self.bridge.state.attachment_items()[0]
        self.assertEqual(saved["caption"], "Answer 1")
        self.assertEqual(saved["status"], "failed")


class SubmittedControlTests(ControlQuestionRetryTests):
    async def test_submitted_but_unconfirmed_control_does_not_hold_the_queue(self):
        # An unconfirmed model change can still have been submitted.
        delivery = self.control_delivery(kind="model", value="opus")
        self.bridge.state.enqueue_attachment_text("s-one", "next", telegram_message_id=2)

        async def submitted_unconfirmed(update, kind, value, **_kwargs):
            # As the real path: the durable claim precedes the helper.
            self.assertTrue(self.bridge.state.start_attachment_delivery(delivery["id"]))
            update._control_send_attempted = True
            update._control_submitted = True
            update._control_error = "Claude не подтвердил команду за 15 секунд."
            return False

        self.bridge._execute_control_command = submitted_unconfirmed
        self.bridge.state.set_owner_chat(1)
        self.bot = FakeBot()
        self.bridge._control_left_composer_ready = AsyncMock(return_value=True)
        with self.assertLogs("starling.bot", level="WARNING") as logs:
            await self.bridge._deliver_control(delivery, self.bot)
        self.assertIn("не подтвердил команду", "\n".join(logs.output))
        self.assertEqual([item["status"] for item in self.bridge.state.attachment_items()],
                         ["delivered", "pending"])
        self.assertIsNotNone(self.bridge.state.prepare_attachment_delivery("s-one", force=True))
        self.assertTrue(any("не подтверждён" in m.text for m in self.bot.messages))

    async def test_a_dialog_left_open_after_submit_keeps_the_unknown_outcome(self):
        # Astra 26.11: a model-switch dialog for another model may stay open.
        delivery = self.control_delivery(kind="model", value="opus")

        async def submitted_unconfirmed(update, kind, value, **_kwargs):
            self.assertTrue(self.bridge.state.start_attachment_delivery(delivery["id"]))
            update._control_send_attempted = True
            update._control_submitted = True
            return False

        self.bridge._execute_control_command = submitted_unconfirmed
        self.bridge._control_left_composer_ready = AsyncMock(return_value=False)
        await self.bridge._deliver_control(delivery, self.bot)
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "uncertain")

    async def unconfirmed_behind_busy_screen(self, kind, value):
        """23.12: Claude ran /model minutes after Enter, the one check saw no composer."""
        delivery = self.control_delivery(kind=kind, value=value)
        self.bridge.state.enqueue_attachment_text("s-one", "next", telegram_message_id=2)

        async def submitted_unconfirmed(update, kind, value, **_kwargs):
            self.assertTrue(self.bridge.state.start_attachment_delivery(delivery["id"]))
            update._control_send_attempted = True
            update._control_submitted = True
            return False

        self.bridge._execute_control_command = submitted_unconfirmed
        self.bot = FakeBot()
        self.bridge._control_left_composer_ready = AsyncMock(return_value=False)
        await self.bridge._deliver_control(delivery, self.bot)
        self.assertEqual(self.statuses(), ["uncertain", "pending"])
        # Not a live session: the pass only reaches the receipt checks.
        self.bridge._eligible_session = AsyncMock(return_value=False)
        self.bridge.registry_suspended = True

    def statuses(self):
        return [item["status"] for item in self.bridge.state.attachment_items()]

    async def queue_pass(self):
        getattr(self.bridge, "control_rechecks", {}).clear()  # the pause between checks has passed
        await self.bridge._process_attachment_queue(SimpleNamespace(bot=self.bot))

    async def test_queue_resumes_once_the_composer_is_free_again(self):
        await self.unconfirmed_behind_busy_screen("model", "opus")
        await self.queue_pass()
        self.assertEqual(self.statuses(), ["uncertain", "pending"], "still busy: nothing changes")
        self.bridge._control_left_composer_ready = AsyncMock(return_value=True)
        await self.queue_pass()
        self.assertEqual(self.statuses(), ["delivered", "pending"])
        self.assertIsNotNone(self.bridge.state.prepare_attachment_delivery("s-one", force=True))
        await self.queue_pass()
        self.assertEqual(sum("/model отправлена" in m.text for m in self.bot.messages), 1, "one notice")

    async def test_commands_that_are_not_repeatable_still_wait_for_the_owner(self):
        await self.unconfirmed_behind_busy_screen("command", "/clear")
        self.bridge._control_left_composer_ready = AsyncMock(return_value=True)
        await self.queue_pass()
        self.assertEqual(self.statuses(), ["uncertain", "pending"])

    async def test_checks_of_the_screen_are_paced(self):
        await self.unconfirmed_behind_busy_screen("effort", "high")
        for _ in range(3):
            await self.bridge._process_attachment_queue(SimpleNamespace(bot=self.bot))
        self.assertEqual(self.bridge._control_left_composer_ready.await_count, 2, "one at send, one in three passes")


if __name__ == "__main__":
    unittest.main()
