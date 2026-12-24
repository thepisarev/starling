"""Telegram admission is durable and ordered; slow delivery never owns dispatch."""
import asyncio
import json
import os
import time
import unittest
import uuid
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telegram import Update
from telegram.error import NetworkError
from starling.intake import AdmissionQueue
from telegram.ext import ApplicationHandlerStop

import test_attachment_queue as fixtures
from starling.bot import Bridge
from starling.starling import StarlingError


class ResponsiveIntakeTests(unittest.IsolatedAsyncioTestCase):
    update = fixtures.AttachmentQueueTests.update
    items = fixtures.AttachmentQueueTests.items
    asyncTearDown = fixtures.AttachmentQueueTests.asyncTearDown
    async def asyncSetUp(self):
        await fixtures.AttachmentQueueTests.asyncSetUp(self)
        self.starling.transcript = self.config.claude_projects_dir / "11111111-1111-4111-8111-111111111111.jsonl"
        self.starling.transcript.parent.mkdir(parents=True, exist_ok=True)
        self.starling.transcript.touch()
        self.starling.transcript.with_name("s-two.jsonl").touch()
        self.bridge._refresh_live_owners = AsyncMock()
        self.bridge._set_live_owners(await self.starling.list_sessions(active_only=True))
        self.bridge._sync_session_keyboard = AsyncMock()
        self.bridge.state.set_setting("session_keyboard", json.dumps({"labels": {
            "○ Two · [starling:s-two]": "s-two", "○ One · [starling:s-one]": "s-one",
        }}))
        self.bridge._schedule_attachment_summary = Mock()

    def text_update(self, number, text, *, reply_to=None):
        update = self.update(number, reply_to=reply_to)
        update.update_id = number
        message = update.effective_message
        message.document = None
        message.text = text
        message.delete = AsyncMock()
        return update

    async def receive_text(self, number, text, **kwargs):
        update = self.text_update(number, text, **kwargs)
        await self.bridge.guard(update, self.application)
        await self.bridge.text(update, self.application)
        return update

    async def test_indented_path_is_claimed_with_the_prompt_once(self):
        self.bridge._schedule_attachment_queue = Mock()
        text = "  /tmp/report.txt проверь"
        await self.receive_text(17, text)
        with self.assertRaises(ApplicationHandlerStop):
            await self.receive_text(17, text)
        self.assertEqual([item["caption"] for item in self.items()], [text.strip()])

    async def wait_workers(self):
        while self.bridge.attachment_tasks:
            await asyncio.gather(*list(self.bridge.attachment_tasks.values()))
        if self.bridge.receipt_tasks:
            await asyncio.gather(*list(self.bridge.receipt_tasks))

    async def test_switch_and_other_session_pass_slow_send_and_freeze_recipients(self):
        entered, release = asyncio.Event(), asyncio.Event()
        send = self.starling.send

        async def slow_send(session_id, *args, **kwargs):
            if session_id == "s-one" and not entered.is_set():
                entered.set()
                await release.wait()
            await send(session_id, *args, **kwargs)

        self.starling.send = slow_send
        try:
            await asyncio.wait_for(self.receive_text(1, "first"), .5)
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.wait_for(self.receive_text(2, "second"), .5)
            await asyncio.wait_for(self.receive_text(3, "○ Two · [starling:s-two]"), .5)
            await asyncio.wait_for(self.receive_text(4, "third"), .5)
            self.assertEqual(self.bridge.state.active_session(), "s-two")
            self.assertEqual([(r["session_id"], r["caption"]) for r in self.items()],
                             [("s-one", "first"), ("s-one", "second"), ("s-two", "third")])
            task = self.bridge.attachment_tasks.get("s-two")
            if task is not None:
                await asyncio.wait_for(task, 1)
            self.assertEqual(self.starling.calls[0][:2], ("s-two", "third"))
            self.assertFalse(release.is_set())
            release.set()
            await self.wait_workers()
            self.assertEqual([call[1] for call in self.starling.calls if call[0] == "s-one"], ["first", "second"])
            self.assertEqual(self.bridge.state.active_session(), "s-two")
        finally:
            release.set()

    async def test_reply_and_unknown_reply_capture_target_before_delivery(self):
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge.state.remember_route(500, "s-two")
        await self.receive_text(1, "known", reply_to=SimpleNamespace(message_id=500))
        await self.receive_text(2, "unknown", reply_to=SimpleNamespace(message_id=999, text="quote"))
        await self.receive_text(3, "○ Two · [starling:s-two]")
        self.assertEqual([r["session_id"] for r in self.items()], ["s-two", "s-one"])
        self.bridge.state.remember_route(999, "s-two")
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertCountEqual([call[:2] for call in self.starling.calls],
                              [("s-two", "known"), ("s-one", "[ответ на: «quote»]\nunknown")])

    async def test_restart_during_send_waits_for_owner_before_next_prompt(self):
        self.bridge._schedule_attachment_queue = Mock()
        await self.receive_text(1, "accepted once")
        accepted, release = asyncio.Event(), asyncio.Event()
        receipts = {}
        attempts = []
        pastes = []

        async def receipt_send(session_id, text, *, delivery_id):
            attempts.append((session_id, text, delivery_id))
            if delivery_id not in receipts:
                receipts[delivery_id] = text
                pastes.append(text)
                accepted.set()
                await release.wait()

        self.starling.send = receipt_send
        worker = asyncio.create_task(self.bridge._process_attachment_queue(self.application, force=True))
        await asyncio.wait_for(accepted.wait(), 1)
        await self.receive_text(2, "after accepted")
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge._refresh_live_owners = AsyncMock()
        self.bridge._set_live_owners(await self.starling.list_sessions(active_only=True))
        with self.assertRaises(ApplicationHandlerStop):
            await self.bridge.guard(self.text_update(1, "accepted once"), self.application)
        release.set()
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(pastes, ["accepted once"])
        self.assertEqual(len(attempts), 1)
        self.assertEqual([r["status"] for r in self.items()], ["uncertain", "pending"])
        # The bridge cannot infer whether the cancelled transport accepted the
        # prompt; its owner resolves that uncertainty before FIFO advances.
        self.bridge.state.resolve_uncertain_attachment(self.items()[0]["delivery_id"], "delivered")
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(pastes, ["accepted once", "after accepted"])
        self.assertNotEqual(attempts[0][2], attempts[1][2])
        self.assertEqual([r["status"] for r in self.items()], ["delivered", "delivered"])

    async def test_download_does_not_hold_control_intake(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def slow_download(bot, file_id, path):
            entered.set()
            await release.wait()
            path.write_bytes(b"file")

        self.bridge._save_telegram_file = slow_download
        update = self.update(1)
        update.update_id = 1
        try:
            await asyncio.wait_for(self.bridge.attachment(update, self.application), .5)
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.wait_for(self.receive_text(2, "○ Two · [starling:s-two]"), .5)
            self.assertEqual(self.bridge.state.active_session(), "s-two")
            self.assertEqual(self.items()[0]["session_id"], "s-one")
        finally:
            release.set()
            await self.wait_workers()

    async def test_uncertain_first_delivery_holds_following_prompt(self):
        self.bridge._schedule_attachment_queue = Mock()
        await self.receive_text(1, "uncertain")
        self.starling.send = AsyncMock(side_effect=StarlingError("may have pasted without acceptance proof"))
        await self.bridge._process_attachment_queue(self.application, force=True)
        await self.receive_text(2, "later")
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(self.starling.send.await_count, 1)
        self.assertEqual([r["status"] for r in self.items()], ["uncertain", "pending"])
        # The timer rechecks only the receipt. Even a forced pass above
        # cannot paste the waiting prompt while the first is uncertain.
        now = time.time()
        self.assertEqual(self.bridge.state.attachment_next_wake("s-one", now=now), now + 5)

    def question(self, event_id="question", session_id="s-one"):
        return {"event_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, event_id)), "session_id": session_id, "index": 0,
                "questions": [{"question": "Answer?"}], "expires_at": time.time() + 300}

    async def test_question_answer_survives_failed_decision_and_restart_without_duplicate(self):
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge.state.set_pending_question(self.question())
        with patch("starling.bot.write_decision", side_effect=OSError("temporary disk failure")):
            await self.receive_text(1, "answer survives")
            self.assertTrue(self.bridge.state.update_processed(1))
            row = self.items()[0]
            self.assertEqual(row["status"], "pending")
            self.assertTrue(row["inbox_only"], "older bridge must not paste question answers")
            self.bridge.state.defer_question_input(row["id"], 0)
            notices = len(self.bot.messages)
            await self.bridge._deliver_question_inputs(self.bot, "s-one")
            self.assertEqual(len(self.bot.messages), notices, "background retry must not spam the owner")
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge._set_live_owners(await self.starling.list_sessions(active_only=True))
        self.bridge.state.defer_question_input(row["id"], 0)
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(self.items()[0]["status"], "delivered")
        decision = self.config.decisions_dir / (self.question()["event_id"] + ".json")
        self.assertEqual(json.loads(decision.read_text())["content"]["answers"], {"Answer?": "answer survives"})
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertFalse(self.starling.calls)
        self.assertEqual(sum(message.text == "Ответ передан Claude." for message in self.bot.messages), 1)

    async def test_slow_interrupt_does_not_hold_session_selection(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def interrupt(session_id):
            self.assertEqual(session_id, "s-one")
            entered.set()
            await release.wait()

        self.starling.interrupt = interrupt
        try:
            await asyncio.wait_for(self.bridge.interrupt(self.text_update(1, "/interrupt"), self.application), .5)
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.wait_for(self.receive_text(2, "○ Two · [starling:s-two]"), .5)
            self.assertEqual(self.bridge.state.active_session(), "s-two")
        finally:
            release.set()
            await asyncio.gather(*self.bridge.control_tasks)

    async def test_commands_and_question_answers_pass_slow_send(self):
        entered, release = asyncio.Event(), asyncio.Event()
        send = self.starling.send

        async def slow_send(*args, **kwargs):
            entered.set()
            await release.wait()
            await send(*args, **kwargs)

        self.starling.send = slow_send
        self.bridge._show_history = AsyncMock()
        try:
            await self.receive_text(1, "slow")
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.wait_for(self.bridge.off(self.text_update(2, "/off"), self.application), .5)
            self.assertTrue(self.bridge.muted())
            await asyncio.wait_for(self.bridge.on(self.text_update(3, "/on"), self.application), .5)
            self.assertFalse(self.bridge.muted())
            self.bridge.state.set_pending_question(self.question("cancelled"))
            await asyncio.wait_for(self.bridge.cancel(self.text_update(4, "/cancel"), self.application), .5)
            self.assertIsNone(self.bridge.state.pending_question())
            self.bridge.state.set_pending_question(self.question("answered"))
            await asyncio.wait_for(self.receive_text(5, "control answer"), .5)
            self.assertIsNone(self.bridge.state.pending_question())
            self.assertFalse(release.is_set())
            self.assertTrue((self.config.decisions_dir / (self.question("answered")["event_id"] + ".json")).exists())
        finally:
            release.set()
            await self.wait_workers()

    async def test_polling_ack_waits_for_durable_admission_and_failed_intake_retries(self):
        app = self.bridge.build_application()
        queue = app.update_queue
        self.assertIsInstance(queue, AdmissionQueue)
        update = Update.de_json({"update_id": 77, "message": {
            "message_id": 77, "date": 1, "chat": {"id": 100, "type": "private"},
            "from": {"id": 1, "is_bot": False, "first_name": "Owner"}, "text": "durable",
        }}, self.bot)
        offset = 0

        async def poll_batch():
            nonlocal offset
            await queue.put(update)
            offset = update.update_id + 1

        polling = asyncio.create_task(poll_batch())
        self.assertIs(await queue.get(), update)
        await asyncio.sleep(0)
        self.assertEqual(offset, 0)
        queue.task_done()  # Simulated interrupted/failed handler: no claim.
        with self.assertRaises(NetworkError):
            await polling
        self.assertEqual(offset, 0)
        polling = asyncio.create_task(poll_batch())
        queued = await queue.get()
        self.bridge._schedule_attachment_queue = Mock()
        await self.bridge.guard(queued, self.application)
        await self.bridge.text(queued, self.application)
        self.assertTrue(self.bridge.state.update_processed(77))
        self.assertEqual(self.items()[0]["caption"], "durable")
        self.assertEqual(offset, 0)
        queue.task_done()
        await polling
        self.assertEqual(offset, 78)
        polling = asyncio.create_task(poll_batch())
        await queue.get()
        with self.assertRaises(ApplicationHandlerStop):
            await self.bridge.guard(update, self.application)
        queue.task_done()
        await polling
        self.assertEqual(len(self.items()), 1)

    async def test_old_outbound_history_is_not_replayed_by_new_intake(self):
        old = {"type": "assistant", "uuid": "old", "timestamp": "2020-01-01T00:00:00Z",
               "message": {"role": "assistant", "content": [{"type": "text", "text": "ancient answer"}]}}
        self.starling.transcript.write_text(json.dumps(old) + "\n")
        self.bridge.state.save_cursor("s-one", claude_session_id="uuid-s-one",
                                      transcript_path=str(self.starling.transcript), byte_offset=0,
                                      last_status="busy", pending=True)
        self.bridge._schedule_attachment_queue = Mock()
        await self.receive_text(1, "new prompt")
        initial_size = self.starling.transcript.stat().st_size
        send = self.starling.send

        async def checked_send(*args, **kwargs):
            self.assertTrue(self.bridge.state.has_transcript_watermark(str(self.starling.transcript), "uuid-s-one"))
            self.assertEqual(self.bridge.state.cursor("s-one")["byte_offset"], initial_size)
            await send(*args, **kwargs)

        self.starling.send = checked_send
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(self.starling.calls[0][1], "new prompt")
        self.assertFalse(self.bridge.state.deliveries("s-one"))
        self.assertFalse(any("ancient answer" in message.text for message in self.bot.messages))

    async def test_old_question_receipt_survives_crash_until_input_settles(self):
        self.bridge._schedule_attachment_queue = Mock()
        question = self.question("crash")
        self.bridge.state.set_pending_question(question)
        with patch.object(self.bridge.state, "finish_question_input", side_effect=RuntimeError("crash after decision")):
            with self.assertRaises(RuntimeError):
                await self.receive_text(1, "exact answer")
        self.assertEqual(self.items()[0]["status"], "pending")
        decision = self.config.decisions_dir / (question["event_id"] + ".json")
        os.utime(decision, (time.time() - 7200, time.time() - 7200))
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge._set_live_owners(await self.starling.list_sessions(active_only=True))
        self.bridge._prune_decisions()
        self.assertTrue(decision.exists())
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertFalse(self.starling.calls)
        self.bridge._prune_decisions()
        self.assertFalse(decision.exists())

    async def test_unknown_reply_survives_restart_with_frozen_current_recipient(self):
        self.bridge._schedule_attachment_queue = Mock()
        await self.receive_text(1, "retained", reply_to=SimpleNamespace(message_id=999))
        self.bridge.state.set_active_session("s-two")
        self.assertFalse(self.starling.calls)
        self.assertEqual(self.items()[0]["session_id"], "s-one")
        queue_order = self.items()[0]["queue_order"]
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge._set_live_owners(await self.starling.list_sessions(active_only=True))
        self.bridge.state.remember_route(999, "s-two")
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(self.starling.calls[0][:2], ("s-one", "[ответ на сообщение без текста]\nretained"))
        self.assertEqual(self.items()[0]["queue_order"], queue_order)
        self.assertEqual(self.bridge.state.active_session(), "s-two")

    async def test_unknown_attachment_replies_keep_current_recipient_despite_late_routes(self):
        self.bridge._schedule_attachment_queue = Mock()
        for number, reply_id in ((1, 500), (2, 600)):
            update = self.update(number, group="same-album", reply_to=SimpleNamespace(message_id=reply_id))
            update.update_id = number
            await self.bridge.attachment(update, self.application)
        self.assertEqual([row["session_id"] for row in self.items()], ["s-one", "s-one"])
        self.bridge.state.remember_route(500, "s-two")
        self.bridge.state.remember_route(600, "s-one")
        await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual([call[0] for call in self.starling.calls], ["s-one"])
        self.assertEqual([row["session_id"] for row in self.items()], ["s-one", "s-one"])

    async def test_slow_card_key_does_not_hold_following_keyboard_tap(self):
        entered, release = asyncio.Event(), asyncio.Event()

        async def key(session_id, key):
            self.assertEqual((session_id, key), ("s-one", "Enter"))
            entered.set()
            await release.wait()

        self.starling.key = key
        token = self.bridge.state.create_action("tui_key", {"session_id": "s-one", "key": "Enter"})
        update = self.text_update(1, "card")
        update.callback_query = SimpleNamespace(data="action:" + token, answer=AsyncMock(),
                                                edit_message_reply_markup=AsyncMock())
        try:
            await asyncio.wait_for(self.bridge.callback(update, self.application), .5)
            await asyncio.wait_for(entered.wait(), 1)
            await asyncio.wait_for(self.receive_text(2, "○ Two · [starling:s-two]"), .5)
            self.assertEqual(self.bridge.state.active_session(), "s-two")
            update.callback_query.answer.assert_awaited()
        finally:
            release.set()
            await asyncio.gather(*self.bridge.control_tasks)

    async def test_text_answer_cannot_overtake_earlier_voice_recognition(self):
        self.bridge._schedule_attachment_queue = Mock()
        question = self.question("voice-first")
        self.bridge.state.set_pending_question(question)
        voice = self.text_update(1, "")
        voice.effective_message.voice = SimpleNamespace(file_id="voice", duration=1, file_size=16)
        await self.bridge.voice(voice, self.application)
        await asyncio.wait_for(self.receive_text(2, "later text answer"), .5)
        decision = self.config.decisions_dir / (question["event_id"] + ".json")
        self.assertFalse(decision.exists())
        self.assertEqual([item["status"] for item in self.items()], ["pending", "pending"])
        self.bridge.whisper.transcribe = AsyncMock(return_value="first voice answer")
        await self.bridge._process_attachment_queue(self.application, force=True)
        with patch("starling.bot.time.time", return_value=time.time() + 2):
            await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual(json.loads(decision.read_text())["content"]["answers"], {"Answer?": "first voice answer"})
        self.assertEqual(self.starling.calls, [])
        self.assertEqual([item["status"] for item in self.items()], ["delivered", "failed"])
        self.assertTrue(any("не отправлен" in message.text for message in self.bot.messages))

    async def test_closed_question_voice_stays_a_fifo_barrier_until_recognized(self):
        self.bridge._schedule_attachment_queue = Mock()
        question = self.question("closed-during-stt")
        self.bridge.state.set_pending_question(question)
        voice = self.text_update(1, "")
        voice.effective_message.voice = SimpleNamespace(file_id="voice", duration=1, file_size=16)
        await self.bridge.voice(voice, self.application)
        entered, release = asyncio.Event(), asyncio.Event()

        async def transcribe(path):
            entered.set()
            await release.wait()
            return "earlier voice"

        self.bridge.whisper.transcribe = transcribe
        worker = asyncio.create_task(self.bridge._process_attachment_queue(self.application, force=True))
        try:
            await asyncio.wait_for(entered.wait(), 1)
            self.bridge.state.clear_pending_question(question["event_id"])
            await self.receive_text(2, "later prompt")
            await self.bridge._deliver_attachments("s-one", now=time.time(), force=True)
            self.assertFalse(self.starling.calls)
        finally:
            release.set()
            await worker
        with patch("starling.bot.time.time", return_value=time.time() + 2):
            await self.bridge._process_attachment_queue(self.application, force=True)
        self.assertEqual([call[1] for call in self.starling.calls], ["later prompt"])
        self.assertEqual([item["status"] for item in self.items()], ["failed", "delivered"])
        self.assertEqual(self.items()[0]["caption"], "earlier voice")
        self.assertTrue(any("не отправлен" in message.text for message in self.bot.messages))

    async def test_attachment_reply_to_incoming_file_keeps_frozen_origin_and_quote(self):
        self.bridge._schedule_attachment_queue = Mock()
        await self.bridge.attachment(self.update(1), self.application)
        original = self.items()[0]
        self.bridge.state.set_active_session("s-two")
        reply = self.update(2, reply_to=SimpleNamespace(message_id=1))
        reply.effective_message.caption = "detail"
        await self.bridge.attachment(reply, self.application)
        received = self.items()[1]
        self.assertEqual(received["session_id"], "s-one")
        self.assertEqual(received["caption"], f"[ответ на: {original['path']}]\ndetail")
