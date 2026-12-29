"""A paste during /compact waits; a late hook row settles an uncertain send."""

import asyncio
import hashlib
import json
import tempfile
import time
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

from bridge_paths import bridge_script
import test_attachment_queue as fixtures
from starling.fast_send import FastSender, Unproven
from starling.i18n import tr
from starling.starling import StarlingError


def judge(late):
    """A sender whose verdict rests on the prompt journal alone."""
    def outcome(*args):
        try:
            return "" if late(*args) is None else "delivered"
        except Unproven:
            return "waiting"
    return Mock(spec=["adopt_late", "outcome"], adopt_late=late, outcome=outcome)


class FastClock:
    """time.monotonic that runs 50x faster, so bounded waits end quickly."""

    def __init__(self):
        self.start = time.perf_counter()

    def __call__(self):
        return self.start + (time.perf_counter() - self.start) * 50


class LateAckAndCompactionTests(unittest.IsolatedAsyncioTestCase):
    update = fixtures.AttachmentQueueTests.update
    items = fixtures.AttachmentQueueTests.items

    async def asyncSetUp(self):
        await fixtures.AttachmentQueueTests.asyncSetUp(self)
        self.bridge._schedule_attachment_queue = Mock()

    async def asyncTearDown(self):
        await self.bridge._stop_attachment_tasks()

    async def text(self, number, text):
        update = self.update(number)
        update.effective_message.text = text
        await self.bridge.text(update, self.application)

    async def drain(self):
        await self.bridge._process_attachment_queue(self.application, force=True)
        await asyncio.gather(*self.bridge.receipt_tasks)

    async def test_compaction_holds_the_queue_until_it_ends(self):
        self.bridge.state.set_setting("compact_pending:s-one", str(time.time()))
        await self.text(1, "во время компакции")
        await self.drain()
        self.assertFalse(self.starling.calls)
        self.bridge.state.set_setting("compact_pending:s-one", "0")
        await self.drain()
        self.assertTrue(self.starling.calls)

    async def test_message_to_a_conversation_open_twice_names_the_reason_and_goes_out_later(self):
        # 25.12: the queue said "session stopped" about a live, idle session.
        def info(session_id):
            return {"id": session_id, "active": True, "claude": {
                "sessionId": "claude-1", "transcript": str(Path(self.temp.name) / "shared.jsonl"), "status": "idle"}}

        self.bridge._set_live_owners([info("s-one"), info("s-copy")])
        await self.text(1, "разбери тикеты")
        await self.drain()
        self.assertFalse(self.starling.calls)
        self.assertEqual([item["last_error"] for item in self.items()], [tr("bridge.queue.duplicate")])
        self.bridge._set_live_owners([info("s-one")])
        await self.drain()
        self.assertEqual([item["status"] for item in self.items()], ["delivered"])

    async def test_a_stale_compaction_mark_does_not_hold_the_queue(self):
        self.bridge.state.set_setting("compact_pending:s-one", str(time.time() - 700))
        await self.text(1, "компакция давно")
        await self.drain()
        self.assertTrue(self.starling.calls)

    async def test_failed_auto_compaction_releases_the_queue_once_claude_is_free(self):
        # Auto compaction may return to idle without emitting PostCompact.
        started = time.time() - 30
        self.bridge.state.set_setting("compact_pending:s-one", str(started))
        self.bridge.live_owners = {"s-one": {"claude": {"status": "busy",
                                                        "statusUpdatedAt": (started + 1) * 1000}}}
        await self.text(1, "пока компакция идёт")
        await self.drain()
        self.assertFalse(self.starling.calls)  # Claude is busy: it may still be compacting
        self.bridge.live_owners["s-one"]["claude"] = {"status": "idle",
                                                      "statusUpdatedAt": (started + 20) * 1000}
        await self.drain()
        self.assertTrue(self.starling.calls)
        self.assertEqual(self.bridge.state.get_setting("compact_pending:s-one"), "0")

    async def test_an_automatic_compaction_announced_at_the_end_of_a_turn_holds_nothing(self):
        """28.12: the announcement and the end of the turn shared one second."""
        started = str(time.time() - 11)
        for key in ("compact_pending", "compact_automatic"):
            self.bridge.state.set_setting(f"{key}:s-one", started)
        claude = {"status": "busy", "statusUpdatedAt": float(started) * 1000}
        self.bridge.live_owners = {"s-one": {"claude": claude}}
        self.assertTrue(self.bridge._compact_in_progress("s-one"))
        await self.text(1, "сразу после ответа")
        await self.drain()
        self.assertFalse(self.starling.calls)  # a turn runs: it may be compacting
        claude["status"] = "idle"
        await self.drain()
        self.assertTrue(self.starling.calls)
        self.assertFalse(self.bridge._compact_in_progress("s-one"))
        # /compact asked for later is a real one, whatever was announced before.
        self.bridge.state.set_setting("compact_pending:s-one", str(time.time() - 12))
        self.assertTrue(self.bridge._compact_in_progress("s-one"))

    async def test_idle_status_from_before_the_compaction_does_not_release(self):
        started = time.time() - 5
        self.bridge.state.set_setting("compact_pending:s-one", str(started))
        self.bridge.live_owners = {"s-one": {"claude": {"status": "idle",
                                                        "statusUpdatedAt": (started - 60) * 1000}}}
        await self.text(1, "компакция только началась")
        await self.drain()
        self.assertFalse(self.starling.calls)

    async def test_late_hook_row_settles_uncertain_and_releases_the_queue(self):
        await self.text(1, "альбом")

        async def unproven(session_id, text, *, delivery_id=None):
            self.starling.calls.append((session_id, text, delivery_id))
            raise StarlingError("A previous exact delivery may have pasted without acceptance proof; refusing duplicate paste")

        original = self.starling.send
        self.starling.send = unproven
        await self.drain()
        self.starling.send = original
        self.assertEqual(self.items()[0]["status"], "uncertain")
        await self.text(2, "следующее")
        await self.drain()
        self.assertEqual(self.items()[1]["status"], "pending")  # behind the card
        late = Mock(return_value=7)
        self.bridge.starling.fast = judge(late)
        await self.drain()
        late.assert_called()
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertEqual(self.items()[1]["status"], "delivered")

    def queued_compact_left_unknown(self, sent_at):
        state = self.bridge.state
        state.claim_attachment(
            None, "s-one", "", "/compact",
            '{"kind": "compact", "value": "", "command": "/compact"}',
            file_id=None, kind="control",
        )
        delivery = state.prepare_attachment_delivery("s-one", force=True)
        self.assertTrue(state.start_attachment_delivery(delivery["id"], now=sent_at))
        # What the 5 s audit leaves when Claude writes the record after compacting.
        state.finish_attachment_delivery(delivery["id"], "не подтверждено",
                                         session_id="s-one", uncertain=True)
        self.assertEqual(self.items()[0]["status"], "uncertain")

    async def test_post_compact_settles_a_queued_compact_and_releases_the_queue(self):
        self.queued_compact_left_unknown(sent_at=time.time() - 270)
        await self.text(2, "скриншот следом")
        await self.drain()
        self.assertEqual(self.items()[1]["status"], "pending")  # held behind /compact
        self.assertTrue(self.bridge._settle_compacted_controls("s-one", time.time()))
        await self.drain()
        self.assertEqual([item["status"] for item in self.items()], ["delivered", "delivered"])

    async def test_post_compact_never_settles_a_text(self):
        await self.text(1, "альбом")

        async def unproven(session_id, text, *, delivery_id=None):
            raise StarlingError("A previous exact delivery may have pasted without acceptance proof; refusing duplicate paste")

        self.starling.send = unproven
        await self.drain()
        self.assertFalse(self.bridge._settle_compacted_controls("s-one", time.time()))
        self.assertEqual(self.items()[0]["status"], "uncertain")

    async def test_an_earlier_compaction_proves_nothing_for_a_later_compact(self):
        self.queued_compact_left_unknown(sent_at=time.time())
        self.assertFalse(self.bridge._settle_compacted_controls("s-one", time.time() - 3600))
        self.assertEqual(self.items()[0]["status"], "uncertain")

    async def audit_compact(self, tmp_path, *, sent_at, pre_compact_after=None):
        transcript = Path(tmp_path) / "t.jsonl"
        transcript.write_text("")
        if pre_compact_after is not None:
            async def pre_compact():
                await asyncio.sleep(pre_compact_after)
                self.bridge.state.set_setting("compact_started:s-one", str(time.time()))
            asyncio.get_running_loop().create_task(pre_compact())
        return await self.bridge._verify_submitted_control(
            transcript, 0, "compact", "", "s-one", sent_at=sent_at)

    async def test_pre_compact_after_the_send_proves_a_compact(self):
        # 07.12: the record comes only after compaction; the owner got
        # "outcome unknown" next to a live compaction card.
        with tempfile.TemporaryDirectory() as tmp, patch("time.monotonic", FastClock()):
            actual = await self.audit_compact(tmp, sent_at=time.time(), pre_compact_after=0.05)
        self.assertEqual(actual, ("compact", ""))

    async def test_an_older_pre_compact_proves_nothing(self):
        self.bridge.state.set_setting("compact_started:s-one", str(time.time() - 600))
        with tempfile.TemporaryDirectory() as tmp, patch("time.monotonic", FastClock()):
            with self.assertRaises(StarlingError):
                await self.audit_compact(tmp, sent_at=time.time())

    async def test_no_late_row_keeps_the_card(self):
        await self.text(1, "альбом")

        async def unproven(session_id, text, *, delivery_id=None):
            raise StarlingError("A previous exact delivery may have pasted without acceptance proof; refusing duplicate paste")

        self.starling.send = unproven
        await self.drain()
        self.bridge.starling.fast = judge(Mock(return_value=None))
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "uncertain")

    async def test_queued_send_shows_no_card_and_settles_without_new_messages(self):
        # 26.11: the late hook row was never adopted, because nothing woke the
        # session whose only row was uncertain. It must settle on its own.
        from starling.delivery import QUEUED_REASON
        await self.text(1, "фото")

        async def queued(session_id, text, *, delivery_id=None):
            raise StarlingError(QUEUED_REASON)

        self.starling.send = queued
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "uncertain")
        from starling.delivery import delivery_signals
        item = self.items()[0]
        shown = delivery_signals(item["status"], "demo-project", item.get("last_error") or "")
        self.assertFalse(shown.needs_card)
        self.assertIn("в очереди Claude", shown.receipt_text)
        self.assertIsNotNone(self.bridge.state.attachment_next_wake("s-one"))
        self.bridge.starling.fast = judge(Mock(return_value=9))
        await self.bridge._process_attachment_queue(self.application, session_id="s-one", force=False)
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_queued_send_turns_into_the_card_when_the_hook_never_comes(self):
        from starling.delivery import QUEUED_REASON, delivery_signals
        await self.text(1, "фото")

        async def queued(session_id, text, *, delivery_id=None):
            raise StarlingError(QUEUED_REASON)

        self.starling.send = queued
        await self.drain()
        delivery = self.bridge.state.uncertain_session_deliveries("s-one")[0]
        self.bridge.state._db.execute("UPDATE attachment_deliveries SET sent_at=? WHERE id=?",
                                      (time.time() - 3600, delivery["id"]))
        self.bridge.starling.fast = judge(Mock(return_value=None))
        # The session's own timer pass, as attachment_next_wake schedules it.
        await self.bridge._process_attachment_queue(self.application, session_id="s-one", force=False)
        item = self.items()[0]
        self.assertEqual(item["status"], "uncertain")
        self.assertTrue(delivery_signals(item["status"], "demo-project", item.get("last_error") or "").needs_card)
        self.assertIsNone(self.bridge.state.attachment_next_wake("s-one"))

    async def test_queued_send_offers_no_resend_and_is_found_after_a_restart(self):
        # Astra 26.11: "Дослать заново" on a queued send would duplicate it, and
        # a bridge restart loses the 5 s timer that waits for its hook row.
        from starling.delivery import QUEUED_REASON
        await self.text(1, "фото")

        async def queued(session_id, text, *, delivery_id=None):
            raise StarlingError(QUEUED_REASON)

        self.starling.send = queued
        await self.drain()
        batch_id = self.items()[0]["batch_id"]
        self.assertEqual(self.bridge.state.uncertain_attachment_deliveries(batch_id), [])
        self.assertEqual(self.bridge.state.queued_attachment_sessions(), ["s-one"])
        self.assertEqual(self.bridge.state.pending_attachment_sessions(), [])

    async def test_restart_closes_lone_insertion_before_first_signal_even_after_resume(self):
        import hashlib
        import json
        from unittest.mock import AsyncMock
        from starling.fast_send import FastSender

        state = self.bridge.state
        state.enqueue_attachment_text("s-one", "да")
        delivery = state.prepare_attachment_delivery("s-one", force=True)
        key = delivery["id"]
        self.assertTrue(state.start_attachment_delivery(key))
        root = Path(self.temp.name) / "kzc"
        directory = root / "sessions/deliveries/s-one"
        directory.mkdir(parents=True)
        receipt = dict(session_id="s-one", delivery_id=key, phase="accepted", accepted=True,
                       payload_sha256=hashlib.sha256(delivery["prompt"].encode()).hexdigest(),
                       prompt_base=9, ack_source="UserPromptSubmit", ack_seq=10)
        (directory / f"{key}.json").write_text(json.dumps(receipt))
        state.recover_attachment_insertions()
        state.reassign_attachments("s-one", "s-two", title="same conversation", follow=True)
        self.assertEqual(state.queued_attachment_sessions(), ["s-two"])
        self.assertEqual(state.pending_attachment_sessions(), [])
        self.bridge.attachment_prune_at = time.time() + 3600
        with patch.object(state, "attachment_batches", return_value=[]):
            self.assertTrue(self.bridge._watch_phase_needed("schedule_attachment_queue", []))
        self.bridge.receipt_reader = FastSender(root, root / "hook-unavailable")
        observed = []

        async def first_signal(bot):
            observed.append(self.items()[0]["status"])

        self.starling.recover_control_sends = AsyncMock(return_value=[])
        self.starling.recover_sends = AsyncMock(return_value=[])
        self.starling.close = AsyncMock()
        with patch.object(self.bridge, "_sync_delivery_signals", first_signal):
            try:
                await self.bridge.start_background(self.bot)
                self.assertEqual(observed, ["delivered"])
                self.assertIsNone(state.resolve_uncertain_attachment(key, "resend"))
                self.assertFalse(self.starling.calls)
            finally:
                await self.bridge.stop_background()

    async def test_resend_checks_original_journal_after_resume(self):
        state = self.bridge.state
        state.enqueue_attachment_text("s-one", "да")
        delivery = state.prepare_attachment_delivery("s-one", force=True)
        key = delivery["id"]
        self.assertTrue(state.start_attachment_delivery(key))
        state.recover_attachment_insertions()
        state.reassign_attachments("s-one", "s-two", title="same conversation", follow=True)
        fast = self.bridge.starling.fast = judge(Mock(return_value=7))
        await self.bridge._attachment_action(self.update(), "attachment_resolve",
                                             {"delivery_id": key, "choice": "resend"})
        self.assertEqual(fast.adopt_late.call_args.args[:2], ("s-one", key))
        self.assertEqual([row["status"] for row in self.items()], ["delivered"])
        self.bridge._schedule_attachment_queue.assert_not_called()

    async def test_resend_adopts_a_late_shell_receipt_without_claude_id(self):
        state = self.bridge.state
        state.enqueue_attachment_text("s-one", "после компакции")
        delivery = state.prepare_attachment_delivery("s-one", force=True)
        key, prompt = delivery["id"], delivery["prompt"]
        self.assertTrue(state.start_attachment_delivery(key))
        state.recover_attachment_insertions()
        state.reassign_attachments("s-one", "s-two", title="same conversation", follow=True)

        root = Path(self.temp.name).resolve() / "kzc"
        directory = root / "sessions/deliveries/s-one"
        directory.mkdir(parents=True)
        self.bridge.receipt_reader = FastSender(root, bridge_script("libexec/kzc-hook"))
        hook = self.bridge.receipt_reader.hook()
        wall, mono = time.time() - 30, time.monotonic_ns() - 30_000_000_000
        window = dict(paste_wall=wall, enter_wall=wall, until_wall=wall + 12,
                      paste_mono=mono, enter_mono=mono, until_mono=mono + 12_000_000_000)
        receipt = dict(session_id="s-one", delivery_id=key, phase="pasting", accepted=False,
                       pre_marker={}, post_marker=None, payload_sha256=hashlib.sha256(prompt.encode()).hexdigest(),
                       prompt_base=0, prompt_sha256=hook.prompt_digest(prompt),
                       claude_session_id="", prompt_window=window)
        (directory / f"{key}.json").write_text(json.dumps(receipt))
        with patch.dict("os.environ", {"KZC_STATE_DIR": str(root)}):
            hook.HOOK_INVOKED_WALL, hook.HOOK_INVOKED_MONOTONIC_NS = time.time(), time.monotonic_ns()
            payload = {"prompt": prompt, "session_id": "claude-1"}
            hook.acknowledge_delivery(payload, "s-two")
            hook.acknowledge_delivery(payload, "s-one")
            await self.bridge._attachment_action(self.update(), "attachment_resolve",
                                                 {"delivery_id": key, "choice": "resend"})
            with hook.prompt_journal("s-one") as (_, rows):
                self.assertEqual(rows[0].get("claimed_by"), key)
            with hook.prompt_journal("s-two") as (_, rows):
                self.assertIsNone(rows[0].get("claimed_by"))
        self.assertEqual([row["status"] for row in self.items()], ["delivered"])
        self.assertIsNone(state.resolve_uncertain_attachment(key, "resend"))
        self.bridge._schedule_attachment_queue.assert_not_called()

    async def test_interrupted_queued_hint_survives_restart_until_hook(self):
        from starling.delivery import QUEUED_REASON
        state = self.bridge.state
        state.enqueue_attachment_text("s-one", "подожди")
        delivery = state.prepare_attachment_delivery("s-one", force=True)
        key = delivery["id"]
        self.assertTrue(state.start_attachment_delivery(key))
        state.recover_attachment_insertions()
        self.bridge.starling.fast = judge(Mock(side_effect=[Unproven(QUEUED_REASON), 7]))
        await self.bridge._adopt_late_acknowledgments(None, "s-one")
        self.assertEqual(self.items()[0]["last_error"], QUEUED_REASON)
        self.assertIsNone(state.resolve_uncertain_attachment(key, "resend"))
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertFalse(self.starling.calls)
