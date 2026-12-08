"""A paste during /compact waits; a late hook row settles an uncertain send."""

import asyncio
import tempfile
import time
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

import test_attachment_queue as fixtures
from starling.starling import StarlingError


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
        self.bridge.starling.fast = Mock(adopt_late=late)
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
        self.bridge.starling.fast = Mock(adopt_late=Mock(return_value=None))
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
        self.bridge.starling.fast = Mock(adopt_late=Mock(return_value=9))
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
        self.bridge.starling.fast = Mock(adopt_late=Mock(return_value=None))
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
