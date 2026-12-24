"""Transfer and rollout regressions; all state and Telegram I/O are isolated."""
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from starling.state import StateStore
import test_attachment_queue as queue_fixtures


MIGRATION = "attachment_queue_summary_migration_v1"


class QueueMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "state.sqlite3"
        self.state = StateStore(self.path)
        self.addCleanup(lambda: self.state.close())

    def reopen_as_legacy(self):
        with self.state._db:
            self.state._db.execute("DELETE FROM settings WHERE key=?", (MIGRATION,))
        self.state.close()
        self.state = StateStore(self.path)

    def test_transfer_leaves_all_control_states_and_receipts_at_source(self):
        controls = []
        for number, status in enumerate(("pending", "failed", "uncertain"), 1):
            item = self.state.claim_attachment(number, "source", "", "/compact", "/compact",
                number, file_id=None, kind="control", now=number)
            delivery = {"id": f"control-{number}"}
            with self.state._db:
                self.state._db.execute("UPDATE attachment_queue SET status=?,delivery_id=? WHERE id=?", (status, delivery["id"], item["id"]))
                self.state._db.execute("INSERT INTO attachment_deliveries(id,batch_id,session_id,prompt,created_at,status) VALUES(?,?,?,?,?,?)", (delivery["id"], item["batch_id"], "source", "/compact", number, status))
            controls.append((item, delivery))
        self.state.enqueue_attachment_text("source", "move me", now=20)
        self.state.enqueue_attachment_text("target", "first", now=21)
        self.assertEqual(self.state.reassign_attachments("source", "target"), 3)
        self.assertEqual([r["caption"] for r in self.state.attachment_items(session_id="target")], ["first", "move me"])
        self.assertEqual([r["status"] for r in self.state.attachment_items(session_id="source")], ["pending", "failed", "uncertain"])
        for item, delivery in controls:
            self.assertEqual(self.state._db.execute("SELECT session_id FROM attachment_deliveries WHERE id=?", (delivery["id"],)).fetchone()[0], "source")
            self.assertEqual(self.state._db.execute("SELECT session_id FROM attachment_batches WHERE id=?", (item["batch_id"],)).fetchone()[0], "source")

    def test_uncertain_migration_does_not_repeat_when_blocker_not_in_summary(self):
        batch = self.state.enqueue_attachment_text("source", "old uncertain", now=1)
        with self.state._db:
            self.state._db.execute("UPDATE attachment_queue SET status='uncertain'")
        self.state.save_attachment_summary(batch, 123, "old card", now=1)
        self.reopen_as_legacy()
        self.assertEqual(len(self.state.uncertain_attachment_deliveries(batch)), 1)
        self.assertTrue(self.state.attachment_batches(dirty_only=True))
        self.state.save_attachment_summary(batch, 123, "still no blocker text", now=2)
        delivery_id = self.state.uncertain_attachment_deliveries(batch)[0]["id"]
        self.state.close()
        self.state = StateStore(self.path)
        self.assertEqual(self.state.attachment_batches(dirty_only=True), [])
        self.assertEqual(self.state.uncertain_attachment_deliveries(batch)[0]["id"], delivery_id)

    def test_summary_query_excludes_history_and_removed_items(self):
        for number, outcome in enumerate(("delivered", "failed", "uncertain", "removed", "pending"), 1):
            self.state.enqueue_attachment_text(outcome, outcome, telegram_message_id=number)
            delivery = self.state.prepare_attachment_delivery(outcome, force=True)
            if outcome == "pending":
                continue
            if outcome == "removed":
                self.state.clear_attachments(outcome, item_ids=[self.state.attachment_for_message(number)["id"]])
                continue
            self.state.start_attachment_delivery(delivery["id"])
            self.state.finish_attachment_delivery(delivery["id"], None if outcome == "delivered" else "error",
                                                  permanent=outcome == "failed", uncertain=outcome == "uncertain")
        self.assertEqual([row["status"] for row in self.state.attachment_summary_items()],
                         ["failed", "uncertain", "pending"])

    def test_legacy_batches_stay_quiet_when_poll_finds_session_unavailable(self):
        for number in range(10):
            batch = self.state.enqueue_attachment_text("dead", str(number), now=number)
            self.state.save_attachment_summary(batch, None, None, now=number)
        self.reopen_as_legacy()
        self.assertEqual(self.state.attachment_batches(dirty_only=True), [])
        self.state.mark_attachment_session_unavailable("dead")
        self.assertEqual(self.state.attachment_batches(dirty_only=True), [])
        self.assertTrue(all(row["summary_legacy_quiet"] for row in self.state.attachment_batches()))
        self.assertEqual([row["caption"] for row in self.state.attachment_items(session_id="dead")],
                         [str(number) for number in range(10)])
        fresh = self.state.enqueue_attachment_text("dead", "new", now=100)
        self.state.mark_attachment_session_unavailable("dead")
        self.assertEqual([b["id"] for b in self.state.attachment_batches(dirty_only=True)], [fresh])
        self.state.retry_attachments("dead")
        self.assertTrue(all(not b["summary_legacy_quiet"] for b in self.state.attachment_batches()))

    def test_every_new_delivery_outcome_wakes_only_its_legacy_batch(self):
        transitions = ("success", "uncertain", "question_failed", "download_failed", "deferred", "interrupted")
        queued = {}
        for number, transition in enumerate(transitions, 1):
            item = self.state.claim_attachment(
                number, transition, "", "/compact", '{"kind":"compact","value":""}', number,
                file_id="download" if transition == "download_failed" else None,
                kind="control", now=number,
                question_route={"kind": "question"} if transition == "question_failed" else None,
            )
            delivery = self.state.prepare_attachment_delivery(transition, force=True)
            if transition == "interrupted":
                self.state.start_attachment_delivery(delivery["id"])
            queued[transition] = (item, delivery)
        self.reopen_as_legacy()
        self.assertTrue(all(b["summary_legacy_quiet"] for b in self.state.attachment_batches()))
        for transition in transitions:
            with self.subTest(transition=transition):
                item, delivery = queued[transition]
                if transition == "question_failed":
                    self.state.fail_question_input(item["id"], "closed question")
                elif transition == "download_failed":
                    self.state.finish_attachment_download(item["id"], "permission denied", permanent=True)
                elif transition == "deferred":
                    self.state.defer_control_delivery(delivery["id"], "wait for modal")
                elif transition == "interrupted":
                    self.state.recover_attachment_insertions()
                    self.assertIsNone(self.state.prepare_attachment_delivery(transition, force=True))
                else:
                    if transition == "success":
                        self.state.start_attachment_delivery(delivery["id"])
                    self.state.finish_attachment_delivery(
                        delivery["id"], "unknown" if transition == "uncertain" else None,
                        uncertain=transition == "uncertain",
                    )
                batch = next(b for b in self.state.attachment_batches() if b["id"] == item["batch_id"])
                self.assertFalse(batch["summary_legacy_quiet"])
                self.assertTrue(batch["summary_dirty"])

    def test_new_attachment_in_old_open_batch_restores_notifications(self):
        batch = self.state.enqueue_attachment("s", "/saved", "old file", "", now=100)
        self.state.save_attachment_summary(batch, None, None, now=100)
        self.reopen_as_legacy()
        self.assertEqual(self.state.enqueue_attachment("s", "/new", "new file", "", now=101), batch)
        self.assertFalse(self.state.attachment_batches()[0]["summary_legacy_quiet"])
        self.assertTrue(self.state.attachment_batches(dirty_only=True))


class QueueMigrationBotTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = queue_fixtures.AttachmentQueueTests.asyncSetUp
    update = queue_fixtures.AttachmentQueueTests.update

    async def test_transfer_reply_names_controls_left_in_original_session(self):
        state = self.bridge.state
        state.claim_attachment(1, "s-one", "", "/compact", '{"kind": "compact", "instructions": ""}', 1,
            file_id=None, kind="control")
        state.enqueue_attachment_text("s-one", "move me")
        state.set_active_session("s-two")
        self.starling.sessions["s-one"] = False
        with patch.object(self.bridge, "_schedule_attachment_queue"):
            await self.bridge._attachment_action(self.update(99), "attachment_reassign", {"session_id": "s-one"})
        self.assertTrue(any("/compact" in m.text and "s-one" in m.text for m in self.bot.messages))
        self.assertEqual(state.attachment_items(session_id="s-one")[0]["kind"], "control")

    async def test_migrated_batches_stay_silent_after_repeated_liveness_checks(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        for number in range(8):
            state.enqueue_attachment_text("s-two" if number == 7 else "s-one", f"old {number}", now=number)
        with state._db:
            state._db.execute("DELETE FROM settings WHERE key=?", (MIGRATION,))
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(self.bot.messages, [])
        self.starling.sessions["s-two"] = False
        for _ in range(3):
            self.bridge.state.mark_attachment_session_unavailable("s-two")
        await self.bridge._update_attachment_summaries(self.bot)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(self.bot.messages, [])
        self.assertEqual([row["caption"] for row in self.bridge.state.attachment_items()],
                         [f"old {number}" for number in range(8)])
        self.assertEqual(self.starling.calls, [])

    async def test_explicit_uncertain_decision_notifies_only_resolved_legacy_batch(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        batch = state.enqueue_attachment_text("s-one", "old uncertain", now=1)
        state.enqueue_attachment_text("s-one", "later", now=2)
        with state._db:
            state._db.execute("UPDATE attachment_queue SET status='uncertain' WHERE batch_id=?", (batch,))
            state._db.execute("DELETE FROM settings WHERE key=?", (MIGRATION,))
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        delivery = self.bridge.state.uncertain_attachment_deliveries(batch)[0]
        with patch.object(self.bridge, "_schedule_attachment_queue"):
            await self.bridge._attachment_action(self.update(99), "attachment_resolve", {
                "delivery_id": delivery["id"], "choice": "delivered",
            })
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn("Решение сохранено", self.bot.messages[0].text)
        self.assertEqual([b["summary_legacy_quiet"] for b in self.bridge.state.attachment_batches()], [0, 1])
        self.assertEqual(self.bridge.state.prepare_attachment_delivery("s-one")["prompt"], "later")

    async def test_legacy_compact_becoming_uncertain_has_card_and_decision_buttons(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        state.claim_attachment(1, "s-one", "", "/compact", '{"kind":"compact","value":""}',
                               1, file_id=None, kind="control", now=1)
        with state._db:
            state._db.execute("DELETE FROM settings WHERE key=?", (MIGRATION,))
        path = state._path
        state.close()
        self.bridge.state = state = StateStore(path)
        self.assertEqual(state.attachment_batches()[0]["summary_legacy_quiet"], 1)
        delivery = state.prepare_attachment_delivery("s-one", force=True)
        state.finish_attachment_delivery(delivery["id"], "interrupted /compact", uncertain=True)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn("Исход вставки неизвестен", self.bot.messages[0].text)
        self.assertEqual([button.text for row in self.bot.messages[0].reply_markup.inline_keyboard
                          for button in row], ["Дослать заново", "Уже дошло", "Убрать", "Почему не уходит?"])
        self.assertFalse(state.attachment_batches()[0]["summary_legacy_quiet"])
