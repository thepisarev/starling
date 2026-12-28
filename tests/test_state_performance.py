"""Persistence cost regressions, independent of machine timing."""
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from starling.state import StateStore


class StatePerformanceTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.path = Path(self.directory.name) / "state.db"
        self.state = StateStore(self.path)

    def tearDown(self):
        self.state.close()
        self.directory.cleanup()

    def test_unchanged_polling_state_does_not_write(self):
        values = dict(claude_session_id="claude", transcript_path="/tmp/transcript.jsonl",
                      byte_offset=100, last_status="idle", pending=False)
        self.state.save_cursor("session", **values)
        self.state.save_live_cursor("session", **{key: values[key] for key in
                                                   ("claude_session_id", "transcript_path", "byte_offset")})
        self.state.set_setting("value", "unchanged")
        self.state.enqueue_attachment_text("session", "message", telegram_message_id=2)
        item = self.state.attachment_for_message(2)
        self.state.save_attachment_signal(item["id"], chat_id=1, receipt_message_id=3, signal_signature="queued")
        self.state.advance_transcript_watermark("session", "/tmp/transcript.jsonl", "claude", 10)
        before = self.state._db.total_changes
        updated_at = self.state.cursor_updated_at("session")
        for _ in range(10):
            self.state.save_cursor("session", **values)
            self.state.save_live_cursor("session", **{key: values[key] for key in
                                                       ("claude_session_id", "transcript_path", "byte_offset")})
            self.state.set_setting("value", "unchanged")
            self.assertEqual(self.state.delivery_signal_rows()[0]["receipt_message_id"], 3)
            self.state.advance_transcript_watermark("session", "/tmp/transcript.jsonl", "claude", 10)
        self.assertEqual(self.state._db.total_changes, before)
        self.assertEqual(self.state.cursor_updated_at("session"), updated_at)
        self.state.save_cursor("session", **dict(values, byte_offset=101))
        self.assertEqual(self.state.cursor("session")["byte_offset"], 101)

    def test_one_part_change_leaves_other_payloads_and_parent_untouched(self):
        payload = {"source": {"timestamp": 10}, "parts": [
            {"kind": "plain", "text": "x" * 10000, "status": "pending"} for _ in range(10)]}
        delivery = self.state.enqueue_delivery("session", "source", payload)
        parent = self.state._db.execute("SELECT payload FROM delivery_items WHERE id=?", (delivery,)).fetchone()[0]
        before = self.state._db.total_changes
        payload["parts"][3]["status"] = "sending"
        self.state.update_delivery(delivery, payload=payload)
        self.assertEqual(self.state._db.total_changes - before, 1)
        self.assertEqual(self.state._db.execute("SELECT payload FROM delivery_items WHERE id=?", (delivery,)).fetchone()[0], parent)
        before = self.state._db.total_changes
        self.state.update_delivery(delivery, payload=payload)
        self.assertEqual(self.state._db.total_changes, before)
        self.state.delivery_ack(delivery, 3, 42)
        self.assertEqual(self.state.delivery(delivery)["payload"]["parts"][3]["message_id"], 42)
        self.assertEqual(self.state.route_for_message(42), "session")
        self.state.close()
        self.state = StateStore(self.path)
        self.assertEqual(self.state.delivery(delivery)["payload"]["parts"][3]["status"], "sent")

    def test_legacy_delivery_normalizes_lazily_and_retains_other_receipts(self):
        payload = {"parts": [{"kind": "plain", "text": "old", "status": "sent", "message_id": 41},
                             {"kind": "plain", "text": "next", "status": "sending"}]}
        self.state._db.execute("INSERT INTO delivery_items VALUES(?,?,?,?,?,?,?,?)",
                               ("legacy", "session", 1, "legacy", json.dumps(payload), "pending", "", 1))
        self.state._db.commit()
        self.state.close()
        self.state = StateStore(self.path)
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM delivery_parts").fetchone()[0], 0)
        self.state.recover_deliveries()
        self.assertEqual(self.state.delivery("legacy")["payload"]["parts"][1]["status"], "unknown")
        self.assertEqual(self.state.retry_delivery("legacy"), "session")
        self.state.delivery_ack("legacy", 1, 42)
        parts = self.state.delivery("legacy")["payload"]["parts"]
        self.assertEqual([part["message_id"] for part in parts], [41, 42])

    def test_replacing_parts_removes_stale_tail(self):
        delivery = self.state.enqueue_delivery("session", "source", {"parts": [
            {"status": "pending", "text": "first"}, {"status": "pending", "text": "second"}]})
        self.state.update_delivery(delivery, payload={"parts": [{"status": "pending", "text": "merged"}]})
        self.assertEqual(len(self.state.delivery(delivery)["payload"]["parts"]), 1)
        self.state.update_delivery(delivery, payload={"parts": []})
        self.assertEqual(self.state.delivery(delivery)["payload"]["parts"], [])

    def test_legacy_ack_and_route_are_atomic_on_failure(self):
        payload = {"parts": [{"status": "sending", "text": "answer"}]}
        self.state._db.execute("INSERT INTO delivery_items VALUES(?,?,?,?,?,?,?,?)",
                               ("legacy", "session", 1, "legacy", json.dumps(payload), "pending", "", 1))
        self.state._db.execute("CREATE TRIGGER fail_route BEFORE INSERT ON routes "
                               "BEGIN SELECT RAISE(ABORT,'simulated failure'); END")
        self.state._db.commit()
        with self.assertRaises(sqlite3.IntegrityError):
            self.state.delivery_ack("legacy", 0, 42)
        self.assertEqual(self.state.delivery("legacy")["payload"], payload)
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM delivery_parts").fetchone()[0], 0)
        self.assertIsNone(self.state.route_for_message(42))

    def test_payload_replacement_can_remove_parts_without_orphans(self):
        delivery = self.state.enqueue_delivery("session", "source", {"parts": [{"text": "answer"}]})
        self.state.update_delivery(delivery, payload={"source": "new"})
        self.assertEqual(self.state.delivery(delivery)["payload"], {"source": "new"})
        self.state.update_delivery("missing", payload={"parts": [{"text": "orphan"}]})
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM delivery_parts").fetchone()[0], 0)

    def test_prompt_end_survives_reopen_and_reset(self):
        args = ("session", "/tmp/transcript.jsonl", "claude", 100, "fingerprint")
        self.state.save_transcript_generation(*args, occurrences={}, prompt_end=40)
        self.state.save_transcript_generation(*args, occurrences={})
        self.state.close()
        self.state = StateStore(self.path)
        self.assertEqual(self.state.transcript_generation(*args[:3])["prompt_end"], 40)
        self.state.save_transcript_generation(*args, occurrences={}, reset_occurrences=True)
        self.assertIsNone(self.state.transcript_generation(*args[:3])["prompt_end"])

    def test_pending_indexes_are_used(self):
        for sql, expected in (
            ("SELECT id FROM delivery_items WHERE status NOT IN ('sent','cancelled') ORDER BY session_id,sequence,created_at,id", "delivery_pending_order"),
            ("SELECT DISTINCT session_id FROM attachment_queue INDEXED BY attachment_queue_active_idx WHERE status IN ('pending','blocked','inserting') AND removed=0", "attachment_queue_active_idx"),
        ):
            plan = " ".join(str(row) for row in self.state._db.execute("EXPLAIN QUERY PLAN " + sql))
            self.assertIn(expected, plan)

    def test_single_file_immediate_and_album_has_bounded_debounce(self):
        self.state.enqueue_attachment("single", "/tmp/a", "a", "", now=100)
        self.assertEqual(self.state.attachment_next_wake("single", now=100), 100)
        self.assertIsNotNone(self.state.prepare_attachment_delivery("single", now=100))
        self.state.enqueue_attachment("album", "/tmp/a", "a", "", media_group_id="group", now=100)
        self.assertIsNone(self.state.prepare_attachment_delivery("album", now=100.2))
        for at in (100.2, 100.4, 100.6, 100.8, 100.99):
            self.state.enqueue_attachment("album", "/tmp/a", "a", "", media_group_id="group", now=at)
        self.assertEqual(self.state.attachment_next_wake("album", now=100.99), 101)
        self.assertIsNotNone(self.state.prepare_attachment_delivery("album", now=101))

    def test_album_is_one_message_even_when_a_part_downloads_longer(self):
        ids = []
        for number in (1, 2):
            self.state.enqueue_attachment("s", f"/p{number}", f"p{number}", "", number, media_group_id="g", now=100)
            ids.append(self.state.attachment_items(session_id="s")[-1]["id"])
        self.state._db.execute("UPDATE attachment_queue SET download_status='pending' WHERE id=?", (ids[1],))
        self.state._db.commit()
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=105))
        self.state.finish_attachment_download(ids[1], now=106)
        prompt = self.state.prepare_attachment_delivery("s", now=106)["prompt"]
        self.assertIn("/p1", prompt)
        self.assertIn("/p2", prompt)

    def test_stuck_part_does_not_hold_the_album_forever(self):
        for number in (1, 2):
            self.state.enqueue_attachment("s", f"/p{number}", f"p{number}", "", number, media_group_id="g", now=100)
        last = self.state.attachment_items(session_id="s")[-1]["id"]
        self.state._db.execute("UPDATE attachment_queue SET download_status='pending' WHERE id=?", (last,))
        self.state._db.commit()
        self.assertNotIn("/p2", self.state.prepare_attachment_delivery("s", now=131)["prompt"])

    def test_delivery_pending_guard_rejects_removed_reassigned_and_completed(self):
        for index, disposition in enumerate(("remove", "reassign", "complete")):
            session = f"session-{index}"
            self.state.enqueue_attachment(session, "/tmp/a", "a", "", now=100)
            delivery = self.state.prepare_attachment_delivery(session, now=100)
            self.assertTrue(self.state.attachment_delivery_pending(session, delivery["id"]))
            self.assertFalse(self.state.attachment_delivery_pending("other", delivery["id"]))
            if disposition == "remove":
                ids = [item["id"] for item in self.state.attachment_items(session_id=session)]
                self.state.clear_attachments(session, item_ids=ids)
            elif disposition == "reassign":
                self.state.reassign_attachments(session, "other")
                self.assertTrue(self.state.attachment_delivery_pending("other", delivery["id"]))
            else:
                self.assertTrue(self.state.start_attachment_delivery(delivery["id"], now=100))
                self.state.finish_attachment_delivery(delivery["id"], now=101)
            self.assertFalse(self.state.attachment_delivery_pending(session, delivery["id"]))

    def test_download_deadline_does_not_skip_fifo_and_retry_after_wins(self):
        row = self.state.claim_attachment(1, "session", "/tmp/a", "a", "", 1, file_id="remote", now=100)
        self.state.enqueue_attachment("session", "/tmp/b", "b", "", now=100)
        self.state.start_attachment_download(row["id"], now=100)
        self.state.finish_attachment_download(row["id"], "temporary", now=100, retry_after=30)
        self.assertEqual(self.state.attachment_next_wake("session", now=100), 130)
        self.assertIsNone(self.state.prepare_attachment_delivery("session", now=100))
        self.assertEqual(self.state.pending_attachment_sessions(), ["session"])
        self.state.finish_attachment_download(row["id"], now=130)
        delivery = self.state.prepare_attachment_delivery("session", now=130)
        self.assertEqual(delivery["prompt"], "Файл: /tmp/a\n\nФайл: /tmp/b")
        self.state.start_attachment_delivery(delivery["id"], now=130)
        self.state.finish_attachment_delivery(delivery["id"], "busy", now=130)
        self.assertEqual(self.state.attachment_next_wake("session", now=130), 130.5)


if __name__ == "__main__":
    unittest.main()
