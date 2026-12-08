import tempfile
import unittest
from pathlib import Path

from starling.state import StateStore


class TopicStateTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "state.db"
        self.state = StateStore(self.path)
        self.addCleanup(lambda: self.state.close())

    def test_single_retry_after_timeout_survives_restart_and_counts_for_rate_limit(self):
        first = self.state.begin_topic(1, "s-a", "x", 10)
        self.assertIsNotNone(first)
        self.assertIsNone(self.state.begin_topic(1, "s-a", "x", 129))
        self.state.close()
        self.state = StateStore(self.path)
        with self.assertLogs("starling.state", level="WARNING"):
            self.assertEqual(self.state.begin_topic(1, "s-a", "x", 130), first)
        self.assertEqual(self.state.topic(1, "s-a")["created_at"], 10)
        for i in range(4):
            self.assertIsNotNone(self.state.begin_topic(1, str(i), "y", 131))
        self.assertIsNone(self.state.begin_topic(1, "s-more", "z", 132))
        self.assertIsNone(self.state.begin_topic(1, "s-a", "x", 1000))

    def test_equal_names_create_independently_and_recover_only_unambiguous_threads(self):
        a = self.state.begin_topic(1, "s-a", "work", 0)
        b = self.state.begin_topic(1, "s-b", "work", 0)
        self.assertNotEqual(a, b)
        self.state.recover_topic(1, 10, "work", 1)
        self.assertIsNone(self.state.topic_by_thread(1, 10))
        self.assertEqual(self.state.finish_topic(b, 20), 20)
        self.state.recover_topic(1, 20, "work", 1)
        self.state.recover_topic(1, 10, "work", 1)
        self.assertEqual(self.state.topic_by_thread(1, 20)["session_id"], "s-b")
        self.assertEqual(self.state.topic_by_thread(1, 10)["session_id"], "s-a")

    def test_late_duplicate_after_retry_cannot_be_bound_to_another_session(self):
        a = self.state.begin_topic(1, "s-a", "work", 0)
        self.state.begin_topic(1, "s-a", "work", 120)
        self.assertEqual(self.state.finish_topic(a, 20), 20)
        self.state.begin_topic(1, "s-b", "work", 121)
        # The second HTTP response was the only one received. The first
        # topic's service update arrives while another session is pending.
        self.state.recover_topic(1, 10, "work", 121)
        self.assertIsNone(self.state.topic(1, "s-b")["thread_id"])

    def test_original_service_update_can_win_race_with_retry_response(self):
        a = self.state.begin_topic(1, "s-a", "work", 0)
        self.state.begin_topic(1, "s-a", "work", 120)
        self.state.recover_topic(1, 10, "work", 0)
        self.assertEqual(self.state.finish_topic(a, 20), 10)
        self.assertIsNone(self.state.topic_by_thread(1, 20))

    def test_prune_all_old_attempts_without_losing_mappings_or_reusing_ids(self):
        a = self.state.begin_topic(1, "s-a", "work", 0)
        b = self.state.begin_topic(1, "s-b", "work", 0)
        self.state.finish_topic(a, 10)
        now = 7 * 86400 + 1
        self.state.prune_attachment_history(now=now)
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM topic_attempts").fetchone()[0], 0)
        self.assertEqual(self.state.topic_by_thread(1, 10)["attempt_id"], a)
        c = self.state.begin_topic(1, "s-c", "work", now)
        self.assertGreater(c, b)
        self.assertEqual(self.state.begin_topic(1, "s-b", "work", now), b)
        self.assertEqual(self.state.finish_topic(b, 20), 20)
        self.assertIsNone(self.state.topic(1, "s-c")["thread_id"])

    def test_draining_observes_only_own_cursor_deliveries_and_outstanding_receipts(self):
        self.state.mark_pending("s-else")
        self.assertFalse(self.state.topic_delivery_pending("s-a"))
        self.assertTrue(self.state.topic_delivery_pending("s-else"))
        item = self.state.enqueue_delivery("s-a", "turn", {})
        self.assertTrue(self.state.topic_delivery_pending("s-a"))
        self.state.update_delivery(item, status="sent")
        self.assertFalse(self.state.topic_delivery_pending("s-a"))
        self.state.enqueue_attachment_text("s-a", "text", telegram_message_id=12)
        receipt = self.state.attachment_for_message(12)["id"]
        self.state.save_attachment_signal(receipt, chat_id=1)
        self.assertTrue(self.state.topic_delivery_pending("s-a"))
        self.state.save_attachment_signal(receipt, signal_dirty=0)
        self.assertFalse(self.state.topic_delivery_pending("s-a"))
