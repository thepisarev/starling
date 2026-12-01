import sqlite3
import tempfile
import unittest
from pathlib import Path

from starling.state import StateStore


class StateTests(unittest.TestCase):
    def test_migrates_action_tokens_from_pre_group_schema(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.sqlite3"
            db = sqlite3.connect(path)
            db.execute(
                "CREATE TABLE action_tokens (token TEXT PRIMARY KEY, action TEXT "
                "NOT NULL, payload TEXT NOT NULL, expires_at REAL NOT NULL)"
            )
            db.commit()
            db.close()
            state = StateStore(path)
            columns = {
                str(row[1])
                for row in state._db.execute("PRAGMA table_info(action_tokens)")
            }
            self.assertIn("group_id", columns)
            state.close()

    def test_active_session_routes_and_cursor_survive_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.sqlite3"
            state = StateStore(path)
            state.set_active_session("s-one")
            state.remember_route(42, "s-two")
            state.save_cursor(
                "s-one",
                claude_session_id="uuid",
                transcript_path="/tmp/session.jsonl",
                byte_offset=123,
                last_status="busy",
                pending=True,
            )
            self.assertTrue(state.claim_update(12345))
            self.assertFalse(state.claim_update(12345))
            token = state.create_action("stop", {"session_id": "s-one"})
            self.assertEqual(
                state.consume_action(token), ("stop", {"session_id": "s-one"})
            )
            self.assertIsNone(state.consume_action(token))
            self.assertFalse(state.update_processed(54321))
            state.mark_update_processed(54321)
            self.assertTrue(state.update_processed(54321))
            state.close()

            state = StateStore(path)
            self.assertEqual(state.active_session(), "s-one")
            self.assertEqual(state.route_for_message(42), "s-two")
            self.assertEqual(
                state.cursor("s-one"),
                {
                    "claude_session_id": "uuid",
                    "transcript_path": "/tmp/session.jsonl",
                    "byte_offset": 123,
                    "last_status": "busy",
                    "pending": True,
                },
            )
            state.close()

    def test_recent_sessions_preserve_owner_order_for_live_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = StateStore(Path(directory) / "state.sqlite3")
            state.set_active_session("s-one")
            state.set_active_session("s-two")
            state.set_active_session("s-three")
            self.assertEqual(
                state.recent_sessions(), ["s-three", "s-two", "s-one"]
            )
            state.set_active_session("s-two")
            self.assertEqual(
                state.recent_sessions(), ["s-two", "s-three", "s-one"]
            )
            state.close()

    def test_action_group_is_consumed_as_a_unit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = StateStore(Path(directory) / "state.sqlite3")
            allow = state.create_action(
                "permission", {"decision": "allow"}, group_id="permission:event"
            )
            deny = state.create_action(
                "permission", {"decision": "deny"}, group_id="permission:event"
            )
            self.assertEqual(
                state.consume_action(allow), ("permission", {"decision": "allow"})
            )
            self.assertIsNone(state.consume_action(deny))
            state.close()

    def test_pending_questions_do_not_overwrite_each_other(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = StateStore(Path(directory) / "state.sqlite3")
            first = {"event_id": "event-1", "session_id": "s-one", "index": 0}
            second = {"event_id": "event-2", "session_id": "s-two", "index": 0}
            state.set_pending_question(first)
            state.set_pending_question(second, activate=False)
            self.assertEqual(state.pending_question(), first)
            self.assertEqual(state.pending_question("event-2"), second)
            self.assertEqual(state.pending_question_count(), 2)
            state.clear_pending_question("event-1")
            self.assertIsNone(state.pending_question())
            self.assertEqual(state.pending_question("event-2"), second)
            state.close()

    def test_sweep_expired_questions_clears_only_expired_active(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            state = StateStore(Path(directory) / "state.sqlite3")
            expired = {"event_id": "old", "expires_at": 10}
            current = {"event_id": "new", "expires_at": 30}
            state.set_pending_question(expired)
            state.set_pending_question(current, activate=False)
            self.assertEqual(state.sweep_expired_questions(now=20), ["old"])
            self.assertIsNone(state.pending_question())
            self.assertEqual(state.pending_question("new"), current)
            state.close()


if __name__ == "__main__":
    unittest.main()
