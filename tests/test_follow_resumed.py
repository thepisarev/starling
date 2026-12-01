"""A stopped recipient is followed only into its own resumed conversation."""
import tempfile
import unittest
from pathlib import Path

from starling.bot import Bridge
import test_watcher


class FollowResumedTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.bridge = Bridge(test_watcher.WatcherTests().config(root))
        self.addCleanup(self.bridge.state.close)
        self.transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
        self.transcript.write_text("")
        self.bridge.state.save_cursor("s-old", claude_session_id=self.transcript.stem,
            transcript_path=str(self.transcript), byte_offset=0, last_status="idle", pending=False)
        self.bridge.state.set_active_session("s-old")

    def live(self, session_id, transcript):
        return {"id": session_id, "active": True, "title": session_id,
                "claude": {"transcript": str(transcript), "sessionId": Path(transcript).stem}}

    def test_resumed_conversation_becomes_the_recipient(self):
        other = Path(self.temp.name) / "other.jsonl"
        chosen = self.bridge._select_live_session([self.live("s-other", other), self.live("s-new", self.transcript)])
        self.assertEqual(chosen["id"], "s-new")
        self.assertEqual(self.bridge.state.active_session(), "s-new")

    def test_unrelated_or_ambiguous_sessions_are_never_chosen(self):
        other = Path(self.temp.name) / "other.jsonl"
        self.assertIsNone(self.bridge._select_live_session([self.live("s-other", other)]))
        self.assertIsNone(self.bridge._select_live_session(
            [self.live("s-a", self.transcript), self.live("s-b", self.transcript)]))
        self.assertEqual(self.bridge.state.active_session(), "s-old")


if __name__ == "__main__":
    unittest.main()
