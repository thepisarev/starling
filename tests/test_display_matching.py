import json
import tempfile
import unittest
from pathlib import Path

from starling.display import OrderedReplyMatcher, normalize_reply, text_digest
from starling.state import StateStore
from starling.transcript import read_assistant_records, turn_started_after


class DisplayMatchingTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "g.jsonl"
        self.state = StateStore(Path(temp.name) / "bridge.db")
        self.addCleanup(self.state.close)
        self.origin = dict(transcript_path=str(self.path), claude_session_id="g",
                           origin="display", turn_id="display-uuid", turn_start=40,
                           turn_stop=100, timestamp=99, prompt_end=30)

    def test_normalization_matches_row_digest_and_exact_tag_pattern(self):
        for tag in ("cc-memory", "cc_memory", "ccmemory", "CC-MEMORY", "CC_MEMORY", "CCMEMORY"):
            row = {"type": "assistant", "turnId": "unrelated", "version": "2.1.337",
                   "message": {"content": [{"type": "text", "text": f"A<{tag} x> B</{tag}>"},
                                           {"type": "text", "text": "C\u2003D"}]}}
            self.path.write_text(json.dumps(row) + "\n")
            record, = read_assistant_records(self.path, 0).records
            self.assertEqual(record.normalized_row_hash, text_digest("ABCD"))
            self.assertEqual(record.turn_id, "")
            self.assertEqual(record.claude_version, "2.1.337")
        self.assertEqual(normalize_reply("<cc-memoryX>"), "<cc-memoryX>")
        self.assertIn("<cc-memory", normalize_reply("<cc-memory " + "a" * 1025 + ">"))

    def test_ordered_spans_include_partial_and_repeated_blocks(self):
        match = OrderedReplyMatcher(["prefixA", "ABB", "C"])
        self.assertTrue(match("A"))
        self.assertTrue(match("AB"))
        self.assertTrue(match("longerBC!"))
        self.assertFalse(match("B"))
        match = OrderedReplyMatcher(["short", "shorter"])
        self.assertTrue(match("shorter"))
        self.assertTrue(match("shorter"))
        self.assertFalse(match("shorter"))

    def test_transcript_identity_is_irrelevant_and_stop_identity_is_checked(self):
        for i, (kind, text, turn) in enumerate((
                ("transcript", "onetwo", "unrelated"),
                ("stop", "wrong", "another-display-turn"),
                ("stop", "right", "display-uuid"))):
            prefix = "record:" if kind == "transcript" else "hook:"
            source = dict(self.origin, origin=kind, reply_normalized=text, turn_id=turn)
            self.state.enqueue_delivery("s", prefix + str(i), {"source": source})
        match = self.state.display_matcher("s", self.origin)
        self.assertTrue(match("onetwo"))
        self.assertFalse(match("onetwo"))
        self.assertFalse(match("wrong"))
        self.assertTrue(match("right"))

    def test_late_repeated_records_claim_only_recovered_span(self):
        self.state.enqueue_delivery("s", "display:1", {"source": dict(self.origin, reply_normalized="go")})
        incoming = dict(self.origin, origin="transcript", turn_id="transcript-turn", reply_normalized="go")
        for record_id, expected in (("record-A", True), ("record-A", True), ("record-B", False)):
            self.assertEqual(self.state.owns_reply_text("s", dict(incoming, record_id=record_id),
                                                       "", display_only=True), expected)

    def test_turn_admission_survives_different_source_keys_and_later_turns(self):
        payload = {"source": dict(self.origin, reply_normalized="abc")}
        first = self.state.enqueue_delivery("s", "hook:1", payload)
        later = {"source": dict(payload["source"], turn_id="later")}
        self.state.enqueue_delivery("s", "display:later", later)
        self.assertEqual(first, self.state.enqueue_delivery("s", "display:1", payload))
        self.assertEqual(len(self.state.deliveries()), 2)

    def test_reverse_multiblock_claims_respect_previous_transcript_ownership(self):
        owned = dict(self.origin, origin="transcript", reply_normalized="go", record_id="first")
        self.state.enqueue_delivery("s", "record:first", {"source": owned})
        self.state.enqueue_delivery("s", "display:1", {"source": dict(self.origin, reply_normalized="gogo")})
        for record_id, expected in (("first", True), ("second", True), ("third", True), ("fourth", False)):
            self.assertEqual(self.state.owns_reply_text("s", dict(owned, record_id=record_id),
                                                       "", display_only=True), expected)

    def test_turn_start_rejects_steered_old_turn_and_uncertain_start(self):
        def line(kind, stamp, **message):
            return json.dumps(dict(type=kind, timestamp=stamp, message=message, sessionId="g")) + "\n"
        old = line("user", 10, content="start")
        steer = line("user", 60, content="steer")
        for rows, expected in ((old + steer, False), (steer, True),
                               (old + line("assistant", 40, stop_reason="end_turn") + steer, True),
                               (line("user", None, content="unknown") + steer, False)):
            self.path.write_text(rows)
            self.assertEqual(turn_started_after(self.path, "g", self.path.stat().st_size, 50), expected)
            self.assertFalse(turn_started_after(self.path, "g", self.path.stat().st_size, 50, 59))
            self.assertFalse(turn_started_after(self.path, "other", self.path.stat().st_size, 50))
            self.assertFalse(turn_started_after(self.path, "g", None, 50))


if __name__ == "__main__":
    unittest.main()
