import json
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

from starling.state import StateStore
from starling.transcript import (
    latest_user_prompt_end,
    read_assistant_records,
    read_assistant_text,
    transcript_fingerprint,
    transcript_fingerprint_matches,
)


class TranscriptTests(unittest.TestCase):
    def test_truncated_file_does_not_replay_from_zero(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            path.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "text", "text": "Old"}]},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            result = read_assistant_text(path, path.stat().st_size + 100)
            self.assertEqual(result.text, "")
            self.assertEqual(result.new_offset, path.stat().st_size)

    def test_extracts_only_assistant_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            records = [
                {"type": "user", "message": {"content": "hello"}},
                {
                    "type": "assistant",
                    "message": {
                        "content": [
                            {"type": "thinking", "thinking": "secret"},
                            {"type": "text", "text": "First"},
                        ]
                    },
                },
                {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": "Second"}]},
                },
            ]
            path.write_text(
                "".join(json.dumps(record) + "\n" for record in records),
                encoding="utf-8",
            )
            result = read_assistant_text(path, 0)
            self.assertEqual(result.text, "First\n\nSecond")
            self.assertEqual(result.new_offset, path.stat().st_size)

    def test_fallback_text_skips_sidechains(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            rows = [
                {"type": "assistant", "isSidechain": True, "message": {"content": [{"type": "text", "text": "Hidden"}]}},
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Visible"}]}},
            ]
            path.write_text(
                "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
            )
            self.assertEqual(read_assistant_text(path, 0).text, "Visible")

    def test_narration_between_tool_calls_is_delivered_but_thinking_is_not(self) -> None:
        # 08.12: Claude Code stores text written between tool calls as a
        # thinking block of an entry with thinkingDisplay "updates".
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            rows = [
                {"type": "assistant", "thinkingDisplay": "updates", "message": {"content": [
                    {"type": "thinking", "thinking": "Narration the owner sees", "signature": "x"}]}},
                {"type": "assistant", "message": {"content": [
                    {"type": "thinking", "thinking": "Private reasoning", "signature": "y"}]}},
                {"type": "assistant", "thinkingDisplay": "updates", "message": {"content": [
                    {"type": "thinking", "thinking": "", "signature": "z"}]}},
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            self.assertEqual(read_assistant_text(path, 0).text, "Narration the owner sees")

    def test_does_not_commit_partial_last_record(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            complete = json.dumps(
                {
                    "type": "assistant",
                    "message": {"content": [{"type": "text", "text": "Ready"}]},
                }
            )
            path.write_bytes((complete + "\n" + '{"type":"assistant"').encode())
            result = read_assistant_text(path, 0)
            self.assertEqual(result.text, "Ready")
            self.assertEqual(result.new_offset, len((complete + "\n").encode()))

    def test_live_records_are_separate_and_skip_sidechains(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            rows = [
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "First"}]}},
                {"type": "assistant", "isSidechain": True, "message": {"content": [{"type": "text", "text": "Hidden"}]}},
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Second"}, {"type": "tool_use", "name": "Bash"}]}},
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            result = read_assistant_records(path, 0)
            self.assertEqual([record.text for record in result.records], ["First", "Second"])
            self.assertEqual(result.new_offset, path.stat().st_size)

    def test_extracts_native_send_user_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            contents = [
                [{"type": "text", "text": "Вот файлы"},
                 {"type": "tool_use", "name": "SendUserFile", "id": "toolu_fail",
                  "input": {"files": ["docs/failed.md"]}}],
                [{"type": "tool_use", "name": "SendUserFile", "id": "toolu_file",
                  "input": {"files": ["docs/report.md"], "caption": "Отчёт"}}],
            ]
            tool = "".join(json.dumps({
                "type": "assistant", "cwd": "/workspace",
                "message": {"id": "msg_same_turn", "content": content},
            }) + "\n" for content in contents)
            path.write_text(tool, encoding="utf-8")
            pending = read_assistant_records(path, 0)
            self.assertEqual(pending.records, ())
            with path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({
                    "type": "user", "message": {"content": [{
                        "type": "tool_result", "tool_use_id": "toolu_fail", "is_error": True,
                    }]},
                }) + "\n")
                stream.write(json.dumps({
                    "type": "user",
                    "message": {"content": [{"type": "tool_result", "tool_use_id": "toolu_file"}]},
                    "toolUseResult": {"attachments": [{
                        "path": "/workspace/docs/report.md", "pathValidated": True,
                    }]},
                }) + "\n")
            records = read_assistant_records(path, 0).records
            self.assertEqual(records[0].text, "Вот файлы")
            record = records[1]
            self.assertEqual(record.files[0].path, "docs/report.md")

    def test_incremental_duplicate_counts_survive_pending_tool_and_partial_line(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            duplicate = {"type": "assistant", "message": {"id": "m", "content": "repeat"}}
            tool = {"type": "assistant", "cwd": "/workspace", "message": {"id": "m", "content": [
                {"type": "tool_use", "name": "SendUserFile", "id": "file",
                 "input": {"files": ["report.txt"]}},
            ]}}
            encode = lambda event: (json.dumps(event) + "\n").encode()
            path.write_bytes(encode(duplicate))
            first = read_assistant_records(path, 0, {})
            counts = dict(first.occurrences)
            with path.open("ab") as stream:
                stream.write(encode(tool) + encode(duplicate) + encode(duplicate)[:20])
            pending = read_assistant_records(path, first.new_offset, counts)
            self.assertEqual(pending.new_offset, first.new_offset)
            self.assertEqual(pending.records, ())
            self.assertEqual(pending.occurrences, {})
            self.assertEqual(counts, first.occurrences)
            self.assertEqual(read_assistant_records(path, pending.new_offset, counts), pending)
            with path.open("ab") as stream:
                stream.write(encode(duplicate)[20:])
                stream.write(encode({"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "file", "is_error": True},
                ]}}))
            done = read_assistant_records(path, pending.new_offset, counts)
            all_records = read_assistant_records(path, 0, {}).records
            self.assertEqual([r.record_id for r in first.records + done.records],
                             [r.record_id for r in all_records])
            self.assertEqual(len({r.record_id for r in all_records}), 3)
            counts.update(done.occurrences)
            self.assertEqual(counts, read_assistant_records(path, 0, {}).occurrences)

    def test_parser_checkpoint_rolls_back_offsets_counts_and_pending_together(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "session.jsonl"
            path.write_text(json.dumps({"type": "assistant", "message": {"content": [
                {"type": "tool_use", "name": "SendUserFile", "id": "fail", "input": {"files": ["x"]}},
            ]}}) + "\n")
            result = read_assistant_records(path, 0, {}, pending_tools={})
            state = StateStore(root / "state.sqlite")
            try:
                key = ("s", str(path), "c")
                state.save_transcript_generation(*key, 0, "before", occurrences={}, reset_occurrences=True)
                state._db.executescript("""
                    CREATE TRIGGER fail_checkpoint BEFORE INSERT ON transcript_pending_tools
                    BEGIN SELECT RAISE(ABORT, 'checkpoint test'); END;
                """)
                with self.assertRaises(sqlite3.IntegrityError):
                    state.save_transcript_generation(*key, result.new_offset, "after",
                        occurrences=result.occurrences, scan_offset=result.scan_offset,
                        partial_start=result.partial_start, pending_tools=result.pending_tools,
                        deferred_records=result.deferred_records)
                self.assertEqual(state.transcript_generation(*key)["scan_offset"], 0)
                self.assertEqual(state.transcript_generation(*key)["fingerprint"], "before")
                self.assertEqual(state.transcript_occurrences(*key), {})
                self.assertEqual(state.transcript_pending_tools(*key).values, {})
                state.close()
                state = StateStore(root / "state.sqlite")
                self.assertEqual(state.transcript_occurrences(*key), {})
                self.assertEqual(state.transcript_pending_tools(*key).values, {})
            finally:
                state.close()

    def test_checkpoint_detects_inode_truncation_and_same_size_middle_write(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            path.write_bytes(b"a" * 100_000)
            checkpoint = transcript_fingerprint(path, 100_000)
            with path.open("ab") as stream:
                stream.write(b"append")
            self.assertTrue(transcript_fingerprint_matches(checkpoint, transcript_fingerprint(path, 100_000)))
            checkpoint = transcript_fingerprint(path, 100_000)
            with path.open("r+b") as stream:
                stream.seek(50_000)
                stream.write(b"b")
            stat = path.stat()
            os.utime(path, ns=(stat.st_atime_ns, stat.st_mtime_ns + 1_000_000))
            self.assertFalse(transcript_fingerprint_matches(checkpoint, transcript_fingerprint(path, 100_000)))
            checkpoint = transcript_fingerprint(path, 100_000)
            replacement = path.with_suffix(".new")
            replacement.write_bytes(path.read_bytes())
            replacement.replace(path)
            self.assertFalse(transcript_fingerprint_matches(checkpoint, transcript_fingerprint(path, 100_000)))
            checkpoint = transcript_fingerprint(path, 100_000)
            with path.open("r+b") as stream:
                stream.truncate(90_000)
            self.assertFalse(transcript_fingerprint_matches(checkpoint, transcript_fingerprint(path, 100_000)))

    def test_latest_user_prompt_ignores_tool_results(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            old = {
                "type": "assistant",
                "message": {"content": [{"type": "text", "text": "Old answer"}]},
            }
            prompt = {
                "type": "user",
                "message": {"content": [{"type": "text", "text": "New task"}]},
            }
            tool_result = {
                "type": "user",
                "message": {
                    "content": [{"type": "tool_result", "content": "noise"}]
                },
            }
            answer = {
                "type": "assistant",
                "message": {"content": [{"type": "text", "text": "Working"}]},
            }
            old_line = (json.dumps(old) + "\n").encode()
            prompt_line = (json.dumps(prompt) + "\n").encode()
            path.write_bytes(
                old_line
                + prompt_line
                + (json.dumps(tool_result) + "\n" + json.dumps(answer) + "\n").encode()
            )
            self.assertEqual(latest_user_prompt_end(path), len(old_line + prompt_line))


if __name__ == "__main__":
    unittest.main()
