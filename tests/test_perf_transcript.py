import asyncio
import json
import statistics
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from starling.bot import Bridge
from starling.config import Config
from starling.state import StateStore
from starling.transcript import (
    read_assistant_records,
    transcript_fingerprint,
    transcript_fingerprint_matches,
)


class TranscriptPerformanceTests(unittest.TestCase):
    def test_large_held_suffix_and_growing_partial_row_read_only_new_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            encode = lambda value: (json.dumps(value) + "\n").encode()
            pending = {"type": "assistant", "cwd": str(root), "message": {"id": "m", "content": [
                {"type": "tool_use", "name": "SendUserFile", "id": "tool", "input": {"files": ["x.txt"]}},
            ]}}
            duplicate = {"type": "assistant", "message": {"id": "m", "content": "withheld"}}
            row = encode({"type": "user", "message": {"content": "x" * 8192}})
            with path.open("wb") as stream:
                stream.write(encode(pending) + encode(duplicate))
                for _ in range(101):
                    stream.write(row * 128)
                stream.write(encode(duplicate))
            self.assertGreaterEqual(path.stat().st_size, 100 * 1024 * 1024)
            state_path = root / "state.sqlite"
            state = StateStore(state_path)
            key = ("s", str(path), "c")

            def checkpoint(result, reset=False):
                state.save_transcript_generation(*key, result.new_offset,
                    transcript_fingerprint(path, result.scan_offset), occurrences=result.occurrences,
                    reset_occurrences=reset, scan_offset=result.scan_offset,
                    partial_start=result.partial_start, pending_tools=result.pending_tools,
                    deferred_records=result.deferred_records)

            class CountedReader:
                def __init__(self, stream):
                    self.stream = stream
                def __enter__(self):
                    return self
                def __exit__(self, *args):
                    return self.stream.__exit__(*args)
                def __getattr__(self, name):
                    return getattr(self.stream, name)
                def read(self, *args):
                    value = self.stream.read(*args)
                    byte_counts.append(len(value))
                    return value
                def readline(self, *args):
                    value = self.stream.readline(*args)
                    byte_counts.append(len(value))
                    return value

            original_open = Path.open
            def counted_open(candidate, *args, **kwargs):
                stream = original_open(candidate, *args, **kwargs)
                return CountedReader(stream) if candidate == path else stream

            def resume():
                generation = state.transcript_generation(*key)
                return read_assistant_records(path, generation["scan_offset"],
                    state.transcript_occurrences(*key), pending_tools=state.transcript_pending_tools(*key),
                    partial_start=generation["partial_start"])

            try:
                first = read_assistant_records(path, 0, {}, pending_tools={})
                self.assertEqual(first.new_offset, 0)
                self.assertEqual(first.scan_offset, path.stat().st_size)
                self.assertEqual(len(first.deferred_records), 2)
                checkpoint(first, reset=True)
                state.close()
                state = StateStore(state_path)
                # Pending origins, withheld output and counts survive restart.
                for _ in range(3):
                    addition = encode({"type": "progress", "data": "new"})
                    with path.open("ab") as stream:
                        stream.write(addition)
                    byte_counts = []
                    with patch.object(Path, "open", counted_open):
                        result = resume()
                    self.assertEqual(sum(byte_counts), len(addition))
                    self.assertEqual(result.records, ())
                    self.assertEqual(result.deferred_records, ())
                    self.assertEqual(result.pending_tools, {})
                    checkpoint(result)
                # A large unfinished JSON row also advances the scan position.
                fragment = b'{"type":"user","message":{"content":"' + b"x" * 1024 * 1024
                with path.open("ab") as stream:
                    stream.write(fragment)
                result = resume()
                checkpoint(result)
                partial_start = result.partial_start
                state.close()
                state = StateStore(state_path)
                for _ in range(3):
                    with path.open("ab") as stream:
                        stream.write(b"y" * 100)
                    byte_counts = []
                    with patch.object(Path, "open", counted_open):
                        result = resume()
                    self.assertEqual(sum(byte_counts), 100)
                    self.assertEqual(result.partial_start, partial_start)
                    checkpoint(result)
                with path.open("ab") as stream:
                    stream.write(b'"}}\n')
                    stream.write(encode({"type": "user", "message": {"content": [
                        {"type": "tool_result", "tool_use_id": "tool"},
                    ]}, "toolUseResult": {"attachments": [
                        {"path": str(root / "x.txt"), "pathValidated": True},
                    ]}}))
                result = resume()
                ready = state.ready_transcript_records(*key, result)
                self.assertEqual(len(ready), 3)
                self.assertEqual(ready[0].files[0].path, "x.txt")
                self.assertEqual([record.text for record in ready[1:]], ["withheld", "withheld"])
                self.assertEqual(len({record.record_id for record in ready}), 3)
                self.assertEqual(result.new_offset, path.stat().st_size)
                self.assertIsNone(result.partial_start)
                checkpoint(result)
                self.assertEqual(state.ready_transcript_records(*key, resume()), ())
                self.assertEqual(state.transcript_pending_tools(*key).values, {})
            finally:
                state.close()

    def test_large_transcript_idle_append_and_rebuild_are_incremental(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            # Real JSONL bytes, not a sparse file: >100 MiB of tool/user history.
            row = (json.dumps({"type": "user", "message": {"content": "x" * 8192}}) + "\n").encode()
            with path.open("wb") as stream:
                block = row * 128
                for _ in range(101):
                    stream.write(block)
            self.assertGreaterEqual(path.stat().st_size, 100 * 1024 * 1024)
            answer = (json.dumps({"type": "assistant", "message": {"content": "again"}}) + "\n").encode()
            with path.open("ab") as stream:
                stream.write(answer)
            state_path = Path(directory) / "state.sqlite"
            state = StateStore(state_path)
            try:
                # The first reconstruction is allowed to scan the history.
                rebuilt = read_assistant_records(path, 0, {})
                state.save_transcript_generation("s", str(path), "c", rebuilt.new_offset,
                    transcript_fingerprint(path, rebuilt.new_offset),
                    occurrences=rebuilt.occurrences, reset_occurrences=True)
                # A process restart recovers counters without parsing old JSONL.
                state.close()
                state = StateStore(state_path)
                generation = state.transcript_generation("s", str(path), "c")
                counts = state.transcript_occurrences("s", str(path), "c")
                elapsed = []
                for _ in range(5):
                    started = time.perf_counter()
                    self.assertTrue(transcript_fingerprint_matches(generation["fingerprint"],
                        transcript_fingerprint(path, rebuilt.new_offset)))
                    with patch("starling.transcript.json.loads", side_effect=AssertionError("history parsed")):
                        idle = read_assistant_records(path, rebuilt.new_offset, counts)
                    self.assertEqual(idle.records, ())
                    self.assertEqual(idle.occurrences, {})
                    elapsed.append(time.perf_counter() - started)
                # Median tolerates a scheduler pause while enforcing the 50ms goal.
                self.assertLess(statistics.median(elapsed), 0.05)
                # Exercise the whole idle watcher transfer, including thread hops
                # and durable state, on the same >100 MiB transcript.
                config = Config("test", 1, Path("/bin/false"), Path(directory) / "bridge",
                                "test", "https://example.invalid", "test", 1, 1, 1,
                                claude_projects_dir=Path(directory))
                bridge = Bridge(config)
                bridge.state.save_live_cursor("s", claude_session_id="c", transcript_path=str(path),
                                              byte_offset=rebuilt.new_offset)
                bridge.state.save_transcript_generation("s", str(path), "c", rebuilt.new_offset,
                    generation["fingerprint"], occurrences=rebuilt.occurrences, reset_occurrences=True)

                info = {"id": "s", "active": True, "claude": {
                    "sessionId": "c", "transcript": str(path), "status": "idle"}}
                bridge._set_live_owners([info])
                asyncio.run(bridge._baseline_session(info))

                async def idle_passes():
                    samples = []
                    for _ in range(5):
                        started = time.perf_counter()
                        await bridge._flush_live(SimpleNamespace(bot=None), session_id="s", title="s",
                            claude_session_id="c", transcript=str(path), status="idle")
                        samples.append(time.perf_counter() - started)
                    return samples

                try:
                    with patch("starling.bot.read_assistant_records", side_effect=AssertionError("idle full scan")), \
                            patch.object(bridge, "_scan_live_transcript", wraps=bridge._scan_live_transcript) as scan:
                        self.assertLess(statistics.median(asyncio.run(idle_passes())), 0.05)
                        self.assertEqual(scan.call_count, 1)
                finally:
                    bridge.state.close()
                # The historical two-argument EOF API is also constant-cost.
                with patch("starling.transcript.json.loads", side_effect=AssertionError("history parsed")):
                    self.assertEqual(read_assistant_records(path, rebuilt.new_offset).records, ())
                with path.open("ab") as stream:
                    stream.write(answer)
                with patch("starling.transcript.json.loads", wraps=json.loads) as loads:
                    appended = read_assistant_records(path, rebuilt.new_offset, counts)
                self.assertEqual(loads.call_count, 1)
                self.assertEqual(len(appended.records), 1)
                self.assertNotEqual(appended.records[0].record_id, rebuilt.records[0].record_id)
                self.assertEqual(len(appended.occurrences), 1)
                # Inode replacement requires one full reconstruction; afterwards
                # every unchanged pass must again parse zero historical bytes.
                replacement = path.with_suffix(".replacement")
                path.rename(replacement)
                with replacement.open("rb") as source, path.open("wb") as target:
                    while chunk := source.read(1024 * 1024):
                        target.write(chunk)
                self.assertFalse(transcript_fingerprint_matches(generation["fingerprint"],
                    transcript_fingerprint(path, rebuilt.new_offset)))
                rebuilt = read_assistant_records(path, 0, {})
                for _ in range(3):
                    with patch("starling.transcript.json.loads", side_effect=AssertionError("rescan repeated")):
                        self.assertEqual(read_assistant_records(path, rebuilt.new_offset, rebuilt.occurrences).records, ())
            finally:
                state.close()


if __name__ == "__main__":
    unittest.main()
