"""Bounded migration, incremental provenance and idle transcript regressions."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from starling.bot import Bridge
from starling.state import StateStore
from starling.transcript import (
    RECOVERY_WINDOW, bounded_tail_start, latest_user_prompt_end,
    read_assistant_records, recent_recovery_start, transcript_fingerprint,
)
import test_watcher


def row(kind, text, **extra):
    return (json.dumps(dict(type=kind, message={"content": text}, **extra)) + "\n").encode()


class TranscriptPerformanceTests(unittest.IsolatedAsyncioTestCase):
    async def test_large_baseline_idle_restart_and_same_size_rewrite(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            path.write_bytes(row("assistant", "old" * 600000, timestamp=time.time() - 3600)
                             + row("assistant", "skipped", uuid="baseline", timestamp=time.time()))
            config = test_watcher.WatcherTests().config(root)
            info = {"id": "s-one", "active": True, "claude": {
                "sessionId": "c", "transcript": str(path), "status": "busy"}}
            bridge = Bridge(config)
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(1)
            bridge.starling = test_watcher.FakeStarling([info])
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            end_of_history = path.stat().st_size
            with patch("starling.bot.read_assistant_records", wraps=read_assistant_records) as read:
                await bridge._watch_once(app, [info])
                self.assertTrue(read.call_args_list)
                self.assertTrue(all(call.args[1] > 0 for call in read.call_args_list))
            self.assertEqual(bridge.state.cursor("s-one")["byte_offset"], end_of_history)
            self.assertEqual(bridge.state.live_cursor("s-one")["byte_offset"], end_of_history)
            self.assertEqual(app.bot.messages, [])
            await bridge._watch_once(app, [info])
            with patch.object(bridge, "_scan_live_transcript", side_effect=AssertionError("idle scan")), \
                    patch.object(bridge.state, "ready_transcript_records", side_effect=AssertionError("idle payload read")):
                await bridge._watch_once(app, [info])
            self.assertEqual(app.bot.messages, [])
            # Rewrite same-length bytes; stat fingerprint invalidates the idle cache.
            original = path.read_bytes()
            path.write_bytes(original.replace(b"skipped", b"changed"))
            with patch.object(bridge, "_scan_live_transcript", wraps=bridge._scan_live_transcript) as scan:
                await bridge._watch_once(app, [info])
                self.assertEqual(scan.call_count, 1)
            self.assertEqual(app.bot.messages, [])
            restarted = Bridge(config)
            self.addCleanup(restarted.state.close)
            restarted.starling = test_watcher.FakeStarling([info])
            with path.open("ab") as stream:
                stream.write(row("assistant", "fresh", uuid="fresh", timestamp=time.time() + 1))
            await restarted._watch_once(app, [info])
            self.assertEqual(len(app.bot.messages), 1)
            self.assertIn("fresh", app.bot.messages[0][1])

    async def test_old_uuid_behind_large_service_tail_cannot_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            now = time.time()
            historical = row("assistant", "must stay skipped", uuid="old-uuid", timestamp=now - 5)
            path.write_bytes(historical + row("system", "padding" * 100000, timestamp=now - 1))
            bridge = Bridge(test_watcher.WatcherTests().config(root))
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(1)
            info = {"id": "s-one", "active": True, "claude": {
                "sessionId": "c", "transcript": str(path), "status": "busy"}}
            bridge.starling = test_watcher.FakeStarling([info])
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            await bridge._watch_once(app, [info])
            with path.open("ab") as stream:
                stream.write(historical)
                stream.write(row("assistant", "new answer", uuid="new-uuid", timestamp=now + 1))
            await bridge._watch_once(app, [info])
            self.assertEqual(len(app.bot.messages), 1)
            self.assertIn("new answer", app.bot.messages[0][1])

    async def test_unknown_large_history_rejects_untimed_replay_but_delivers_fresh_timestamp(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            historical = row("assistant", "untimed old answer", uuid="old-uuid")
            path.write_bytes(historical + row("system", "bookkeeping") * 20000)
            bridge = Bridge(test_watcher.WatcherTests().config(root))
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(1)
            info = {"id": "s-one", "active": True, "claude": {
                "sessionId": "c", "transcript": str(path), "status": "busy"}}
            bridge.starling = test_watcher.FakeStarling([info])
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            await bridge._watch_once(app, [info])
            with path.open("ab") as stream:
                stream.write(historical)
                stream.write(row("assistant", "fresh timestamp", uuid="new-uuid", timestamp=time.time() + 1))
            await bridge._watch_once(app, [info])
            self.assertEqual(len(app.bot.messages), 1)
            self.assertIn("fresh timestamp", app.bot.messages[0][1])

    async def test_known_timestamp_boundary_does_not_authorize_untimed_prefix_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            historical = row("assistant", "hidden untimed answer", uuid="hidden-old-uuid")
            now = time.time()
            padding = row("system", "bookkeeping", timestamp=now - 3600)
            path.write_bytes(historical + padding * 30000)
            self.assertGreater(path.stat().st_size, 1024 * 1024)
            bridge = Bridge(test_watcher.WatcherTests().config(root))
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(1)
            info = {"id": "s-one", "active": True, "claude": {
                "sessionId": "c", "transcript": str(path), "status": "busy"}}
            bridge.starling = test_watcher.FakeStarling([info])
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            await bridge._watch_once(app, [info])
            with path.open("ab") as stream:
                stream.write(historical)
                stream.write(row("assistant", "fresh dated reply", uuid="fresh-dated", timestamp=now - 1))
            await bridge._watch_once(app, [info])
            self.assertEqual(len(app.bot.messages), 1)
            self.assertIn("fresh dated reply", app.bot.messages[0][1])

    def test_repair_queries_only_missing_identities_at_the_latest_timestamp(self):
        with tempfile.TemporaryDirectory() as directory:
            db = StateStore(Path(directory) / "state.db")
            self.addCleanup(db.close)
            path = str(Path(directory).resolve() / "transcript")
            now = time.time()
            for key, stamp in (("old", now - 5), ("one", now), ("two", now), ("future", now + 500)):
                source = dict(origin="transcript", timestamp=stamp, record_id=key,
                              transcript_path=path, claude_session_id="c")
                db.complete_delivery(db.enqueue_delivery("s", "record:" + key, {"source": source}))
            rows = db.unsettled_watermark_sources("s", path, "c", 0, now)
            self.assertEqual({r["record_id"] for r in rows}, {"one", "two"})
            db.advance_transcript_watermark("s", path, "c", now, "one")
            rows = db.unsettled_watermark_sources("s", path, "c", now, now)
            self.assertEqual([r["record_id"] for r in rows], ["two"])

    async def test_stop_uses_durable_provenance_for_a_row_larger_than_hook_tail(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            path.write_bytes(row("user", "question"))
            offset = path.stat().st_size
            bridge = Bridge(test_watcher.WatcherTests().config(root))
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(1)
            bridge.state.set_active_session("s-one")
            info = {"id": "s-one", "active": True, "claude": {
                "sessionId": "c", "transcript": str(path), "status": "busy"}}
            bridge.starling = test_watcher.FakeStarling([info])
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            # Neither baseline repair nor Stop may hydrate old sent parts.
            old = bridge.state.enqueue_delivery("s-one", "record:old", {"parts": [{"text": "old"}]})
            bridge.state.complete_delivery(old)
            read = bridge.state.delivery

            def pending_only(key):
                self.assertNotEqual(key, old)
                return read(key)

            bridge.state.delivery = pending_only
            await bridge._watch_once(app, [info])
            bridge.state.save_cursor("s-one", claude_session_id="c", transcript_path=str(path),
                                     byte_offset=offset, last_status="busy", pending=True)
            with path.open("ab") as stream:
                stream.write(row("assistant", [{"type": "thinking", "thinking": "x" * (RECOVERY_WINDOW * 2)},
                                                {"type": "text", "text": "Final"}], uuid="final"))
            await bridge._watch_once(app, [info])
            self.assertEqual(app.bot.messages, [(1, "Final")])
            delivered = await bridge._handle_event(app, "large-stop", {
                "hook_event_name": "Stop", "_kzc_id": "s-one", "session_id": "c",
                "transcript_path": str(path), "last_assistant_message": "Final",
                "_created_at": time.time(), "_transcript_size": path.stat().st_size,
            }, titles={})
            self.assertTrue(delivered)
            self.assertEqual(app.bot.messages, [(1, "Final")])
            self.assertFalse(bridge.state.cursor("s-one")["pending"])

    async def test_baseline_reuses_one_owner_snapshot_but_rejects_mid_poll_symlink_swap(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            first = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            second = root / "123e4567-e89b-42d3-a456-426614174001.jsonl"
            alias = root / "123e4567-e89b-42d3-a456-426614174002.jsonl"
            first.write_bytes(row("assistant", "old first", uuid="first"))
            second.write_bytes(row("assistant", "foreign old history", uuid="second"))
            alias.symlink_to(first)
            bridge = Bridge(test_watcher.WatcherTests().config(root))
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(1)
            info = {"id": "s-one", "active": True, "claude": {
                "sessionId": "c", "transcript": str(alias), "status": "busy"}}
            bridge._set_live_owners([info])
            await bridge._baseline_session(info)
            bridge.state.save_cursor("s-one", claude_session_id="c", transcript_path=str(alias),
                                     byte_offset=first.stat().st_size, last_status="busy", pending=True)
            # Repeated phases need neither filesystem resolution nor writes
            # to reconfirm an identity already bound by this ownership poll.
            with patch.object(Path, "resolve", side_effect=AssertionError("baseline resolves again")):
                for _ in range(4):
                    await bridge._baseline_session(info)
            alias.unlink()
            alias.symlink_to(second)
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            self.assertFalse(await bridge._flush_live(app, session_id="s-one", title="test",
                claude_session_id="c", transcript=str(alias), status="busy"))
            self.assertEqual(app.bot.messages, [])
            delivered = await bridge._handle_event(app, "swapped-stop", {
                "hook_event_name": "Stop", "_kzc_id": "s-one", "session_id": "c",
                "transcript_path": str(alias), "last_assistant_message": "foreign old history",
                "_created_at": time.time(),
            }, titles={})
            self.assertFalse(delivered)
            self.assertEqual(app.bot.messages, [])
            self.assertIsNone(bridge.state.get_setting("stop_wait:swapped-stop"))
            # A new poll observes the new canonical target and baselines it;
            # neither target's historical answer becomes fresh output.
            bridge._set_live_owners([info], fresh_poll=True)
            await bridge._baseline_session(info)
            self.assertEqual(bridge.observed_transcripts["s-one"][0], str(second.resolve()))
            self.assertEqual(app.bot.messages, [])

    async def test_recovery_includes_recent_rows_larger_than_byte_tail(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "x.jsonl"
            old = row("assistant", "ancient" * 100000, timestamp=1)
            recent = row("assistant", "recent" * 100000, timestamp=100)
            path.write_bytes(old + recent + row("assistant", "last", timestamp=101))
            self.assertGreater(bounded_tail_start(path), len(old))
            self.assertEqual(recent_recovery_start(path, 90, 101, path.stat().st_size), len(old))

    async def test_untimed_history_and_unfinished_giant_have_bounded_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "x.jsonl"
            untimed = row("system", "bookkeeping")
            for content in (untimed * (RECOVERY_WINDOW * 8 // len(untimed)),
                            b'{"type":"assistant","message":{"content":"' + b"x" * (RECOVERY_WINDOW * 8)):
                path.write_bytes(content)
                reads = []
                original_open = Path.open

                class Metered:
                    def __init__(self, stream):
                        self.stream = stream
                    def __enter__(self):
                        return self
                    def __exit__(self, *args):
                        self.stream.close()
                    def __getattr__(self, name):
                        return getattr(self.stream, name)
                    def read(self, size=-1):
                        value = self.stream.read(size)
                        reads.append(len(value))
                        return value

                def opened(candidate, *args, **kwargs):
                    stream = original_open(candidate, *args, **kwargs)
                    return Metered(stream) if candidate == path else stream

                with patch.object(Path, "open", opened):
                    self.assertEqual(recent_recovery_start(path, 90, 101, len(content)), len(content))
                self.assertLessEqual(sum(reads), RECOVERY_WINDOW)
                observed_before = time.time()
                baseline = Bridge._baseline_window(path, len(content))
                self.assertGreaterEqual(baseline.baseline_floor, observed_before)
                self.assertLessEqual(baseline.baseline_floor, time.time())

    async def test_prompt_metadata_and_occurrences_survive_checkpoint_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "x.jsonl"
            prompt = row("user", "question")
            answer = row("assistant", "identical")
            path.write_bytes(prompt + answer)
            parsed = read_assistant_records(path, 0, {}, pending_tools={})
            self.assertEqual(parsed.prompt_end, len(prompt))
            self.assertEqual(parsed.records[0].prompt_end, len(prompt))
            state = StateStore(root / "state.sqlite")
            state.save_transcript_generation("s", str(path), "c", parsed.new_offset,
                transcript_fingerprint(path, parsed.scan_offset), occurrences=parsed.occurrences,
                scan_offset=parsed.scan_offset, prompt_end=parsed.prompt_end)
            state.close()
            state = StateStore(root / "state.sqlite")
            self.addCleanup(state.close)
            saved = state.transcript_generation("s", str(path), "c")
            with path.open("ab") as stream:
                stream.write(answer)
            appended = read_assistant_records(path, saved["scan_offset"], state.transcript_occurrences("s", str(path), "c"),
                pending_tools={}, prompt_end=saved["prompt_end"])
            self.assertEqual(appended.records[0].prompt_end, len(prompt))
            self.assertNotEqual(parsed.records[0].record_id, appended.records[0].record_id)
            self.assertEqual(list(appended.occurrences.values()), [2])

    async def test_prompt_reverse_lookup_is_bounded_without_prompt(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "x.jsonl"
            path.write_bytes(row("user", "old") + row("assistant", "x" * (RECOVERY_WINDOW * 3)))
            self.assertIsNone(latest_user_prompt_end(path, max_bytes=RECOVERY_WINDOW))
