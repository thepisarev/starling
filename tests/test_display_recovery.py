import hashlib
import json
import time
import unittest
import uuid
from unittest.mock import AsyncMock, patch
from types import SimpleNamespace

import test_watermark_revision as fixtures
from starling.i18n import tr


class DisplayRecoveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        now = time.time()
        with patch("time.time", return_value=now - 30):
            fixtures.WatermarkRevisionTests.setUp(self)
        self.now = now

    def prompt(self, stamp):
        self.append_rows({"type": "user", "sessionId": self.path.stem, "timestamp": stamp,
                          "message": {"content": "go"}})
        return self.path.stat().st_size

    def enable(self):
        self.bridge.state.set_setting("display_recovery", "on")

    make_bridge = fixtures.WatermarkRevisionTests.make_bridge
    row = fixtures.WatermarkRevisionTests.row
    append_rows = fixtures.WatermarkRevisionTests.append_rows
    tick = fixtures.WatermarkRevisionTests.tick

    def activity(self, name, stamp, **fields):
        directory = self.config.data_dir / "activity"
        directory.mkdir(exist_ok=True)
        key = hashlib.sha256(b"s-live").hexdigest()[:16]
        suffix = "stop.json" if name == "Stop" else "json"
        path = directory / f"{int(stamp * 1e9):020d}-{key}-{uuid.uuid4().hex}.{suffix}"
        path.write_text(json.dumps({"_starling_id": "s-live", "_created_at": stamp,
            "session_id": self.path.stem, "hook_event_name": name, **fields}))
        return path

    def display(self, body, *, message="one", turn="t", index=0, final=True, stamp=None):
        return self.activity("MessageDisplay", stamp or self.now - 7, turn_id=turn,
                             message_id=message, index=index, final=final, delta=body)

    def stop(self, stamp=None, **fields):
        return self.activity("Stop", stamp or self.now - 4, _bridge_event_id=str(uuid.uuid4()),
                             transcript_path=str(self.path), **fields)

    async def reconcile(self):
        await self.bridge._process_display_stops(self.app, [self.info])

    async def test_late_transcript_after_recovery_and_restart(self):
        self.enable()
        prompt = self.prompt(self.now - 12)
        await self.tick()
        self.display("partial\n", final=False)
        self.display("reply", index=1, stamp=self.now - 6)
        self.stop(_transcript_prompt_end=prompt)
        await self.reconcile()
        self.bridge = self.make_bridge()
        self.append_rows(self.row("partial   reply", self.now - 2))
        await self.tick()
        await self.reconcile()
        self.assertEqual(self.bot.messages, [(100, tr("bridge.display.recovered") + "\n\npartial\nreply")])

    async def test_grace_allows_delayed_transcript_to_win(self):
        await self.tick()
        self.display("Hello  world")
        self.stop(stamp=time.time())
        await self.reconcile()
        self.assertEqual(self.bot.messages, [])
        self.append_rows(self.row("Hello world", self.now - 1))
        await self.tick()
        with patch("starling.bot.time.time", return_value=self.now + 5):
            await self.reconcile()
        self.assertEqual(self.bot.messages, [(100, "Hello world")])

    async def test_interleaved_user_prompt_same_turn(self):
        await self.tick()
        self.append_rows({"type": "user", "message": {"content": "start"}},
                         self.row("observed", self.now - 6),
                         {"type": "user", "message": {"content": "steer"}})
        self.display("observed")
        self.stop(_transcript_prompt_end=self.path.stat().st_size)
        await self.tick()
        await self.reconcile()
        self.assertEqual(self.bot.messages, [(100, "observed")])

    async def test_partial_or_muted_frames_never_create_reply(self):
        await self.tick()
        self.display("old", message="old", stamp=self.now - 9)
        self.bridge.state.set_setting("display_discard_before", str(self.now - 8))
        self.display("tail", index=1)
        self.stop()
        await self.reconcile()
        self.assertEqual(self.bot.messages, [])

    async def test_observe_counts_missing_occurrences_without_logging_body(self):
        await self.tick()
        prompt = self.prompt(self.now - 12)
        self.append_rows(self.row("same text", self.now - 9))
        await self.tick()
        self.display("sametext")
        self.display("sametext", message="two", stamp=self.now - 6)
        self.stop(_transcript_prompt_end=prompt)
        with self.assertLogs("starling.bot", "INFO") as logs:
            await self.reconcile()
        self.assertIn("two", str(logs.output))
        self.assertNotIn("sametext", str(logs.output))
        self.assertEqual(self.bridge.state.get_setting("display_mismatches"), "1")
        self.assertIn("1", self.bridge._display_status())
        self.assertEqual(self.bot.messages, [(100, "same text")])

    async def test_recovery_sends_at_most_one_labelled_reply(self):
        self.enable()
        await self.tick()
        prompt = self.prompt(self.now - 12)
        for i in range(15):
            self.display(str(i), message=str(i), stamp=self.now - 8 + i * .01)
        self.stop(_transcript_prompt_end=prompt)
        await self.reconcile()
        self.display("late", message="later", stamp=self.now - 3.8)
        self.stop(stamp=self.now - 3.5, _transcript_prompt_end=prompt)
        await self.reconcile()
        self.assertEqual(self.bot.messages, [(100, tr("bridge.display.recovered") + "\n\n0")])
        self.assertEqual(self.bridge.state.get_setting("display_mismatches"), "16")

    async def test_restart_drops_backlog_and_inflight_turn(self):
        self.enable()
        await self.tick()
        prompt = self.prompt(self.now - 15)
        self.display("before restart", stamp=self.now - 12)
        self.stop(stamp=self.now - 10, _transcript_prompt_end=prompt)
        with patch("time.time", return_value=self.now - 9):
            self.bridge = self.make_bridge()
        self.assertEqual(list((self.config.data_dir / "activity").glob("*.json")), [])
        self.display("after restart, old prompt")
        self.stop(_transcript_prompt_end=prompt)
        await self.reconcile()
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bridge.state.get_setting("display_mismatches"), "1")

    async def test_long_recovery_is_one_complete_labelled_document(self):
        self.enable()
        await self.tick()
        prompt = self.prompt(self.now - 12)
        answer = "Ответ " * 1500
        self.display(answer)
        self.stop(_transcript_prompt_end=prompt)
        self.bot.send_document = AsyncMock(return_value=SimpleNamespace(message_id=1))
        await self.reconcile()
        self.bot.send_document.assert_awaited_once()
        self.assertEqual(self.bot.send_document.await_args.kwargs["document"], answer.encode())
        self.assertEqual(self.bot.send_document.await_args.kwargs["caption"], tr("bridge.display.recovered"))
        self.assertEqual(self.bot.messages, [])

    async def test_command_and_health_report_persistent_mode_and_count(self):
        update = fixtures.WatermarkRevisionTests.update(self)
        self.config.workspaces_dir.mkdir(exist_ok=True)
        self.bridge.state.set_setting("display_mismatches", "17")
        await self.bridge.display_recovery(update, SimpleNamespace(args=["on"]))
        self.bridge = self.make_bridge()
        await self.bridge.health(update, None)
        response = update.effective_message.reply_text.await_args.args[0]
        self.assertIn(tr("bridge.display.status", mode="on", count="17"), response)
        await self.bridge.display_recovery(update, SimpleNamespace(args=["off"]))
        self.assertEqual(self.bridge.state.get_setting("display_recovery"), "off")

    async def test_previous_turns_equal_text_does_not_hide_missing_reply(self):
        self.enable()
        await self.tick()
        first_prompt = self.prompt(self.now - 20)
        first = self.row("OK", self.now - 18)
        first["message"]["stop_reason"] = "end_turn"
        self.append_rows(first)
        await self.tick()
        self.stop(stamp=self.now - 15, _transcript_prompt_end=first_prompt)
        await self.reconcile()
        second_prompt = self.prompt(self.now - 12)
        self.display("OK", turn="later")
        self.stop(_transcript_prompt_end=second_prompt)
        await self.reconcile()
        self.assertEqual(self.bot.messages, [(100, "OK"), (100, tr("bridge.display.recovered") + "\n\nOK")])

    async def test_partial_display_waits_for_pending_stop_fallback(self):
        self.enable()
        await self.tick()
        prompt = self.prompt(self.now - 12)
        self.display("partial")
        marker = self.stop(_transcript_prompt_end=prompt, last_assistant_digest="whole-answer-hash")
        event_id = json.loads(marker.read_bytes())["_bridge_event_id"]
        pending = self.config.events_dir / (event_id + ".json")
        pending.touch()
        await self.reconcile()
        self.assertTrue(marker.exists())
        self.assertEqual(self.bot.messages, [])
        source = dict(self.bridge._source("s-live"), origin="stop",
                      reply_normalized="partialanswer", prompt_end=prompt)
        self.bridge.state.enqueue_delivery("s-live", "hook:" + event_id,
                                           {"source": source, "parts": []})
        pending.unlink()
        await self.reconcile()
        self.assertFalse(marker.exists())
        self.assertIsNone(self.bridge.state.get_setting("display_mismatches"))
