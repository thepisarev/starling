import time
import unittest
from unittest.mock import AsyncMock, patch

from starling.display_monitor import DisplayMonitor, MISSING_TURNS, parser_self_check
import test_watermark_safety as fixtures


class MonitorTests(unittest.TestCase):
    def test_duplicate_rows_busy_turn_and_late_valid_stop(self):
        monitor = DisplayMonitor()
        for offset in (50, 50, 60, 70):
            monitor.transcript_turn("s", "uuid", "2.1.400", offset, 1)
        current = monitor.sessions["s"]
        self.assertEqual(current.missing(2, False), 0)
        self.assertEqual(current.missing(20, True), 2)
        self.assertEqual(current.missing(20, False), MISSING_TURNS)
        monitor.parsed_turn("s", "uuid", 60)
        self.assertEqual(current.missing(20, False), 1)

    def test_session_version_generation_change_and_unexpected_fields(self):
        monitor = DisplayMonitor()
        for invalid in (None, 12, "1234" * 25, "2.1.400\ntext"):
            monitor.transcript_turn("s", "uuid", invalid, 50, 1)
        self.assertFalse(monitor.sessions)
        monitor.transcript_turn("s", "uuid", "2.1.337", 50, 1)
        monitor.transcript_turn("s", "uuid", "2.1.400", 60, 2)
        self.assertEqual(monitor.sessions["s"].missing(20, False), 1)
        monitor.transcript_turn("s", "new", "2.1.400", None, 3)
        self.assertEqual(monitor.sessions["s"].missing(20, False), 0)
        self.assertEqual(list(monitor.live_sessions({})), [])

    def test_older_or_verified_versions_are_not_an_update(self):
        monitor = DisplayMonitor()
        for version in ("2.1.334", "2.1.336", "2.1.337"):
            monitor.transcript_turn(version, "uuid", version, 10, 1)
            self.assertFalse(monitor.sessions[version].changed_version, version)
        monitor.transcript_turn("new", "uuid", "2.2.0", 10, 1)
        self.assertTrue(monitor.sessions["new"].changed_version)

    def test_no_frames_seen_means_no_warning_basis(self):
        monitor = DisplayMonitor()
        monitor.transcript_turn("s", "uuid", "2.2.0", 10, 1)
        self.assertFalse(monitor.seen_frames)
        monitor.parsed_turn("other", "uuid", 5)
        self.assertTrue(monitor.seen_frames)

    def test_parser_probe_uses_real_parser_and_reports_failure(self):
        self.assertTrue(parser_self_check())
        with patch("starling.display_monitor.stopped_display", return_value=([], [])):
            self.assertFalse(parser_self_check())


class VersionAlertTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.WatermarkSafetyTests.setUp
    make_bridge = fixtures.WatermarkSafetyTests.make_bridge
    row = fixtures.WatermarkSafetyTests.row
    append_rows = fixtures.WatermarkSafetyTests.append_rows
    tick = fixtures.WatermarkSafetyTests.tick

    async def test_version_change_without_stop_or_display_keeps_transcript_and_warns_once(self):
        await self.tick()
        self.info["claude"]["status"] = "idle"
        # The display hook was seen working before the update.
        self.bridge.display_monitor.seen_frames = True

        async def turns(versions):
            for idx, version in enumerate(versions):
                prompt = {"type": "user", "message": {"content": f"go {idx}"}}
                answer = self.row(f"answer {idx}", time.time(), identity=f"{self.path.stat().st_size}")
                self.append_rows(prompt, dict(answer, version=version))
            await self.tick()
            current = self.bridge.display_monitor.sessions["s-live"]
            for key in current.turns:
                current.turns[key] -= 10  # allow the normal Stop grace
            with patch.object(self.bridge, "_reserve_outgoing", AsyncMock(return_value=True)):
                await self.bridge._watch_display_version(self.app)
                await self.bridge._watch_display_version(self.app)

        await turns(["2.1.337", "2.1.400", "2.1.400", "2.1.400"])
        self.assertEqual([msg for _, msg in self.bot.messages[:4]],
                         [f"answer {idx}" for idx in range(4)])
        self.assertEqual(sum("2.1.400" in msg for _, msg in self.bot.messages), 1)
        health = await self.bridge._display_health([self.info])
        self.assertIn("2.1.400", health)
        self.assertIn("3/3", health)
        self.bridge = self.make_bridge()
        await self.tick()
        await turns(["2.1.400"] * 3)
        self.assertEqual(sum("2.1.400" in msg for _, msg in self.bot.messages), 1)

    async def test_three_tool_turns_after_upgrade_warn_once_even_without_display(self):
        await self.tick()
        self.info["claude"]["status"] = "idle"
        for idx in range(3):
            prompt = {"type": "user", "message": {"content": f"do {idx}"}}
            tool = self.row("", time.time(), identity=str(idx))
            tool.update(version="2.2.0", message={"content": [
                {"type": "tool_use", "id": f"call-{idx}", "name": "Read"}]})
            self.append_rows(prompt, tool)
        await self.tick()
        current = self.bridge.display_monitor.sessions["s-live"]
        self.assertEqual(len(current.tool_turns), 3)
        for key, (tool_id, observed) in list(current.tool_turns.items()):
            current.tool_turns[key] = (tool_id, observed - 10)
        with patch.object(self.bridge, "_reserve_outgoing", AsyncMock(return_value=True)):
            await self.bridge._watch_display_version(self.app)
            await self.bridge._watch_display_version(self.app)
        self.assertEqual(sum("2.2.0" in msg for _, msg in self.bot.messages), 1)
        self.assertIn("3/3", await self.bridge._display_health([self.info]))
