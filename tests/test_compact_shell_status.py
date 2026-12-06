"""A finished turn with background tasks ("shell") accepts /compact."""
from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.bot import Bridge, claude_is_free
from starling.config import Config
from starling.i18n import tr
from starling.starling import StarlingError
from starling.state import CLAUDE_WORKING_QUIET_SECONDS


class ShellStatusTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        config = Config(
            telegram_bot_token="test", allowed_user_id=1,
            starling_bin=Path("/bin/false"), data_dir=Path(self.directory.name) / "data",
            groq_api_key="test", groq_base_url="https://example.invalid",
            groq_model="test", max_voice_seconds=1200,
            max_voice_bytes=1024, poll_seconds=1,
        )
        self.bridge = Bridge(config)
        self.addCleanup(lambda: self.bridge.state.close())

    def test_free_statuses(self):
        self.assertTrue(claude_is_free({"status": "idle"}))
        self.assertTrue(claude_is_free({"status": "shell"}))
        self.assertFalse(claude_is_free({"status": "busy"}))
        self.assertFalse(claude_is_free({"status": "waiting"}))
        self.assertFalse(claude_is_free({}))
        self.assertFalse(claude_is_free(None))
        self.assertTrue(claude_is_free(None, default="idle"))

    async def inspect_twice(self, first, second):
        self.bridge._inspect_ready = AsyncMock(side_effect=[
            {"claude": {"status": first, "pid": 7, "sessionId": "a"}},
            {"claude": {"status": second, "pid": 7, "sessionId": "a"}},
        ])
        self.bridge.starling = SimpleNamespace(capture=AsyncMock(return_value="❯ "))
        with patch("starling.bot.asyncio.sleep", AsyncMock()):
            return await self.bridge._inspect_idle_stable("s-one")

    async def test_shell_session_is_idle_for_compact(self):
        info = await self.inspect_twice("shell", "shell")
        self.assertEqual(info["claude"]["status"], "shell")
        await self.inspect_twice("idle", "shell")

    async def test_busy_session_still_refuses_compact(self):
        with self.assertRaises(StarlingError):
            await self.inspect_twice("busy", "busy")
        with self.assertRaises(StarlingError):
            await self.inspect_twice("shell", "busy")

    def queued_compact(self):
        self.bridge.state.claim_attachment(
            1, "s-one", "", "/compact",
            json.dumps({"kind": "compact", "value": "", "command": "/compact"}),
            1, file_id=None, kind="control",
        )
        return self.bridge.state.prepare_attachment_delivery("s-one", force=True)

    def head(self):
        return self.bridge.state.attachment_items(session_id="s-one")[0]

    def test_long_turn_never_blocks_queued_command(self):
        delivery = self.queued_compact()
        now = time.time()
        for attempt in range(20):
            self.bridge.state.defer_control_delivery(
                delivery["id"], tr("bridge.control.busy") + " Команда ждёт; повторю автоматически",
            )
        self.assertEqual(self.head()["status"], "pending")
        row = self.bridge.state._db.execute(
            "SELECT next_attempt_at FROM attachment_deliveries WHERE id=?", (delivery["id"],),
        ).fetchone()
        self.assertLessEqual(row[0], now + 11)

    def test_a_wait_longer_than_the_quiet_window_shows_its_card(self):
        # A stuck "busy" must not hide the command forever behind a bare 👀.
        delivery = self.queued_compact()
        self.bridge.state._db.execute(
            "UPDATE attachment_deliveries SET created_at=? WHERE id=?",
            (time.time() - CLAUDE_WORKING_QUIET_SECONDS - 1, delivery["id"]),
        )
        busy = tr("bridge.control.busy")
        for attempt in range(8):
            self.bridge.state.defer_control_delivery(delivery["id"], busy)
        head = self.head()
        self.assertEqual(head["status"], "blocked")
        self.assertIn(busy, head["last_error"])
        row = self.bridge.state._db.execute(
            "SELECT status,next_attempt_at FROM attachment_deliveries WHERE id=?", (delivery["id"],),
        ).fetchone()
        self.assertEqual(row[0], "pending")  # still retried, and soon
        self.assertLessEqual(row[1], time.time() + 11)

    def test_real_failure_still_blocks(self):
        delivery = self.queued_compact()
        for attempt in range(8):
            self.bridge.state.defer_control_delivery(delivery["id"], "starling helper exploded")
        self.assertEqual(self.head()["status"], "blocked")


if __name__ == "__main__":
    unittest.main()
