"""Exercise the installed hook protocol and the regular Telegram delivery phases."""
import asyncio
from datetime import datetime, timezone
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from bridge_paths import bridge_script
from starling.bot import Bridge
from starling.config import Config
from test_watcher import FakeBot, FakeStarling


class DisplayHookIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def test_restart_during_grace_discards_pending_recovery(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            generation = "123e4567-e89b-42d3-a456-426614174000"
            transcript = root / f"{generation}.jsonl"
            transcript.touch()
            config = Config(
                telegram_bot_token="test", allowed_user_id=1, starling_bin=Path("/bin/false"),
                data_dir=root / "bridge", groq_api_key="", groq_base_url="", groq_model="",
                max_voice_seconds=1200, max_voice_bytes=1, poll_seconds=37.5,
                claude_projects_dir=root, status_dir=root / "status", workspaces_dir=root,
            )
            bridge = Bridge(config)
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-test")
            bridge.state.set_setting("display_recovery", "on")
            bridge.activate_hooks()
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            session = {"id": "s-test", "title": "Test", "active": True, "claude": {
                "sessionId": generation, "transcript": str(transcript), "status": "busy",
            }}
            bridge.starling = FakeStarling([session])
            bridge._set_live_owners([session])
            await bridge._baseline_session(session)

            def hook(event, **fields):
                command = [sys.executable, "-B", str(bridge_script("libexec/starling-hook"))]
                if event == "MessageDisplay":
                    command = [sys.executable, "-S", "-I", str(bridge_script("libexec/starling-display-hook"))]
                result = subprocess.run(
                    command, input=json.dumps({"session_id": generation, "transcript_path": str(transcript),
                                               "hook_event_name": event, **fields}), text=True,
                    env={**os.environ, "HOME": directory, "STARLING_TELEGRAM_DATA_DIR": str(config.data_dir),
                         "STARLING_HOOK_TESTING": "1"}, capture_output=True, check=True, timeout=5,
                )
                if event == "MessageDisplay":
                    self.assertEqual((result.stdout, result.stderr), ("", ""))

            with transcript.open("a") as stream:
                stream.write(json.dumps({"type": "user", "timestamp": datetime.now(timezone.utc).isoformat(),
                                         "message": {"content": "Question"}}) + "\n")
            for message_id, deltas in (("msg-mid", ["Intermediate ", "answer", ""]),
                                       ("msg-final", ["Final answer", ""])):
                for index, delta in enumerate(deltas):
                    hook("MessageDisplay", turn_id="turn-1", message_id=message_id, delta=delta,
                         index=index, final=index == len(deltas) - 1)
            with transcript.open("a") as stream:
                stream.write(json.dumps({"type": "assistant", "uuid": "final-record", "message": {
                    "id": "msg-final", "content": [{"type": "text", "text": "Final answer"}],
                }}) + "\n")
            hook("Stop", last_assistant_message="Final answer")
            session["claude"]["status"] = "idle"

            async def poll():
                # Cancel at the watcher loop's own sleep, after all production phases.
                real_sleep = asyncio.sleep

                async def end_iteration(seconds):
                    if seconds == config.poll_seconds:
                        raise asyncio.CancelledError
                    await real_sleep(seconds)

                with patch("starling.bot.asyncio.sleep", end_iteration), \
                     patch.dict(os.environ, {"HOME": directory, "STARLING_HOOK_DRIFT": "0"}), \
                     patch.object(bridge, "_sync_session_keyboard", AsyncMock()), \
                     self.assertRaises(asyncio.CancelledError):
                    await bridge._watch_sessions(app)

            try:
                await poll()
                self.assertFalse(list(config.events_dir.glob("*.json")))
                self.assertEqual(bot.messages, [(100, "Final answer")])
            finally:
                bridge.state.close()

            # A restart discards the preceding process’s pending recovery.
            bridge = Bridge(config)
            bridge.starling = FakeStarling([session])
            self.addCleanup(bridge.state.close)
            with patch("starling.bot.time.time", return_value=time.time() + 10):
                for _ in range(3):
                    await poll()
            self.assertEqual(bot.messages, [(100, "Final answer")])
