import hashlib
import json
import tempfile
import unittest
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.bot import Bridge
import test_watcher


class ActivityFixture:
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.config = test_watcher.WatcherTests().config(self.root)
        self.now = 10_000.
        clock = patch("time.time", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        self.info = {"id": "one", "active": True, "claude": {
            "status": "busy", "sessionId": "generation", "transcript": str(self.root / "transcript")}}
        self.bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=123)),
                                   edit_message_text=AsyncMock(), delete_message=AsyncMock())
        self.bot.send_message_draft = AsyncMock(return_value=True)
        self.bridge = self.make_bridge()
        self.bridge.state.set_owner_chat(self.config.allowed_user_id)
        self.bridge.state.set_work_view(True)

    def make_bridge(self):
        bridge = Bridge(self.config)
        bridge.live_owners = {"one": self.info}
        bridge.registry_available = True
        bridge._reserve_outgoing = AsyncMock(return_value=True)
        self.addCleanup(bridge.state.close)
        return bridge

    def emit(self, event, **values):
        self.now += .01
        directory = self.config.data_dir / ("activity" if event == "Stop" else "activity-tools")
        directory.mkdir(exist_ok=True)
        sid = values.pop("sid", "one")
        key = hashlib.sha256(sid.encode()).hexdigest()[:16]
        suffix = ".stop.json" if event == "Stop" else ".json"
        path = directory / f"{int(self.now * 1e9):020d}-{key}-{uuid.uuid4().hex}{suffix}"
        row = {"_created_at": self.now, "_starling_id": sid, "session_id": "generation", "turn_id": "t",
               "hook_event_name": event, "_bridge_event_id": str(uuid.uuid4()),
               "transcript_path": self.info["claude"]["transcript"], **values}
        path.write_text(json.dumps(row))
        return row

    async def tick(self, advance=0):
        self.now += advance
        await self.bridge.work_cards.tick(self.bot)


class WorkCardsTests(ActivityFixture, unittest.IsolatedAsyncioTestCase):
    async def test_legacy_card_cleanup_once(self):
        self.bridge.state.set_setting("work_card_messages", json.dumps({"token": [10, 123, "one", "g", "t"]}))
        self.bridge = self.make_bridge()
        await self.tick()
        self.bridge = self.make_bridge()
        await self.tick(60)
        self.bot.delete_message.assert_awaited_once_with(chat_id=10, message_id=123)
        self.assertEqual(self.bridge.state.get_setting("work_card_messages"), "{}")
        self.bot.send_message.assert_not_awaited()

    async def test_legacy_delete_rejection_retires_old_buttons(self):
        from telegram.error import BadRequest
        self.bridge.state.set_setting("work_card_messages", json.dumps({"token": [10, 123]}))
        self.bot.delete_message.side_effect = BadRequest("message can't be deleted")
        self.bridge = self.make_bridge()
        await self.tick()
        self.bot.edit_message_text.assert_awaited_once_with(chat_id=10, message_id=123,
                                                           text="Ход завершён", reply_markup=None)

    async def test_agents_survive_prompt_boundary_until_background_stop(self):
        self.bridge.state.set_work_view(False)
        self.emit("SubagentStart", agent_type="Explore", agent_id="bg")
        await self.tick(8)
        self.assertIn("Explore", self.bridge._activity_label(self.info)[1])
        self.emit("UserPromptSubmit", turn_id=None)
        self.info["claude"]["status"] = "idle"
        await self.tick()
        self.assertIn("Explore", self.bridge._activity_label(self.info)[1])
        self.emit("SubagentStop", agent_id="bg", turn_id=None)
        await self.tick()
        self.assertNotIn("Explore", self.bridge._activity_label(self.info)[1])
        self.bot.send_message_draft.assert_not_awaited()

    async def test_draft_counts_background_agents_and_tasks_until_each_finishes(self):
        monotonic = patch("starling.work_cards.monotonic", side_effect=lambda: self.now)
        monotonic.start()
        self.addCleanup(monotonic.stop)
        self.bridge.work_cards.record_bot_message("one")
        with patch.dict("os.environ", {"BOT_LANG": "ru"}):
            self.emit("SubagentStart", agent_type="Explore", agent_id="bg")
            await self.tick()
            self.emit("UserPromptSubmit", turn_id="next")
            self.emit("TaskCreated", task_id="1", target="verify tests", turn_id="next")
            await self.tick(5)
            send = self.bot.send_message_draft
            self.assertEqual(send.await_args.kwargs["text"], "✷ думает  🤖 2")
            self.assertIn("Explore", self.bridge._activity_label(self.info)[1])

            self.emit("SubagentStop", agent_id="bg")
            await self.tick(2)
            self.assertEqual(send.await_args.kwargs["text"], "✶ думает  🤖 1")
            self.assertNotIn("Explore", self.bridge._activity_label(self.info)[1])

            self.emit("TaskCompleted", task_id="1", target="verify tests", turn_id="next")
            await self.tick(2)
            self.assertEqual(send.await_args.kwargs["text"], "✻ думает")

    async def test_interrupt_requires_two_fresh_idle_polls(self):
        self.emit("PreToolUse", tool_name="Read")
        await self.tick()
        self.info["claude"]["status"] = "idle"
        await self.tick()
        await self.tick()
        self.assertIn("one", self.bridge.work_cards.turns)
        self.bridge.registry_polled_at += 1
        await self.tick()
        self.assertNotIn("one", self.bridge.work_cards.turns)
