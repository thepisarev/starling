"""A stopped recipient hands over to the live session the owner used last."""
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.bot import Bridge
from starling.starling import StarlingError
import test_watcher


class AutoSwitchRecipientTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.bridge = Bridge(test_watcher.WatcherTests().config(self.root))
        self.addCleanup(self.bridge.state.close)
        transcript = self.root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
        transcript.write_text("")
        self.bridge.state.save_cursor("s-old", claude_session_id=transcript.stem,
            transcript_path=str(transcript), byte_offset=0, last_status="idle", pending=False)
        self.bridge.state.set_setting("title:s-old", "matrixbox")
        self.bridge.state.set_active_session("s-old")
        self.set_inspect(return_value={"id": "s-old", "active": False})

    def set_inspect(self, **kwargs):
        self.bridge.starling = SimpleNamespace(inspect=AsyncMock(**kwargs))

    def live(self, session_id):
        transcript = self.root / f"{session_id}.jsonl"
        transcript.write_text("")
        return {"id": session_id, "active": True, "title": session_id,
                "claude": {"transcript": str(transcript), "sessionId": session_id}}

    def owner_wrote(self, session_id, at):
        self.bridge.state.enqueue_attachment_text(session_id, "hi", now=at)

    async def test_only_confirmed_stop_leaves_a_card_and_removes_the_topic(self):
        bridge = self.bridge
        bridge.registry_available = bridge.topics.enabled = True
        bridge.state.set_owner_chat(101)
        attempt = bridge.state.begin_topic(101, "s-old", "matrixbox", time.time())
        bridge.state.finish_topic(attempt, 52)
        bot = SimpleNamespace(delete_forum_topic=AsyncMock(), reopen_forum_topic=AsyncMock(),
                              send_message=AsyncMock(), edit_forum_topic=AsyncMock())
        self.set_inspect(return_value={"active": None})
        await bridge._sync_session_topics(bot, [])
        bot.delete_forum_topic.assert_not_awaited()
        self.set_inspect(return_value={"active": False})
        bridge.registry_polled_at += 1
        await bridge._sync_session_topics(bot, [])
        bridge.registry_polled_at += 1
        await bridge._sync_session_topics(bot, [])
        # 08.12: the card goes to General, then the topic is deleted.
        bot.send_message.assert_awaited_once()
        card = bot.send_message.await_args.kwargs
        self.assertNotIn("message_thread_id", card)
        self.assertIn("matrixbox", card["text"])
        bot.delete_forum_topic.assert_awaited_once_with(chat_id=101, message_thread_id=52)
        self.assertEqual(bridge.state.topic(101, "s-old")["status"], "ended")
        bridge.registry_polled_at += 1
        await bridge._sync_session_topics(bot, [self.live("s-old")])
        bot.reopen_forum_topic.assert_not_awaited()

    async def test_stopped_during_downtime_keeps_the_topic_with_a_notice(self):
        bridge = self.bridge
        bridge.registry_available = bridge.topics.enabled = True
        bridge.state.set_owner_chat(101)
        attempt = bridge.state.begin_topic(101, "s-old", "matrixbox", bridge.started_at - 100)
        bridge.state.finish_topic(attempt, 52)
        bridge = Bridge(self.bridge.config)
        self.addCleanup(bridge.state.close)
        bridge.registry_available = bridge.topics.enabled = True
        bridge.starling = self.bridge.starling
        bot = SimpleNamespace(delete_forum_topic=AsyncMock(), send_message=AsyncMock())
        await bridge._sync_session_topics(bot, [])
        bot.delete_forum_topic.assert_not_awaited()
        self.assertEqual(bridge.state.topic(101, "s-old")["status"], "closed")
        bot.send_message.assert_awaited_once()
        self.assertEqual(bot.send_message.await_args.kwargs["message_thread_id"], 52)

    async def test_stop_waits_for_delivery_drain_or_deadline_across_cached_polls(self):
        for index, drain in enumerate((True, False)):
            bridge = self.bridge
            bridge.registry_available = bridge.topics.enabled = True
            bridge._reserve_outgoing = AsyncMock(return_value=True)
            bridge.state.set_owner_chat(101)
            sid = f"s-{index}"
            attempt = bridge.state.begin_topic(101, sid, sid, time.time())
            bridge.state.finish_topic(attempt, 52 + index)
            bridge.registry_polled_at += 1
            bot = SimpleNamespace(delete_forum_topic=AsyncMock(), send_message=AsyncMock())
            with patch.object(bridge.state, "topic_delivery_pending", side_effect=[True, True, not drain]), \
                    patch("starling.bot.time.monotonic", return_value=100) as clock:
                await bridge._sync_session_topics(bot, [])
                clock.return_value = 159
                await bridge._sync_session_topics(bot, [])
                bot.send_message.assert_not_awaited()
                bot.delete_forum_topic.assert_not_awaited()
                clock.return_value = 159 if drain else 160
                await bridge._sync_session_topics(bot, [])
                bot.send_message.assert_awaited_once()
                self.assertEqual(bridge.state.topic(101, sid)["status"], "ended")

    async def test_service_session_stays_in_general_until_the_owner_talks(self):
        bridge = self.bridge
        bridge.topics.enabled = True
        self.assertFalse(bridge._topic_wanted("s-timer", None))
        bridge.work_cards.record_owner_message("s-timer")
        self.assertTrue(bridge._topic_wanted("s-timer", None))
        self.assertFalse(bridge._topic_wanted("s-timer", {"status": "deleted"}))
        self.assertTrue(bridge._topic_wanted("s-old", None))  # the selected recipient
        # Opened in a terminal window: the owner works there.
        bridge.starling_state_root = self.root / "starling-state"
        (bridge.starling_state_root / "attach-owner").mkdir(parents=True)
        self.assertFalse(bridge._topic_wanted("s-terminal", None))
        (bridge.starling_state_root / "attach-owner" / "s-terminal").write_text("window-1\n")
        self.assertTrue(bridge._topic_wanted("s-terminal", None))

    async def test_moves_to_the_session_the_owner_wrote_to_last(self):
        now = time.time()
        self.owner_wrote("s-busy", now - 3600)
        self.owner_wrote("s-recent", now - 60)
        chosen = await self.bridge._switch_from_stopped_recipient(
            [self.live("s-busy"), self.live("s-recent"), self.live("s-never")])
        self.assertEqual(chosen["id"], "s-recent")
        self.assertEqual(self.bridge.state.active_session(), "s-recent")
        self.assertEqual(self.bridge._auto_switched_from("s-recent"), "matrixbox")

    async def test_without_owner_messages_prefers_recent_selection(self):
        self.bridge.state.set_active_session("s-second")
        self.bridge.state.set_active_session("s-old")
        chosen = await self.bridge._switch_from_stopped_recipient(
            [self.live("s-first"), self.live("s-second")])
        self.assertEqual(chosen["id"], "s-second")

    async def test_unconfirmed_stop_keeps_the_recipient(self):
        for answer in ({"id": "s-old", "active": True}, {"id": "s-old"}, StarlingError("down")):
            with self.subTest(answer=answer):
                if isinstance(answer, Exception):
                    self.set_inspect(side_effect=answer)
                else:
                    self.set_inspect(return_value=answer)
                self.assertIsNone(await self.bridge._switch_from_stopped_recipient([self.live("s-a")]))
                self.assertEqual(self.bridge.state.active_session(), "s-old")

    async def test_live_or_resumed_recipient_is_not_switched(self):
        self.assertIsNone(await self.bridge._switch_from_stopped_recipient(
            [{"id": "s-old", "active": True, "title": "s-old"}, self.live("s-a")]))
        cursor = self.bridge.state.cursor("s-old")
        resumed = {"id": "s-new", "active": True, "title": "s-new",
                   "claude": {"transcript": cursor["transcript_path"],
                              "sessionId": cursor["claude_session_id"]}}
        self.assertIsNone(await self.bridge._switch_from_stopped_recipient([resumed, self.live("s-a")]))
        self.bridge.starling.inspect.assert_not_awaited()
        self.assertEqual(self.bridge.state.active_session(), "s-old")

    async def test_excluded_and_no_candidates(self):
        self.assertIsNone(await self.bridge._switch_from_stopped_recipient(
            [self.live("s-a")], exclude={"s-a"}))
        self.assertIsNone(await self.bridge._switch_from_stopped_recipient([]))
        self.assertEqual(self.bridge.state.active_session(), "s-old")

    async def test_manual_choice_clears_the_notice(self):
        await self.bridge._switch_from_stopped_recipient([self.live("s-a"), self.live("s-b")])
        self.assertTrue(self.bridge.state.get_setting("auto_switch"))
        self.bridge.state.set_active_session("s-b")
        self.assertIsNone(self.bridge.state.get_setting("auto_switch"))
        self.assertEqual(self.bridge._auto_switched_from("s-b"), "")


if __name__ == "__main__":
    unittest.main()
