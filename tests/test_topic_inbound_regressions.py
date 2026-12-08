"""Routing remains scoped to the incoming thread across capability failures."""
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, patch

from telegram.error import TimedOut
from telegram.ext import ApplicationHandlerStop

from test_topic_intake import TopicIntakeFixture


class TopicInboundRegressions(TopicIntakeFixture):
    async def test_known_topic_routes_text_when_capability_is_off(self):
        self.bridge.topics.enabled = False
        await self.bridge.text(self.update(is_topic_message=True), self.ctx)
        self.assertEqual(self.bridge.state.attachment_for_message(10)["session_id"], "s-b")
        self.assertEqual(self.bridge.state.active_session(), "s-a")

    async def test_closed_and_unknown_topics_refuse_before_dispatch(self):
        self.bridge.topics.enabled = False
        self.bridge.state.set_topic_status(self.attempt, "open", "closed")
        for thread, expected in [(70, "не запущена"), (99, "Не знаю")]:
            with self.subTest(thread=thread):
                update = self.update(thread, is_topic_message=True, message_thread_id=thread)
                for _ in range(2):
                    with self.assertRaises(ApplicationHandlerStop):
                        await self.bridge.guard(update, self.ctx)
                update.message.reply_text.assert_awaited_once()
                args, kwargs = update.message.reply_text.await_args
                self.assertIn(expected, args[0])
                self.assertIn("/sessions", args[0])
                self.assertEqual(kwargs["message_thread_id"], thread)
                self.assertTrue(self.bridge.state.update_processed(thread))
                self.assertIsNone(self.bridge.state.attachment_for_message(thread))
        self.bot.send_message.assert_not_awaited()

    async def test_closed_topic_timeout_does_not_repeat_reply_in_general(self):
        self.bridge.state.set_topic_status(self.attempt, "open", "closed")
        update = self.update(reply_text=AsyncMock(side_effect=TimedOut()))
        with self.assertRaises(TimedOut):
            await self.bridge.guard(update, self.ctx)
        self.bot.send_message.assert_not_awaited()

    async def test_topic_keyboard_hint_is_throttled(self):
        self.bridge._sync_session_keyboard = AsyncMock()
        update = self.update()
        for now, expected_count in [(1000, 1), (1599, 1), (1600, 2)]:
            with patch("starling.bot.time.time", return_value=now):
                self.assertTrue(await self.bridge._session_key_pressed(update, "○ One · [starling:s-a]"))
            self.assertEqual(update.message.reply_text.await_count, expected_count)
        args, kwargs = update.message.reply_text.await_args
        self.assertIn("общей ветке", args[0])
        self.assertEqual(kwargs["message_thread_id"], 70)
        self.assertEqual(self.bridge.state.active_session(), "s-a")
        self.bridge._sync_session_keyboard.assert_not_awaited()

    async def test_topic_creation_reply_is_ignored_for_prompts_and_files(self):
        for reply in [NS(message_id=70), NS(message_id=71, forum_topic_created=NS())]:
            with self.subTest(reply=reply):
                self.bridge.state.remember_route(reply.message_id, "s-a")
                update = self.update(reply.message_id + 100, reply_to_message=reply, caption="caption",
                                     document=NS(file_id="file", file_name="a.txt"))
                route = await self.bridge._capture_text_route(update)
                self.assertEqual(route, {"kind": "session", "session_id": "s-b", "switch_active": False})
                self.assertEqual(self.bridge._unlinked_reply_note(update.message), "")
                await self.bridge.attachment(update, self.ctx)
                item = self.bridge.state.attachment_for_message(update.message.message_id)
                self.assertEqual(item["session_id"], "s-b")
                self.assertEqual(item["caption"], "caption")
