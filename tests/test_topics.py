import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.error import BadRequest, Forbidden, NetworkError, TimedOut

from starling.state import StateStore
from starling.topics import TopicManager


class TopicTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "state.db"
        self.open_state()
        self.addCleanup(lambda: self.state.close())
        self.bot = AsyncMock()
        self.bot.get_me.return_value = SimpleNamespace(has_topics_enabled=True, username="bridge")
        self.bot.create_forum_topic.return_value = SimpleNamespace(message_thread_id=123)
        self.topics.enabled = True

    def open_state(self):
        self.state = StateStore(self.path)
        self.topics = TopicManager(self.state)

    def thread(self, session="s-a", name=None):
        return self.topics.thread_for(self.bot, 1, session, name)

    async def test_detect_refresh_disable_and_reenable(self):
        with patch("starling.topics.time.monotonic", return_value=100):
            self.bot.get_me.return_value = SimpleNamespace(api_kwargs={"unrelated": True})
            await self.topics.refresh(self.bot)
            self.assertTrue(self.topics.enabled)
            await self.topics.refresh(self.bot)
            self.bot.get_me.assert_awaited_once()
        with patch("starling.topics.time.monotonic", return_value=700):
            self.bot.get_me.return_value = SimpleNamespace(api_kwargs={"has_topics_enabled": True})
            await self.topics.refresh(self.bot)
            self.assertTrue(self.topics.enabled)
        with patch("starling.topics.time.monotonic", return_value=1300):
            self.bot.get_me.side_effect = RuntimeError()
            await self.topics.refresh(self.bot)
            self.assertTrue(self.topics.enabled)
        with patch("starling.topics.time.monotonic", return_value=1900):
            self.bot.get_me.side_effect = None
            self.bot.get_me.return_value = SimpleNamespace(has_topics_enabled=False)
            await self.topics.refresh(self.bot)
            self.assertFalse(self.topics.enabled)
        self.bot.create_forum_topic.assert_not_called()

    async def test_concurrent_lazy_creation_and_restart(self):
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.create_forum_topic.assert_not_called()
        results = await asyncio.gather(self.thread(name="x" * 150), self.thread())
        self.assertEqual(results, [123, 123])
        self.bot.create_forum_topic.assert_awaited_once_with(chat_id=1, name="x" * 128)
        self.state.close()
        self.open_state()
        await self.topics.refresh(self.bot)
        self.assertEqual(await self.thread(), 123)
        self.assertEqual(self.topics.link(1, "s-a"), "https://t.me/bridge/123")
        self.bot.create_forum_topic.assert_awaited_once()
        self.bot.send_message.assert_not_called()

    async def test_unknown_outcome_waits_for_journal_recovery(self):
        self.bot.create_forum_topic.side_effect = TimeoutError
        self.assertIsNone(await self.thread(name="work"))
        self.state.close()
        self.open_state()
        self.topics.enabled = True
        self.assertIsNone(await self.thread())
        self.topics.observe_created(1, 88, "work", 1)
        self.assertIsNone(await self.thread())
        self.topics.observe_created(1, 88, "work")
        self.assertEqual(await self.thread(), 88)
        self.bot.create_forum_topic.assert_awaited_once()

    async def test_deleted_creates_only_one_replacement(self):
        await self.thread()
        self.topics.send_failed(1, 123, BadRequest("TOPIC_DELETED"))
        self.bot.create_forum_topic.return_value = SimpleNamespace(message_thread_id=456)
        self.assertEqual(await asyncio.gather(self.thread(), self.thread()), [456, 456])
        self.topics.send_failed(1, 123, BadRequest("message thread not found"))
        self.assertEqual(await self.thread(), 456)
        self.assertEqual(self.bot.create_forum_topic.await_count, 2)

    async def test_rate_limit_persists_across_restart(self):
        with patch("starling.topics.time.time", return_value=1500):
            for index in range(5):
                self.bot.create_forum_topic.return_value = SimpleNamespace(message_thread_id=index + 1)
                await self.thread(session=str(index))
            self.state.close()
            self.open_state()
            self.topics.enabled = True
            self.assertIsNone(await self.thread())
        with patch("starling.topics.time.time", return_value=1560):
            self.bot.create_forum_topic.return_value = SimpleNamespace(message_thread_id=6)
            self.assertEqual(await self.thread(), 6)

    async def test_rejected_attempts_expire(self):
        self.bot.create_forum_topic.side_effect = BadRequest("topics disabled")
        for second in (0, 20, 40, 60, 80, 100):
            with patch("starling.topics.time.time", return_value=1200 + second):
                self.assertIsNone(await self.thread())
        self.assertEqual(self.state._db.execute("SELECT count(*) FROM topic_attempts").fetchone()[0], 3)

    async def test_unsupported_private_close_is_enforced_locally(self):
        self.bot.close_forum_topic.side_effect = BadRequest("the chat is not a supergroup")
        self.bot.reopen_forum_topic.side_effect = BadRequest("CHAT_TYPE_INVALID")
        await self.thread()
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.assertEqual(self.topics.lookup(1, 123)["status"], "closed")
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.send_message.assert_awaited_once()
        await self.topics.sync(self.bot, 1, "s-a", active=True)
        self.assertEqual(await self.thread(), 123)
        self.bot.create_forum_topic.assert_awaited_once()

    async def test_rename_throttle_and_close_reopen(self):
        with patch("starling.topics.time.time", return_value=1200):
            await self.thread(name="first")
            await self.thread(name="second")
            await self.thread(name="third")
            self.bot.edit_forum_topic.assert_awaited_once_with(chat_id=1, message_thread_id=123, name="second")
        with patch("starling.topics.time.time", return_value=1260):
            await self.topics.sync(self.bot, 1, "s-a", active=True, title="third")
        self.assertEqual(self.bot.edit_forum_topic.await_count, 2)
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.send_message.assert_awaited_once_with(chat_id=1, message_thread_id=123, text="✓ сессия завершена")
        self.bot.close_forum_topic.assert_awaited_once_with(chat_id=1, message_thread_id=123)
        self.assertIsNone(await self.thread())
        self.assertEqual(self.topics.lookup(1, 123)["status"], "closed")
        await self.topics.sync(self.bot, 1, "s-a", active=True)
        self.bot.reopen_forum_topic.assert_awaited_once_with(chat_id=1, message_thread_id=123)
        self.assertEqual(await self.thread(), 123)

    async def test_notice_unknown_outcome_is_not_resent(self):
        for index, error in enumerate((TimedOut(), NetworkError("topic closed"), BadRequest("invalid text"))):
            session = f"s-{index}"
            self.bot.create_forum_topic.return_value = SimpleNamespace(message_thread_id=index + 1)
            await self.thread(session)
            self.bot.send_message.reset_mock()
            self.bot.send_message.side_effect = error
            with self.assertRaises(type(error)):
                await self.topics.sync(self.bot, 1, session, active=False)
            await self.topics.sync(self.bot, 1, session, active=False)
            self.assertEqual(self.bot.send_message.await_count, 1)
            self.assertEqual(self.bot.send_message.await_args.kwargs["message_thread_id"], index + 1)

    async def test_notice_fallback_on_explicit_thread_rejection(self):
        await self.thread()
        self.bot.send_message.side_effect = [Forbidden("TOPIC_CLOSED"), None]
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.assertEqual(self.bot.send_message.await_count, 2)
        fallback = self.bot.send_message.await_args.kwargs
        self.assertNotIn("message_thread_id", fallback)
        self.assertIn("s-a", fallback["text"])

    async def test_rename_timeout_preserves_current_route_and_retries(self):
        self.bot.edit_forum_topic.side_effect = [TimedOut(), None]
        with patch("starling.topics.time.time", return_value=2000):
            await self.thread(name="a")
            self.assertEqual(await self.thread(name="b"), 123)
            self.assertEqual(self.state.topic(1, "s-a")["name"], "a")
        with patch("starling.topics.time.time", return_value=2060):
            self.assertEqual(await self.thread(name="b"), 123)
            self.assertEqual(self.state.topic(1, "s-a")["name"], "b")

    async def test_lifecycle_calls_reserve_even_when_silent(self):
        self.topics._reserve = reserve = AsyncMock(return_value=False)
        self.assertIsNone(await self.thread())
        self.bot.create_forum_topic.assert_not_awaited()
        reserve.return_value = True
        await self.thread()
        reserve.return_value = False
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.send_message.assert_not_awaited()
        self.bot.close_forum_topic.assert_not_awaited()
        await self.topics.sync(self.bot, 1, "s-a", active=False, silent=True)
        self.bot.close_forum_topic.assert_not_awaited()
        reserve.return_value = True
        await self.topics.sync(self.bot, 1, "s-a", active=False, silent=True)
        self.bot.close_forum_topic.assert_awaited_once()
        self.bot.send_message.assert_not_awaited()
        reserve.return_value = False
        await self.topics.sync(self.bot, 1, "s-a", active=True)
        self.bot.reopen_forum_topic.assert_not_awaited()
        reserve.return_value = True
        await self.topics.sync(self.bot, 1, "s-a", active=True)
        self.bot.reopen_forum_topic.assert_awaited_once()
        reserve.assert_awaited_with(self.bot, session_id="s-a")

    async def test_lock_table_releases_closed_and_unknown_sessions(self):
        await self.thread()
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        for index in range(40):
            await self.topics.sync(self.bot, 1, str(index), active=False)
        self.assertEqual(len(self.topics._locks), 0)

    async def test_pending_create_retries_same_intent_once_across_restart(self):
        self.bot.create_forum_topic.side_effect = TimedOut()
        with patch("starling.topics.time.time", return_value=2000):
            self.assertIsNone(await self.thread(name="work"))
            attempt = self.state.topic(1, "s-a")["attempt_id"]
        self.state.close()
        self.open_state()
        self.topics.enabled = True
        with patch("starling.topics.time.time", return_value=2119):
            self.assertIsNone(await self.thread(name="new name"))
            self.bot.create_forum_topic.assert_awaited_once()
        with patch("starling.topics.time.time", return_value=2120):
            self.assertIsNone(await self.thread(name="new name"))
            self.assertEqual(self.state.topic(1, "s-a")["attempt_id"], attempt)
            self.bot.create_forum_topic.assert_awaited_with(chat_id=1, name="work")
        with patch("starling.topics.time.time", return_value=4000):
            self.assertIsNone(await self.thread())
            self.assertEqual(self.bot.create_forum_topic.await_count, 2)
