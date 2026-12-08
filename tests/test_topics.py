import asyncio
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.error import BadRequest, Forbidden, NetworkError, TimedOut

from starling.state import StateStore
from starling.topics import TopicManager


def claiming(*errors):
    """A farewell that claims its card before sending, as the bridge does."""
    outcomes = list(errors)

    async def farewell(bot, chat_id, session_id, row, *, interrupted, claim=None):
        if claim is not None:
            claim()
        if outcomes:
            error = outcomes.pop(0)
            if error is not None:
                raise error
    return AsyncMock(side_effect=farewell)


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

    async def test_stop_leaves_a_card_then_deletes_the_topic(self):
        # 08.12: topics show only live conversations; a stop leaves a card in General.
        farewell = AsyncMock()
        self.topics._farewell = farewell
        await self.thread()
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        farewell.assert_awaited_once()
        self.assertFalse(farewell.await_args.kwargs["interrupted"])
        self.bot.delete_forum_topic.assert_awaited_once_with(chat_id=1, message_thread_id=123)
        self.bot.close_forum_topic.assert_not_awaited()
        self.assertEqual(self.state.topic(1, "s-a")["status"], "ended")
        self.assertIsNone(self.state.get_setting(f"topic_card:{self.state.topic(1, 's-a')['attempt_id']}"))
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        farewell.assert_awaited_once()
        # A resumed run of the same session gets a fresh topic.
        self.bot.create_forum_topic.return_value = SimpleNamespace(message_thread_id=456)
        self.assertEqual(await self.thread(), 456)

    async def test_lost_delete_retries_without_a_second_card(self):
        farewell = claiming()
        self.topics._farewell = farewell
        await self.thread()
        self.bot.delete_forum_topic.side_effect = [TimedOut(), None]
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.assertEqual(self.state.topic(1, "s-a")["status"], "closed")
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        farewell.assert_awaited_once()
        self.assertEqual(self.bot.delete_forum_topic.await_count, 2)
        self.assertEqual(self.state.topic(1, "s-a")["status"], "ended")

    async def test_card_refused_retries_but_unknown_outcome_is_not_resent(self):
        for index, (error, calls) in enumerate(((BadRequest("bad"), 2), (TimedOut(), 1))):
            session = f"s-{index}"
            farewell = claiming(error, None)
            self.topics._farewell = farewell
            self.bot.create_forum_topic.return_value = SimpleNamespace(message_thread_id=index + 1)
            await self.thread(session)
            await self.topics.sync(self.bot, 1, session, active=False)
            await self.topics.sync(self.bot, 1, session, active=False)
            self.assertEqual(farewell.await_count, calls)
            self.assertEqual(self.state.topic(1, session)["status"], "ended")

    async def test_stop_found_after_downtime_keeps_the_topic_a_day(self):
        from starling.topics import INTERRUPTED_GRACE
        farewell = AsyncMock()
        self.topics._farewell = farewell
        await self.thread()
        with patch("starling.topics.time.time", return_value=5000):
            await self.topics.sync(self.bot, 1, "s-a", active=False, silent=True)
        self.assertTrue(farewell.await_args.kwargs["interrupted"])
        self.assertEqual(self.state.topic(1, "s-a")["status"], "closed")
        with patch("starling.topics.time.time", return_value=5000 + INTERRUPTED_GRACE - 1):
            await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.delete_forum_topic.assert_not_awaited()
        # Back within the day: the same topic carries on.
        await self.topics.sync(self.bot, 1, "s-a", active=True)
        self.assertEqual(self.state.topic(1, "s-a")["status"], "open")
        self.assertEqual(await self.thread(), 123)
        with patch("starling.topics.time.time", return_value=9000):
            await self.topics.sync(self.bot, 1, "s-a", active=False, silent=True)
        with patch("starling.topics.time.time", return_value=9000 + INTERRUPTED_GRACE + 1):
            await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.delete_forum_topic.assert_awaited_once()
        self.assertFalse(farewell.await_args.kwargs["interrupted"])
        self.assertEqual(self.state.topic(1, "s-a")["status"], "ended")

    async def test_dismiss_removes_an_interrupted_topic_now(self):
        await self.thread()
        with patch("starling.topics.time.time", return_value=5000):
            await self.topics.sync(self.bot, 1, "s-a", active=False, silent=True)
        self.assertTrue(self.state.remove_topic_now(1, "s-a"))
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.delete_forum_topic.assert_awaited_once()

    async def test_resumed_session_takes_over_an_interrupted_topic(self):
        await self.thread()
        await self.topics.sync(self.bot, 1, "s-a", active=False, silent=True)
        attempt = self.state.topic(1, "s-a")["attempt_id"]
        self.assertTrue(self.state.rebind_topic(attempt, "s-b"))
        self.assertIsNone(self.state.topic(1, "s-a"))
        self.assertEqual(await self.thread("s-b"), 123)
        self.bot.create_forum_topic.assert_awaited_once()

    async def test_owner_deleted_topic_stays_gone_until_the_session_ends(self):
        await self.thread()
        self.topics.send_failed(1, 123, BadRequest("message thread not found"))
        self.assertEqual(self.state.topic(1, "s-a")["status"], "deleted")
        self.state.end_dismissed_topics(1, {"s-a"})
        self.assertEqual(self.state.topic(1, "s-a")["status"], "ended")

    async def test_topic_closed_before_the_upgrade_goes_without_a_card(self):
        farewell = AsyncMock()
        self.topics._farewell = farewell
        await self.thread()
        attempt = self.state.topic(1, "s-a")["attempt_id"]
        self.state.set_topic_status(attempt, "open", "closed")
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        farewell.assert_not_awaited()
        self.bot.delete_forum_topic.assert_awaited_once()

    async def test_card_that_failed_before_sending_is_retried(self):
        farewell = AsyncMock(side_effect=[ValueError("bad transcript"), None])
        self.topics._farewell = farewell
        await self.thread()
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.delete_forum_topic.assert_not_awaited()
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.assertEqual(farewell.await_count, 2)
        self.bot.delete_forum_topic.assert_awaited_once()

    async def test_topic_with_a_sent_card_is_not_handed_over(self):
        await self.thread()
        await self.topics.sync(self.bot, 1, "s-a", active=False, silent=True)
        attempt = self.state.topic(1, "s-a")["attempt_id"]
        self.state.set_setting(f"topic_card:{attempt}", "1")
        self.assertFalse(self.state.rebind_topic(attempt, "s-b"))

    async def test_lifecycle_calls_reserve(self):
        self.topics._reserve = reserve = AsyncMock(return_value=False)
        self.assertIsNone(await self.thread())
        self.bot.create_forum_topic.assert_not_awaited()
        reserve.return_value = True
        await self.thread()
        reserve.return_value = False
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.delete_forum_topic.assert_not_awaited()
        reserve.return_value = True
        await self.topics.sync(self.bot, 1, "s-a", active=False)
        self.bot.delete_forum_topic.assert_awaited_once()
        reserve.assert_awaited_with(self.bot, session_id="s-a")

    async def test_rename_timeout_preserves_current_route_and_retries(self):
        self.bot.edit_forum_topic.side_effect = [TimedOut(), None]
        with patch("starling.topics.time.time", return_value=2000):
            await self.thread(name="a")
            self.assertEqual(await self.thread(name="b"), 123)
            self.assertEqual(self.state.topic(1, "s-a")["name"], "a")
        with patch("starling.topics.time.time", return_value=2060):
            self.assertEqual(await self.thread(name="b"), 123)
            self.assertEqual(self.state.topic(1, "s-a")["name"], "b")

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
