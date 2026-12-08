"""Lost incoming message detection: local SQLite and fake Telegram only."""
import asyncio
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram import Bot, Update
from telegram.ext import ApplicationHandlerStop
from telegram.error import RetryAfter, TimedOut
from telegram.request import HTTPXRequest

from starling.bot import Bridge
from starling.config import Config
from starling.state import StateStore


class LostMessageTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.now = 100.0
        self.config = Config('123:test', 1, Path('/bin/false'), self.root,
                             'test', 'https://example.invalid', 'test', 1200, 1024, 1)
        self.bridge = Bridge(self.config)
        self.addCleanup(self.bridge.state.close)
        self.addCleanup(self.bridge.message_ledger.close)

    def ledger(self):
        ledger = self.bridge.message_ledger
        ledger.clock = lambda: self.now
        return ledger

    @staticmethod
    def message(mid, *, chat=1, date=1):
        return {'message_id': mid, 'date': date, 'chat': {'id': chat, 'type': 'private'},
                'from': {'id': chat, 'is_bot': False, 'first_name': 'Owner'}}

    def observe(self, mid, **kwargs):
        self.ledger().observe_update({'message': self.message(mid, **kwargs)})

    def ids(self):
        return [row[0] for row in self.bridge.state._db.execute(
            'SELECT message_id FROM observed_messages ORDER BY message_id')]

    async def test_gap_between_incoming_messages_waits_five_seconds(self):
        self.observe(100)
        self.observe(102)
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=103)))
        self.now = 104.999
        await self.bridge.check_lost_messages(bot)
        bot.send_message.assert_not_called()
        self.now = 105
        await self.bridge.check_lost_messages(bot)
        bot.send_message.assert_awaited_once()
        kwargs = bot.send_message.call_args.kwargs
        self.assertEqual(kwargs['chat_id'], 1)
        self.assertIn('Одно сообщение (около 03:00 по Москве)', kwargs['text'])
        self.assertNotIn('reply_markup', kwargs)
        self.assertEqual(self.bridge.state._db.execute('SELECT count(*) FROM message_deletions').fetchone()[0], 0)

    async def test_late_outbound_receipt_fills_gap(self):
        self.observe(100)
        self.observe(102)
        self.now = 104
        self.ledger().observe_result('sendMessage', {'chat_id': 1}, self.message(101))
        self.now = 106
        self.assertEqual(self.ledger().pending(), [])

    async def test_topic_creation_receipt_accounts_for_service_message(self):
        self.observe(100)
        ledger = self.ledger()
        data = {"chat_id": 1, "name": "work"}
        attempt = ledger.begin_send("createForumTopic", data)
        ledger.finish_send(attempt, endpoint="createForumTopic", data=data, result={"message_thread_id": 101})
        self.observe(102)
        self.assertEqual(self.ids(), [100, 101, 102])
        self.assertEqual(ledger.pending(now=110), [])
        self.assertEqual(ledger.attempts, {})

    async def test_topic_lifecycle_boolean_leaves_one_possible_service_message(self):
        self.observe(100)
        ledger = self.ledger()
        data = {"chat_id": 1, "message_thread_id": 5}
        attempt = ledger.begin_send("closeForumTopic", data)
        ledger.finish_send(attempt, endpoint="closeForumTopic", data=data, result=True)
        self.observe(102)
        self.assertEqual(ledger.pending(now=110), [])

    async def test_observed_lifecycle_service_does_not_mask_another_missing_message(self):
        self.observe(100)
        ledger = self.ledger()
        data = {"chat_id": 1, "message_thread_id": 5}
        attempt = ledger.begin_send("editForumTopic", data)
        ledger.finish_send(attempt, endpoint="editForumTopic", data=data, result=True)
        message = self.message(101)
        message.update(forum_topic_edited={}, message_thread_id=5)
        message["from"].update(is_bot=True, id=555)
        ledger.observe_update({"message": message})
        self.assertEqual(ledger.attempts, {})
        self.observe(103)
        self.assertEqual(ledger.pending(now=110)[0].first_id, 102)

    async def test_owner_topic_service_is_observed_without_anchoring_a_missing_prompt(self):
        self.observe(100)
        message = self.message(102)
        message.update(forum_topic_closed={}, message_thread_id=11)
        self.ledger().observe_update({"message": message})
        self.assertIn(102, self.ids())
        self.assertEqual(self.ledger().pending(now=110), [])
        self.observe(103)
        self.assertEqual(self.ledger().pending(now=110)[0].first_id, 101)

    async def test_restart_floor_suppresses_old_holes(self):
        self.observe(100)
        self.observe(105)
        from starling.message_ledger import MessageLedger
        restarted = MessageLedger(self.bridge.state, 1, clock=lambda: 200)
        self.assertEqual(restarted.pending(), [])
        restarted.observe_update({'message': self.message(107)})
        self.assertEqual(restarted.pending(now=205)[0].first_id, 106)

    async def test_repeat_never_announces_twice_and_cooldown_is_durable(self):
        self.observe(100)
        self.observe(102)
        self.now = 105
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=103)))
        await self.bridge.check_lost_messages(bot)
        self.observe(102)
        self.now = 110
        self.observe(105)
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 1)
        self.now = 135
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 2)
        self.now = 200
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 2)
        from starling.message_ledger import MessageLedger
        restarted = MessageLedger(self.bridge.state, 1, clock=lambda: 140)
        restarted.observe_update({'message': self.message(107)})
        self.assertIsNone(restarted.next_notice(now=146))

    async def test_adjacent_group_is_one_notice_and_other_gap_waits(self):
        for mid in (100, 104, 106):
            self.observe(mid)
        self.now = 105
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=107)))
        await self.bridge.check_lost_messages(bot)
        self.assertIn('3 сообщений', bot.send_message.call_args.kwargs['text'])
        self.now = 134
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 1)
        self.now = 135
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 2)
        self.assertIn('Одно сообщение', bot.send_message.call_args.kwargs['text'])

    async def test_album_copy_and_forward_results_through_limiter(self):
        ledger = self.ledger()
        self.observe(100)
        for endpoint, result in (
            ('sendMediaGroup', [self.message(101), self.message(102)]),
            ('copyMessages', [{'message_id': 103}, {'message_id': 104}]),
            ('forwardMessages', [{'message_id': 105}, {'message_id': 106}]),
            ('copyMessage', {'message_id': 107}),
            ('sendDocument', self.message(108)),
        ):
            returned = await self.bridge.outbound.process_request(
                AsyncMock(return_value=result), (), {}, endpoint, {'chat_id': '1'}, None)
            self.assertEqual(returned, result)
        self.observe(109)
        self.now = 106
        self.assertEqual(ledger.pending(), [])
        self.assertEqual(self.ids(), list(range(100, 110)))

    async def test_cloud_rich_receipt_is_recorded(self):
        self.ledger()
        self.observe(100)
        from dataclasses import replace
        self.bridge.config = replace(self.config, telegram_api_base='http://localhost')
        class Client:
            async def post(self, *args, **kwargs):
                return SimpleNamespace(status_code=200, json=lambda: {'ok': True, 'result': {'message_id': 101}})
        self.bridge.rich_send_client = Client()
        self.assertEqual(await self.bridge._send_rich_markdown(SimpleNamespace(), 1, '**Body**'), [101])
        self.observe(102)
        self.now = 106
        self.assertEqual(self.ledger().pending(), [])

    async def test_transport_records_entire_update_batch_before_dispatch(self):
        self.ledger()
        app = self.bridge.build_application()
        self.addAsyncCleanup(app.update_queue.close)
        batch = [
            {'update_id': 1, 'message': self.message(100)},
            {'update_id': 2, 'edited_message': self.message(102)},
            {'update_id': 3, 'callback_query': {'id': 'callback', 'chat_instance': 'chat',
                'from': {'id': 1, 'is_bot': False, 'first_name': 'Owner'}, 'message': self.message(101)}},
            {'update_id': 4, 'message': self.message(103, chat=2)},
        ]
        with patch.object(HTTPXRequest, 'post', AsyncMock(return_value=batch)):
            result = await app.bot.get_updates()
        self.assertEqual([item.update_id for item in result], [1, 2, 3, 4])
        self.assertEqual(self.ids(), [100, 101, 102, 103])
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_ptb_send_uses_response_observer(self):
        self.observe(100)
        app = self.bridge.build_application()
        self.addAsyncCleanup(app.update_queue.close)
        with patch.object(Bot, '_do_post', AsyncMock(return_value=self.message(101))):
            await app.bot._post('sendMessage', {'chat_id': 1, 'text': 'outgoing'})
        self.assertEqual(self.ids(), [100, 101])

    async def test_historical_date_does_not_short_circuit_grace(self):
        self.observe(100, date=1)
        self.observe(102, date=1)
        self.assertEqual(self.ledger().pending(now=104), [])
        self.assertEqual(len(self.ledger().pending(now=105)), 1)

    async def test_shared_chat_and_non_message_responses(self):
        ledger = self.ledger()
        ledger.observe_result('sendMessage', {'chat_id': 2}, self.message(999, chat=2))
        ledger.observe_result('getChat', {'chat_id': 1}, {'message_id': 500})
        ledger.observe_result('sendChatAction', {'chat_id': 1}, True)
        ledger.observe_update({'message': self.message(888, chat=2)})
        self.assertEqual(self.ids(), [888, 999])

    async def test_notification_retry_after_does_not_consume_gap(self):
        self.observe(100)
        self.observe(102)
        self.now = 105
        bot = SimpleNamespace(send_message=AsyncMock(side_effect=RetryAfter(2)))
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(len(self.ledger().pending()), 1)
        self.now = 108
        bot.send_message.side_effect = None
        bot.send_message.return_value = SimpleNamespace(message_id=103)
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 2)
        self.assertEqual(self.ledger().pending(), [])

    async def test_unknown_notice_outcome_is_not_replayed(self):
        self.observe(100)
        self.observe(102)
        self.now = 105
        bot = SimpleNamespace(send_message=AsyncMock(side_effect=TimedOut()))
        await self.bridge.check_lost_messages(bot)
        self.now = 200
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 1)

    async def test_large_gap_does_not_materialize_ids(self):
        self.observe(1)
        self.observe(2_000_000_000)
        self.now = 105
        gap = self.ledger().pending()[0]
        self.assertEqual((gap.first_id, gap.last_id), (2, 1_999_999_999))

    async def test_retention_cannot_create_false_gaps(self):
        ledger = self.ledger()
        ledger.retain_count = 5
        for mid in range(100, 120):
            self.observe(mid)
        self.assertLessEqual(len(self.ids()), 5)
        self.now = 1000
        self.assertEqual(ledger.pending(), [])

    async def test_pure_detector_preserves_original_higher_observation(self):
        from starling.lost_messages import KnownMessage, detect_gaps
        known = [KnownMessage(100, 0, 0), KnownMessage(103, 10, 10), KnownMessage(102, 14, 14)]
        gaps = detect_gaps(known, floor=100, now=15)
        self.assertEqual([(g.first_id, g.last_id) for g in gaps], [(101, 101)])
        self.assertEqual(detect_gaps(known, floor=100, now=15, announced=[(101, 101)]), [])

    async def test_edited_message_is_accounted_without_becoming_another_prompt(self):
        self.ledger()
        raw = {'update_id': 9, 'edited_message': {**self.message(100), 'text': 'edited text',
            'from': {'id': 1, 'is_bot': False, 'first_name': 'Owner'}}}
        self.ledger().observe_update(raw)
        with self.assertRaises(ApplicationHandlerStop):
            await self.bridge.guard(Update.de_json(raw, None), None)
        self.assertTrue(self.bridge.state.update_processed(9))
        self.assertEqual(self.ids(), [100])
        self.assertIsNone(self.bridge.registry_refresh_task)

    async def test_failed_observation_keeps_successful_send_and_recovers_without_false_gap(self):
        ledger = self.ledger()
        self.observe(100)
        def deny_insert(action, table, *_args):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_INSERT and table == 'observed_messages' else sqlite3.SQLITE_OK
        self.ledger().db.set_authorizer(deny_insert)
        result = self.message(101)
        with self.assertLogs('starling.message_ledger', level='ERROR'):
            returned = await self.bridge.outbound.process_request(
                AsyncMock(return_value=result), (), {}, 'sendMessage', {'chat_id': 1}, None)
        self.assertEqual(returned, result)
        self.assertFalse(ledger.reliable)
        self.ledger().db.set_authorizer(None)
        self.observe(102)
        self.now = 106
        self.assertEqual(ledger.pending(), [])
        self.assertTrue(ledger.reliable)

    async def test_concurrent_checks_send_only_one_warning(self):
        self.observe(100)
        self.observe(102)
        self.now = 105
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=103)))
        await asyncio.gather(self.bridge.check_lost_messages(bot), self.bridge.check_lost_messages(bot))
        self.assertEqual(bot.send_message.await_count, 1)

    async def test_notice_marker_failure_cannot_repeat_after_storage_heals(self):
        ledger = self.ledger()
        self.observe(100)
        self.observe(102)
        self.now = 105
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=103)))
        def deny_notice(action, table, *_args):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_INSERT and table == 'lost_message_notices' else sqlite3.SQLITE_OK
        self.ledger().db.set_authorizer(deny_notice)
        with self.assertRaises(sqlite3.DatabaseError):
            await self.bridge.check_lost_messages(bot)
        self.now = 106
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 1)
        self.ledger().db.set_authorizer(None)
        self.observe(104)
        self.observe(106)
        self.now = 111
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 1)
        self.now = 135
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 2)
        self.assertEqual(ledger.pending(), [])


class AstraRegressionTests(unittest.IsolatedAsyncioTestCase):
    setUp = LostMessageTests.setUp
    ledger = LostMessageTests.ledger
    message = staticmethod(LostMessageTests.message)
    observe = LostMessageTests.observe
    ids = LostMessageTests.ids
    # Run just the new tests by explicit names for the pre-fix red evidence.
    async def test_astra_outbound_is_not_a_frontier(self):
        self.observe(100)
        self.ledger().observe_result('sendMessage', {'chat_id': 1}, self.message(103))
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])
        self.observe(104)
        self.assertEqual(self.ledger().pending(now=114), [])
        self.assertEqual([(g.first_id, g.last_id) for g in self.ledger().pending(now=115)], [(101, 102)])

    async def test_astra_callback_and_edit_are_not_frontiers(self):
        self.observe(100)
        bot_message = {**self.message(104), 'from': {'id': 9, 'is_bot': True}}
        self.ledger().observe_update({'callback_query': {'message': bot_message}})
        self.ledger().observe_update({'edited_message': self.message(103)})
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def uncertain(self, endpoint='sendMessage', data=None, result=None, error=None):
        callback = AsyncMock(side_effect=error, return_value=result)
        if error:
            with self.assertRaises(type(error)):
                await self.bridge.outbound.process_request(callback, (), {}, endpoint, data or {'chat_id': 1}, None)
        else:
            await self.bridge.outbound.process_request(callback, (), {}, endpoint, data or {'chat_id': 1}, None)

    async def test_astra_timeout_preserves_unknown_send_across_restart(self):
        self.observe(100)
        await self.uncertain(error=TimedOut())
        from starling.message_ledger import MessageLedger
        self.bridge.message_ledger = MessageLedger(self.bridge.state, 1, clock=lambda: self.now)
        self.observe(102, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])
        self.observe(104, date=110)
        self.now = 116
        gaps = self.ledger().pending()
        self.assertEqual([(g.first_id, g.last_id, g.uncertain_count, g.missing_count) for g in gaps], [(101, 103, 1, 2)])

    async def test_astra_malformed_receipt_suppresses_only_possible_bot_message(self):
        self.observe(100)
        await self.uncertain(result=True)
        self.observe(102, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_album_unknown_cardinality(self):
        self.observe(100)
        await self.uncertain('sendMediaGroup', {'chat_id': 1, 'media': [{}, {}]}, error=TimedOut())
        self.observe(103, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_unknown_does_not_hide_more_than_its_count(self):
        self.observe(100)
        await self.uncertain(error=TimedOut())
        self.observe(104, date=102)
        self.now = 110
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=105)))
        await self.bridge.check_lost_messages(bot)
        self.assertIn('Не менее 2 сообщений', bot.send_message.call_args.kwargs['text'])

    async def test_astra_unknown_does_not_cover_preexisting_gap(self):
        self.observe(100)
        self.observe(102)
        await self.uncertain(error=TimedOut())
        self.observe(104, date=102)
        self.now = 110
        self.assertEqual([(g.first_id, g.last_id) for g in self.ledger().pending()], [(101, 101)])

    async def test_astra_pending_send_cannot_be_announced(self):
        self.observe(100)
        started, release = asyncio.Event(), asyncio.Event()
        async def delayed():
            started.set()
            await release.wait()
            return self.message(101)
        task = asyncio.create_task(self.bridge.outbound.process_request(delayed, (), {}, 'sendMessage', {'chat_id': 1}, None))
        await started.wait()
        self.observe(102, date=102)
        self.now = 110
        try:
            self.assertEqual(self.ledger().pending(), [])
        finally:
            release.set()
            await task

    async def test_astra_unknown_notice_cannot_start_false_chain(self):
        self.observe(100)
        self.observe(102)
        self.now = 105
        bot = SimpleNamespace(send_message=AsyncMock(side_effect=TimedOut()))
        await self.bridge.check_lost_messages(bot)
        self.observe(104, date=107)
        self.now = 140
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 1)

    async def test_astra_cloud_missing_receipt_is_uncertain(self):
        from dataclasses import replace
        self.observe(100)
        self.bridge.config = replace(self.config, telegram_api_base='http://localhost')
        class Client:
            async def post(self, *args, **kwargs):
                return SimpleNamespace(status_code=200, json=lambda: {'ok': True, 'result': {}})
        self.bridge.rich_send_client = Client()
        await self.bridge._send_rich_markdown(SimpleNamespace(), 1, '**Body**')
        self.observe(102, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_rechecks_after_limiter_wait(self):
        self.observe(100)
        self.observe(102)
        self.now = 105
        app = self.bridge.build_application()
        self.addAsyncCleanup(app.update_queue.close)
        self.bridge.outbound._tokens = 0
        async def wait_then_fill(delay):
            self.ledger().observe_result('sendMessage', {'chat_id': 1}, self.message(101))
            self.bridge.outbound._tokens = 1
        self.bridge.outbound._sleep = wait_then_fill
        with patch.object(Bot, '_do_post', AsyncMock(return_value=self.message(103))) as transport:
            await self.bridge.check_lost_messages(app.bot)
        transport.assert_not_called()
        self.assertEqual(self.bridge.state._db.execute('SELECT count(*) FROM lost_message_notices').fetchone()[0], 0)

    async def test_astra_rechecks_after_server_cooldown_and_shrinks_notice(self):
        self.observe(100)
        self.observe(104)
        self.now = 105
        app = self.bridge.build_application()
        self.addAsyncCleanup(app.update_queue.close)
        self.bridge.outbound._blocked_until = self.bridge.outbound._clock() + 20
        async def wait_then_fill(delay):
            self.ledger().observe_result('sendMessage', {'chat_id': 1}, [self.message(101), self.message(102)])
            self.bridge.outbound._blocked_until = 0
        self.bridge.outbound._sleep = wait_then_fill
        with patch.object(Bot, '_do_post', AsyncMock(return_value=self.message(105))) as transport:
            await self.bridge.check_lost_messages(app.bot)
        self.assertIn('Одно сообщение', transport.call_args.args[1]['text'])

    async def test_astra_failed_high_receipt_survives_lower_recovery(self):
        self.observe(100)
        def deny(action, table, *_):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_INSERT and table == 'observed_messages' else sqlite3.SQLITE_OK
        self.ledger().db.set_authorizer(deny)
        self.ledger().observe_result('sendMessage', {'chat_id': 1}, self.message(105))
        self.ledger().db.set_authorizer(None)
        self.observe(102)
        self.observe(106)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_sqlite_lock_returns_update_without_stalling(self):
        self.observe(100)
        path = self.bridge.state._db.execute('PRAGMA database_list').fetchone()[2]
        other = sqlite3.connect(path)
        self.addCleanup(other.close)
        other.execute('BEGIN IMMEDIATE')
        update = [{'update_id': 2, 'message': self.message(102)}]
        from starling.message_ledger import ObservedUpdatesRequest
        request = ObservedUpdatesRequest(self.ledger())
        started = time.monotonic()
        try:
            with patch.object(HTTPXRequest, 'post', AsyncMock(return_value=update)):
                returned = await request.post('ignored')
            elapsed = time.monotonic() - started
        finally:
            other.rollback()
        self.assertEqual(returned, update)
        self.assertLess(elapsed, 0.2)
        self.assertFalse(self.ledger().reliable)

    async def test_astra_one_unknown_cannot_cover_two_separate_holes(self):
        self.observe(100)
        await self.uncertain(error=TimedOut())
        self.ledger().observe_result('sendMessage', {'chat_id': 1}, self.message(102))
        self.observe(104, date=102)
        self.now = 110
        bot = SimpleNamespace(send_message=AsyncMock(return_value=SimpleNamespace(message_id=105)))
        await self.bridge.check_lost_messages(bot)
        self.assertIn('Не менее одного сообщения', bot.send_message.call_args.kwargs['text'])
        self.now = 150
        await self.bridge.check_lost_messages(bot)
        self.assertEqual(bot.send_message.await_count, 1)

    async def test_astra_cloud_boolean_id_remains_uncertain(self):
        from dataclasses import replace
        self.observe(100)
        self.bridge.config = replace(self.config, telegram_api_base='http://localhost')
        class Client:
            async def post(self, *args, **kwargs):
                return SimpleNamespace(status_code=200, json=lambda: {'ok': True, 'result': {'message_id': True}})
        self.bridge.rich_send_client = Client()
        await self.bridge._send_rich_markdown(SimpleNamespace(), 1, '**Body**')
        self.observe(102, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_missing_incoming_date_cannot_close_uncertainty(self):
        self.observe(100)
        await self.uncertain(error=TimedOut())
        self.now = 105
        self.observe(102, date=None)
        self.observe(104, date=108)
        self.now = 115
        gaps = self.ledger().pending()
        self.assertEqual(len(gaps), 1)
        self.assertEqual((gaps[0].first_id, gaps[0].last_id, gaps[0].uncertain_count), (101, 103, 1))

    async def test_astra_truncated_album_receipt_keeps_remaining_capacity(self):
        self.observe(100)
        await self.uncertain('sendMediaGroup', {'chat_id': 1, 'media': [{}, {}]}, result=[self.message(101)])
        self.observe(103, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_empty_copy_result_is_definite_no_send(self):
        self.observe(100)
        await self.uncertain('copyMessages', {'chat_id': 1, 'message_ids': [1, 2]}, result=[])
        self.observe(102, date=102)
        self.now = 110
        self.assertEqual([(g.first_id, g.last_id) for g in self.ledger().pending()], [(101, 101)])

    async def test_astra_duplicate_album_ids_keep_remaining_capacity(self):
        self.observe(100)
        await self.uncertain('sendMediaGroup', {'chat_id': 1, 'media': [{}, {}]},
                             result=[self.message(101), self.message(101)])
        self.observe(103, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_rejected_requests_do_not_suppress_losses(self):
        from telegram.error import BadRequest, Forbidden, InvalidToken
        self.observe(100)
        for error in (RetryAfter(0), BadRequest('bad'), Forbidden('no'), InvalidToken('bad')):
            await self.uncertain(error=error)
        self.observe(102, date=102)
        self.now = 110
        self.assertEqual([(g.first_id, g.last_id) for g in self.ledger().pending()], [(101, 101)])

    async def test_astra_unsaved_attempt_survives_lower_recovery(self):
        self.observe(100)
        def deny(action, table, *_):
            return sqlite3.SQLITE_DENY if table == 'uncertain_message_sends' and action in (sqlite3.SQLITE_INSERT, sqlite3.SQLITE_DELETE) else sqlite3.SQLITE_OK
        self.ledger().db.set_authorizer(deny)
        await self.uncertain(error=TimedOut())
        self.assertFalse(self.ledger().reliable)
        self.ledger().db.set_authorizer(None)
        self.observe(100)
        self.observe(102, date=102)
        self.now = 110
        self.assertTrue(self.ledger().reliable)
        self.assertEqual(self.ledger().pending(), [])

    async def test_astra_late_incoming_uses_its_own_grace(self):
        self.observe(100)
        self.ledger().observe_result('sendMessage', {'chat_id': 1}, self.message(103))
        self.now = 104
        self.observe(103)
        self.assertEqual(self.ledger().pending(now=108), [])
        self.assertEqual([(g.first_id, g.last_id) for g in self.ledger().pending(now=109)], [(101, 102)])

    async def test_astra_sqlite_timeout_is_restored(self):
        previous = self.bridge.state._db.execute('PRAGMA busy_timeout').fetchone()[0]
        self.observe(100)
        self.assertEqual(self.bridge.state._db.execute('PRAGMA busy_timeout').fetchone()[0], previous)
        path = self.bridge.state._db.execute('PRAGMA database_list').fetchone()[2]
        other = sqlite3.connect(path)
        self.addCleanup(other.close)
        other.execute('BEGIN IMMEDIATE')
        try:
            self.observe(102)
        finally:
            other.rollback()
        self.assertEqual(self.bridge.state._db.execute('PRAGMA busy_timeout').fetchone()[0], previous)

    async def test_astra_old_schema_migrates_without_new_frontier(self):
        from starling.message_ledger import MessageLedger
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE observed_messages (chat_id INTEGER, message_id INTEGER, observed_at REAL, message_time REAL, PRIMARY KEY(chat_id,message_id))')
        db.execute('INSERT INTO observed_messages VALUES (1,100,1,1)')
        db.commit()
        ledger = MessageLedger(SimpleNamespace(_db=db), 1, clock=lambda: self.now)
        ledger.observe_result('sendMessage', {'chat_id': 1}, self.message(103))
        self.assertEqual(ledger.pending(now=110), [])
        ledger.observe_update({'message': self.message(104)})
        self.assertEqual([(g.first_id, g.last_id) for g in ledger.pending(now=110)], [(101, 102)])

    async def test_astra_completed_unknowns_compact_without_losing_capacity(self):
        self.observe(100)
        for _ in range(6):
            await self.uncertain(error=TimedOut())
        count = self.bridge.state._db.execute('SELECT count(*) FROM uncertain_message_sends').fetchone()[0]
        self.assertEqual(count, 1)
        self.observe(107, date=102)
        self.now = 110
        self.assertEqual(self.ledger().pending(), [])
        self.observe(109, date=110)
        self.now = 116
        gaps = self.ledger().pending()
        self.assertEqual([(g.first_id, g.last_id, g.uncertain_count, g.missing_count) for g in gaps], [(101, 108, 6, 7)])

    async def test_astra_completed_windows_are_bounded_with_inflight_identity(self):
        ledger = self.ledger()
        ledger.retain_count = 3
        self.observe(100)
        live = ledger.begin_send('sendMessage', {'chat_id': 1})
        for mid in range(102, 114, 2):
            ledger.observe_result('sendMessage', {'chat_id': 1}, self.message(mid))
            await self.uncertain(error=TimedOut())
        self.assertLessEqual(len(ledger.attempts), 4)
        self.assertIn(live.key, ledger.attempts)
        ledger.finish_send(live, rejected=True)
        self.assertNotIn(live.key, ledger.attempts)
        self.observe(114, date=102)
        self.now = 110
        self.assertEqual(ledger.pending(), [])
