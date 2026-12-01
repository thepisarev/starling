"""Round 2: shared IDs, delayed file sends, durable recovery and idle cost."""
import asyncio
import sqlite3
import time
import unittest
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram import Bot, Update
from telegram.error import TimedOut
from telegram.ext import ApplicationHandlerStop
from telegram.request import HTTPXRequest

from starling.message_ledger import MessageLedger, ObservedUpdatesRequest
import test_lost_messages as fixtures


class OpusRegressionTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.LostMessageTests.setUp
    ledger = fixtures.LostMessageTests.ledger
    message = staticmethod(fixtures.LostMessageTests.message)
    observe = fixtures.LostMessageTests.observe
    ids = fixtures.LostMessageTests.ids

    async def test_foreign_start_is_counted_before_access_filter(self):
        self.observe(100)
        foreign = {'update_id': 40, 'message': {**self.message(101, chat=2), 'text': '/start'}}
        request = ObservedUpdatesRequest(self.ledger())
        with patch.object(HTTPXRequest, 'post', AsyncMock(return_value=[foreign])):
            await request.post('ignored')
        with self.assertRaises(ApplicationHandlerStop):
            await self.bridge.guard(Update.de_json(foreign, None), None)
        self.observe(102)
        self.assertEqual(self.ledger().pending(now=110), [])

    async def test_outgoing_other_private_and_basic_group_fill_gaps(self):
        self.observe(100)
        for mid, chat, kind in ((101, 2, 'private'), (102, -23, 'group')):
            message = self.message(mid, chat=chat)
            message['chat']['type'] = kind
            await self.bridge.outbound.process_request(AsyncMock(return_value=message), (), {},
                                                       'sendMessage', {'chat_id': chat}, None)
        self.observe(103)
        self.assertEqual(self.ledger().pending(now=110), [])

    async def test_basic_group_ids_close_gap_but_owner_in_group_is_not_frontier(self):
        self.observe(100)
        message = self.message(102, chat=-23)
        message['chat']['type'] = 'group'
        message['from']['id'] = 1
        self.ledger().observe_update({'message': message})
        self.assertEqual(self.ids(), [100, 102])
        self.assertEqual(self.ledger().pending(now=110), [])
        self.observe(103)
        self.assertEqual([(g.first_id, g.last_id) for g in self.ledger().pending(now=110)], [(101, 101)])

    async def test_supergroup_channel_results_never_fill_shared_ids(self):
        self.observe(100)
        for kind in ('supergroup', 'channel'):
            message = self.message(101, chat=2)
            message['chat']['type'] = kind
            await self.bridge.outbound.process_request(AsyncMock(return_value=message), (), {},
                                                       'sendMessage', {'chat_id': 2}, None)
            self.ledger().observe_update({'message': message})
        self.observe(102)
        gaps = self.ledger().pending(now=110)
        self.assertEqual([(g.first_id, g.last_id, g.uncertain_count) for g in gaps], [(101, 101, 0)])

    async def test_local_document_and_photo_timeout_can_complete_after_frontier(self):
        self.bridge.config = replace(self.config, telegram_api_base='http://localhost')
        app = self.bridge.build_application()
        self.addAsyncCleanup(app.update_queue.close)
        self.observe(100)
        for method in ('send_document', 'send_photo'):
            with patch.object(Bot, '_do_post', AsyncMock(side_effect=TimedOut())):
                with self.assertRaises(TimedOut):
                    await getattr(app.bot, method)(chat_id=1, **{method[5:]: b'large local file'}, read_timeout=0.01)
        # Both uploads can finish AFTER a later incoming update was created.
        self.observe(101, date=102)
        self.now = 103
        self.observe(104, date=103)
        self.assertEqual(self.ledger().pending(now=110), [])
        restarted = MessageLedger(self.bridge.state, 1, clock=lambda: 110)
        self.addCleanup(getattr(restarted, 'close', lambda: None))
        self.assertEqual(sum(a.count for a in restarted.attempts.values()), 2)
        self.assertTrue(all(a.upper_id is None for a in restarted.attempts.values()))
        restarted.observe_update({'message': self.message(107, date=111)})
        self.assertEqual(restarted.pending(now=116), [])

    def lock_database(self):
        path = self.bridge.state._db.execute('PRAGMA database_list').fetchone()[2]
        other = sqlite3.connect(path)
        self.addCleanup(other.close)
        other.execute('BEGIN IMMEDIATE')
        return other

    async def test_busy_database_recovers_true_gap_without_another_update(self):
        self.observe(100)
        other = self.lock_database()
        batch = [{'message': self.message(102)}]
        request = ObservedUpdatesRequest(self.ledger())
        try:
            with patch.object(HTTPXRequest, 'post', AsyncMock(return_value=batch)):
                returned = await asyncio.wait_for(request.post('ignored'), 0.2)
        finally:
            other.rollback()
        self.assertEqual(returned, batch)
        self.now = 110
        bot = SimpleNamespace(send_message=AsyncMock(return_value=self.message(103)))
        await self.bridge.check_lost_messages(bot)
        bot.send_message.assert_awaited_once()
        self.assertIn('Одно сообщение', bot.send_message.call_args.kwargs['text'])

    async def test_unreliable_restart_replays_observations_without_floor_jump(self):
        self.observe(100)
        other = self.lock_database()
        try:
            self.observe(102)
            self.assertFalse(self.ledger().reliable)
        finally:
            other.rollback()
        restarted = MessageLedger(self.bridge.state, 1, clock=lambda: 110)
        self.addCleanup(getattr(restarted, 'close', lambda: None))
        self.assertEqual(restarted.max_seen_id, 102)
        self.assertEqual([(g.first_id, g.last_id) for g in restarted.pending()], [(101, 101)])

    async def test_failed_high_watermark_is_durable_across_restart(self):
        self.observe(100)
        ledger = self.ledger()
        def deny(action, table, *_):
            return sqlite3.SQLITE_DENY if action == sqlite3.SQLITE_INSERT and table == 'observed_messages' else sqlite3.SQLITE_OK
        ledger.db.set_authorizer(deny)
        try:
            ledger.observe_result('sendMessage', {'chat_id': 1}, self.message(105))
        finally:
            ledger.db.set_authorizer(None)
        import json
        with sqlite3.connect(ledger._recovery_path) as recovery:
            payload = json.loads(recovery.execute('SELECT payload FROM recovery').fetchone()[0])
        self.assertEqual(payload['max_unrecorded_id'], 105)
        restarted = MessageLedger(self.bridge.state, 1, clock=lambda: 110)
        self.addCleanup(getattr(restarted, 'close', lambda: None))
        restarted.observe_update({'message': self.message(102)})
        restarted.observe_update({'message': self.message(106)})
        self.assertEqual(restarted.pending(now=120), [])
        restarted.observe_update({'message': self.message(108)})
        self.assertEqual([(g.first_id, g.last_id) for g in restarted.pending(now=120)], [(107, 107)])

    async def test_observation_storage_does_not_block_event_loop(self):
        ledger = self.ledger()
        original = ledger._save
        def slow_save(messages):
            time.sleep(0.06)
            return original(messages)
        request = ObservedUpdatesRequest(ledger)
        ticked = asyncio.Event()
        async def heartbeat():
            await asyncio.sleep(0.01)
            ticked.set()
        ticker = asyncio.create_task(heartbeat())
        try:
            with patch.object(ledger, '_save', slow_save), patch.object(HTTPXRequest, 'post', AsyncMock(return_value=[{'message': self.message(100)}])):
                await request.post('ignored')
            self.assertTrue(ticked.is_set(), 'SQLite observer blocked event-loop heartbeat')
        finally:
            await ticker

    async def test_idle_ticks_do_not_rescan_history_or_recalculate(self):
        self.observe(100)
        self.observe(102)
        ledger = self.ledger()
        from starling import message_ledger
        statements = []
        ledger.db.set_trace_callback(statements.append)
        self.addCleanup(lambda: ledger.db.set_trace_callback(None))
        with patch.object(message_ledger, 'detect_gaps', wraps=message_ledger.detect_gaps) as detect:
            self.assertEqual(ledger.pending(now=100), [])
            for now in (101, 102, 103, 104):
                self.assertEqual(ledger.pending(now=now), [])
            self.assertEqual(len(ledger.pending(now=105)), 1)
            for now in range(106, 120):
                self.assertEqual(len(ledger.pending(now=now)), 1)
        reads = [s for s in statements if 'SELECT message_id,observed_at' in s]
        self.assertLessEqual(len(reads), 1)
        self.assertLessEqual(detect.call_count, 2)
        ledger.observe_result('sendMessage', {'chat_id': 1}, self.message(101))
        self.assertEqual(ledger.pending(now=120), [])

    async def test_pruning_is_amortized_over_batches(self):
        ledger = self.ledger()
        with patch.object(ledger, '_prune', wraps=ledger._prune) as prune:
            for mid in range(100, 120):
                self.observe(mid)
        self.assertLessEqual(prune.call_count, 1)

    async def test_receipt_and_attempt_resolution_share_one_commit(self):
        ledger = self.ledger()
        self.observe(100)
        statements = []
        ledger.db.set_trace_callback(statements.append)
        self.addCleanup(lambda: ledger.db.set_trace_callback(None))
        await self.bridge.outbound.process_request(AsyncMock(return_value=self.message(101)), (), {},
                                                   'sendMessage', {'chat_id': 1}, None)
        self.assertLessEqual(sum(s == 'COMMIT' for s in statements), 2)
        self.assertEqual(ledger.attempts, {})
        self.assertEqual(self.ids(), [100, 101])

    async def test_guard_does_not_block_heartbeat_behind_an_observer(self):
        import threading
        self.observe(100)
        self.observe(102)
        self.now = 110
        ledger = self.ledger()
        ledger.pending()
        started = threading.Event()
        ticks = []
        def slow_observer():
            with ledger._lock:
                started.set()
                time.sleep(0.12)
        worker = asyncio.create_task(asyncio.to_thread(slow_observer))
        await asyncio.to_thread(started.wait)
        start = time.monotonic()
        async def heartbeat():
            await asyncio.sleep(0.01)
            ticks.append(time.monotonic() - start)
        ticker = asyncio.create_task(heartbeat())
        callback = AsyncMock(return_value=self.message(103))
        await self.bridge.outbound.guarded_call(callback, endpoint='sendMessage', data={'chat_id': 1},
                                                guard=lambda: ledger.next_notice() is not None)
        await asyncio.gather(worker, ticker)
        self.assertLess(ticks[0], 0.08)

    async def test_cancelled_before_transport_releases_durable_attempt(self):
        import threading
        ledger = self.ledger()
        self.observe(100)
        entered, release = threading.Event(), threading.Event()
        original = ledger._commit
        def slow_commit():
            entered.set()
            release.wait(1)
            return original()
        callback = AsyncMock(return_value=self.message(101))
        with patch.object(ledger, '_commit', slow_commit):
            task = asyncio.create_task(self.bridge.outbound.process_request(callback, (), {}, 'sendMessage', {'chat_id': 1}, None))
            await asyncio.to_thread(entered.wait)
            task.cancel()
            release.set()
            with self.assertRaises(asyncio.CancelledError):
                await task
        callback.assert_not_called()
        self.assertEqual(ledger.attempts, {})

    async def test_group_copy_ids_and_supergroup_numeric_fallback(self):
        self.observe(100)
        await self.bridge.outbound.process_request(AsyncMock(return_value={'message_id': 101}), (), {},
                                                   'copyMessage', {'chat_id': -23}, None)
        await self.bridge.outbound.process_request(AsyncMock(return_value={'message_id': 103}), (), {},
                                                   'copyMessage', {'chat_id': -1001234567890}, None)
        self.observe(104)
        gaps = self.ledger().pending(now=110)
        self.assertEqual([(g.first_id, g.last_id, g.uncertain_count) for g in gaps], [(102, 103, 0)])

    async def test_guard_rechecks_receipt_during_attempt_persistence(self):
        ledger = self.ledger()
        self.observe(100)
        self.observe(102)
        self.now = 110
        original = ledger.begin_send
        def begin_and_fill(endpoint, data):
            attempt = original(endpoint, data)
            ledger.observe_result('sendMessage', {'chat_id': 1}, self.message(101))
            return attempt
        callback = AsyncMock(return_value=self.message(103))
        with patch.object(ledger, 'begin_send', begin_and_fill):
            await self.bridge.outbound.guarded_call(callback, endpoint='sendMessage', data={'chat_id': 1},
                                                    guard=lambda: ledger.next_notice() is not None)
        callback.assert_not_called()
        self.assertEqual(ledger.attempts, {})
