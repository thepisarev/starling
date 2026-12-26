"""Incident migration and independent outgoing-delivery safety barriers (no network)."""
import asyncio
import hashlib
import json
import tempfile
import time
import unittest
import uuid
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram import ReplyKeyboardMarkup
from telegram.error import RetryAfter, TimedOut

from starling.bot import Bridge, DeliveryPaused
from starling.history import conversation_page
from starling.transcript import AssistantRecord, transcript_fingerprint
import test_watcher


class OutgoingClock:
    """Advance the pacing clock without waiting in high-volume tests."""

    def __init__(self):
        self.now = time.time()
        self.delays = []
        self.yield_loop = asyncio.sleep

    async def sleep(self, delay):
        self.delays.append(delay)
        await self.yield_loop(0)
        self.now += delay

    def start(self, test):
        clock = patch('starling.bot._outgoing_now', side_effect=lambda: self.now)
        sleep = patch('starling.bot._outgoing_sleep', side_effect=self.sleep)
        for mock in (clock, sleep):
            mock.start()
            test.addCleanup(mock.stop)
        return self


class FloodSafetyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = replace(test_watcher.WatcherTests().config(self.root), workspaces_dir=self.root / "workspaces")
        self.path = self.root / '123e4567-e89b-42d3-a456-426614174000.jsonl'
        self.path.write_text('')
        self.info = {'id': 's-live', 'active': True, 'serviceState': 'active', 'claude': {
            'sessionId': 'claude-live', 'transcript': str(self.path), 'status': 'busy'}}
        self.bot = test_watcher.FakeBot()
        self.app = SimpleNamespace(bot=self.bot)
        self.bridge = self.make_bridge()

    def make_bridge(self):
        bridge = Bridge(self.config)
        self.addCleanup(bridge.state.close)
        bridge.state.set_owner_chat(100)
        bridge.state.set_active_session('s-live')
        bridge.starling = test_watcher.FakeStarling([self.info])
        return bridge

    def append(self, text, *, stamp=None, identity=None):
        row = {'type': 'assistant', 'uuid': identity or text, 'message': {
            'id': identity or text, 'content': [{'type': 'text', 'text': text}]}}
        if stamp is not None:
            row['timestamp'] = datetime.fromtimestamp(stamp, timezone.utc).isoformat()
        with self.path.open('a') as stream:
            stream.write(json.dumps(row) + '\n')

    def update(self, *, callback=False):
        message = SimpleNamespace(message_id=42, reply_text=AsyncMock(return_value=SimpleNamespace(message_id=84)),
                                  get_bot=lambda: self.bot)
        return SimpleNamespace(effective_message=message, effective_chat=SimpleNamespace(id=100, type='private'),
                               effective_user=SimpleNamespace(id=1), callback_query=object() if callback else None)

    async def test_live_database_migration_never_replays_stopped_shared_history(self):
        self.append('old history ' + 'x' * (200 * 1024))
        source = self.config.workspaces_dir / 'old.txt'
        source.parent.mkdir(parents=True)
        source.write_text('OLD FILE CONTENT')
        old_time = datetime.fromtimestamp(time.time() - 3600, timezone.utc).isoformat()
        with self.path.open('a') as stream:
            for row in self.file_rows(source, 'old-file', old_time):
                stream.write(json.dumps(row) + '\n')
        staged = self.config.outbox_dir / 'files' / 'old-file.txt'
        staged.write_text('OLD STAGED FILE')
        manifest_id = str(uuid.uuid4())
        manifest = {'id': manifest_id, 'session_id': 's-live', 'path': str(staged),
                    'filename': 'old-file.txt', 'caption': 'old', 'created_at': time.time() - 3600}
        (self.config.outbox_dir / 'pending' / f'{manifest_id}.json').write_text(json.dumps(manifest))
        self.bot.send_document = AsyncMock(wraps=self.bot.send_document)
        self.bot.send_photo = AsyncMock(wraps=self.bot.send_photo)
        stopped = []
        for index in range(268):
            sid = f's-old-{index}'
            stopped.append({'id': sid, 'active': False, 'serviceState': 'inactive', 'claude': {
                'sessionId': 'claude-live', 'transcript': str(self.path), 'status': 'stopped'}})
            for save in (self.bridge.state.save_cursor, self.bridge.state.save_live_cursor):
                kwargs = dict(claude_session_id='claude-live', transcript_path=str(self.path), byte_offset=0)
                if save == self.bridge.state.save_cursor:
                    kwargs.update(last_status='stopped', pending=True)
                save(sid, **kwargs)
        self.bridge.state.save_live_cursor('s-live', claude_session_id='claude-live',
                                           transcript_path=str(self.path), byte_offset=0)
        self.bridge.state.save_transcript_generation('s-live', str(self.path), 'claude-live', 0,
            transcript_fingerprint(self.path, 0), occurrences={}, deferred_records=(
                AssistantRecord('old deferred', (), 0, 10, 'old-deferred'),))
        for index in range(719):
            if index == 0:
                self.bridge.state.enqueue_delivery('s-old-0', 'old-file', {'parts': [{
                    'kind': 'file', 'path': str(staged), 'filename': 'old-file.txt',
                    'caption': 'old', 'status': 'pending'}]})
            else:
                self.bridge.state.enqueue_delivery('s-live' if index % 2 else 's-old-0', f'old:{index}',
                    {'parts': [{'kind': 'plain', 'text': f'old queued {index}', 'status': 'pending'}]})
        # Startup cannot discard queues before observing ownership and source
        # timestamps; reconciliation below still cancels all 719 stale items.
        self.bridge = self.make_bridge()
        # A stale external manifest published after process start but before the
        # first baseline must not escape the session's observation fence either.
        race_id = str(uuid.uuid4())
        race_manifest = dict(manifest, id=race_id, created_at=time.time())
        (self.config.outbox_dir / 'pending' / f'{race_id}.json').write_text(json.dumps(race_manifest))
        for _ in range(3):
            await self.bridge._watch_once(self.app, [*stopped, self.info])
            await self.bridge._process_outbox(self.app, [*stopped, self.info])
        self.assertEqual(self.bot.messages, [])
        self.bot.send_document.assert_not_awaited()
        self.bot.send_photo.assert_not_awaited()
        self.assertTrue(all(not self.bridge.state.cursor(row['id'])['pending'] for row in stopped))
        self.assertEqual(len([item for item in self.bridge.state.deliveries(pending_only=False)
                              if item['status'] == 'cancelled']), 719)
        self.append('one fresh reply')
        await self.bridge._watch_once(self.app, [*stopped, self.info])
        self.assertEqual(self.bot.messages, [(100, 'one fresh reply')])

    async def test_stopped_reactivation_baselines_old_cursor(self):
        self.append('history')
        self.bridge.state.save_live_cursor('s-live', claude_session_id='claude-live',
                                           transcript_path=str(self.path), byte_offset=0)
        await self.bridge._watch_once(self.app, [])
        await self.bridge._watch_once(self.app, [self.info])
        self.assertEqual(self.bot.messages, [])
        self.append('after reactivation')
        await self.bridge._watch_once(self.app, [self.info])
        self.assertEqual(len(self.bot.messages), 1)

    async def test_shared_active_path_is_ambiguous_and_not_delivered(self):
        other = dict(self.info, id='s-alias')
        await self.bridge._watch_once(self.app, [self.info, other])
        self.append('ambiguous output')
        await self.bridge._watch_once(self.app, [other, self.info])
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bridge.live_owners, {})

    def asked(self, session_id, claude_id='claude-live'):
        """Record what the prompt hook leaves after Claude accepted a prompt."""
        self.bridge.starling_state_root = Path(self.temp.name) / 'starling-state'
        journal = self.bridge.starling_state_root / 'sessions' / 'deliveries' / session_id / 'prompts.jsonl'
        journal.parent.mkdir(parents=True, exist_ok=True)
        with journal.open('a') as stream:
            stream.write(json.dumps({'seq': 1, 'claude_session_id': claude_id}) + '\n')

    async def test_untouched_copy_does_not_silence_the_session_the_owner_talks_to(self):
        # 24.12: /resume inside Claude opened a conversation that an idle copy
        # already held; both lost their owner and replies stopped for a day.
        copy = dict(self.info, id='s-copy')
        self.asked('s-live')
        self.asked('s-copy', claude_id='another-conversation')
        for sessions in ([self.info, copy], [copy, self.info]):
            await self.bridge._watch_once(self.app, sessions)
            self.assertEqual(set(self.bridge.live_owners), {'s-live'})
        self.append('reply after the copy appeared')
        await self.bridge._watch_once(self.app, [copy, self.info])
        self.assertEqual(self.bot.messages, [(100, 'reply after the copy appeared')])

    async def test_two_used_copies_stay_silent_but_the_owner_is_told_once(self):
        copy = dict(self.info, id='s-copy')
        self.asked('s-live')
        self.asked('s-copy')
        await self.bridge._watch_once(self.app, [self.info, copy])
        self.append('ambiguous output')
        await self.bridge._watch_once(self.app, [copy, self.info])
        self.assertEqual(self.bridge.live_owners, {})
        self.assertEqual(self.bot.messages, [])  # a passing overlap is not reported
        with patch('starling.bot.DUPLICATE_NOTICE_SECONDS', 0):
            for _ in range(3):
                await self.bridge._watch_once(self.app, [self.info, copy])
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn('s-live', self.bot.messages[0][1])
        self.assertIn('s-copy', self.bot.messages[0][1])

    async def test_restart_recovery_is_bounded_by_time_without_discarding_recent_records(self):
        now = time.time()
        self.bridge.state.set_setting('last_active_seen:s-live', json.dumps({
            'identity': [str(self.path), 'claude-live'], 'at': now - 900}))
        for index in range(30):
            self.append(f'recent {index}', stamp=now - 60 + index)
        self.append('future untrusted timestamp', stamp=now + 9999)
        self.append('missing timestamp')
        self.bridge = self.make_bridge()
        await self.bridge._watch_once(self.app)
        items = self.bridge.state.deliveries(pending_only=False)
        self.assertEqual(len(items), 30)
        texts = '\n'.join(part['text'] for item in items for part in item['payload']['parts'])
        for index in range(30):
            self.assertIn(f'recent {index}', texts)
        self.assertNotIn('future untrusted', texts)
        self.assertNotIn('missing timestamp', texts)

    async def test_thirty_replies_are_paced_and_delivered_in_order_without_pause(self):
        clock = OutgoingClock().start(self)
        started = clock.now
        await self.bridge._watch_once(self.app)
        for index in range(30):
            self.append(f'answer {index}')
        await self.bridge._watch_once(self.app)
        self.assertEqual(len(self.bot.messages), 8)
        self.assertEqual(len(self.bridge.state.deliveries()), 22)
        await self.bridge._process_outbox(self.app, [self.info])
        self.assertEqual(len(self.bot.messages), 8, 'all phases share the per-session pass budget')
        for _ in range(3):
            await self.bridge._watch_once(self.app)
        self.assertEqual(self.bridge.state.get_setting('delivery_paused') or '0', '0')
        self.assertEqual(self.bot.messages, [(100, f'answer {index}') for index in range(30)])
        self.assertEqual(clock.delays, [1.0] * 29)
        self.assertEqual(clock.now - started, 29)
        self.assertEqual(self.bridge.state.deliveries(), [])

    async def test_concurrent_notifications_wait_for_the_rolling_minute_in_order(self):
        clock = OutgoingClock().start(self)
        await asyncio.gather(*(self.bridge._send_background_message(
            self.bot, chat_id=100, text=str(index)) for index in range(52)))
        self.assertEqual(self.bot.messages, [(100, str(index)) for index in range(52)])
        self.assertEqual(clock.delays, [1.0] * 49 + [11.0, 1.0])
        self.assertEqual(self.bridge.state.get_setting('delivery_paused') or '0', '0')

    def fill_outgoing_minute(self, now):
        stamps = [now - offset for offset in reversed(range(50))]
        self.bridge.state.set_setting('outgoing_times', json.dumps(stamps))
        return stamps

    async def test_on_publishes_keyboard_while_an_ordinary_send_waits(self):
        clock = OutgoingClock().start(self)
        stamps = self.fill_outgoing_minute(clock.now)
        sleeping, release = asyncio.Event(), asyncio.Event()

        async def hold_send(seconds):
            sleeping.set()
            await release.wait()
            await clock.sleep(seconds)

        with patch('starling.bot._outgoing_sleep', side_effect=hold_send):
            ordinary = asyncio.create_task(self.bridge._send_background_message(
                self.bot, chat_id=100, text='waiting reply'))
            try:
                await asyncio.wait_for(sleeping.wait(), timeout=1)
                await asyncio.wait_for(self.bridge.on(self.update(), None), timeout=1)
                self.assertEqual(len(self.bot.messages), 1)
                self.assertIsInstance(self.bot.reply_markups[0], ReplyKeyboardMarkup)
                self.assertEqual(json.loads(self.bridge.state.get_setting('outgoing_times')),
                                 [*stamps, clock.now])
                self.assertFalse(ordinary.done())
                release.set()
                await asyncio.wait_for(ordinary, timeout=1)
                self.assertEqual(clock.delays, [11.0, 1.0], 'priority sends affect the waiting reservation')
            finally:
                ordinary.cancel()
                await asyncio.gather(ordinary, return_exceptions=True)

    async def test_error_handler_refuses_saturated_pacing_without_sleep(self):
        clock = OutgoingClock().start(self)
        stamps = self.fill_outgoing_minute(clock.now)
        context = SimpleNamespace(bot=self.bot, error=ValueError('handler failure'))
        with self.assertLogs('starling.bot', level='ERROR'):
            await self.bridge.error_handler(None, context)
        self.assertEqual(clock.delays, [])
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(json.loads(self.bridge.state.get_setting('outgoing_times')), stamps)

    async def test_owner_rich_reply_overtakes_paced_delivery_for_same_session(self):
        clock = OutgoingClock().start(self)
        await self.bridge._watch_once(self.app)
        self.append('waiting reply')
        self.fill_outgoing_minute(clock.now)
        sleeping = asyncio.Event()

        async def hold_send(_):
            sleeping.set()
            await asyncio.Future()

        with patch('starling.bot._outgoing_sleep', side_effect=hold_send):
            ordinary = asyncio.create_task(self.bridge._watch_once(self.app))
            try:
                await asyncio.wait_for(sleeping.wait(), timeout=1)
                self.assertFalse(self.bridge.session_locks['s-live'].locked())
                receipts = await asyncio.wait_for(self.bridge._send_rich_markdown(
                    self.bot, 100, 'owner history', session_id='s-live'), timeout=1)
                self.assertEqual(receipts, [1])
                self.assertEqual(self.bot.messages, [(100, 'owner history')])
                self.assertFalse(ordinary.done())
            finally:
                ordinary.cancel()
                await asyncio.gather(ordinary, return_exceptions=True)

    async def test_owner_delivery_buttons_refuse_promptly_while_session_delivery_waits(self):
        delivery_id = self.bridge.state.enqueue_delivery('s-live', 'unknown', {'parts': []})
        self.bridge.state.update_delivery(delivery_id, status='unknown')
        update = self.update()
        async with self.bridge.delivery_locks['s-live']:
            for prefix in ('delivery:', 'delivery-skip:'):
                with self.subTest(prefix=prefix):
                    query = SimpleNamespace(data=prefix + delivery_id, answer=AsyncMock())
                    update.callback_query = query
                    await asyncio.wait_for(self.bridge.callback(update, None), timeout=1)
                    query.answer.assert_awaited_once_with('Доставка занята. Нажми ещё раз чуть позже.')
                    self.assertEqual(self.bridge.state.delivery(delivery_id)['status'], 'unknown')

    async def test_cards_arriving_during_pacing_reach_owner_before_the_wait_ends(self):
        clock = OutgoingClock().start(self)
        await self.bridge._watch_once(self.app)
        self.append('waiting reply')
        stamps = self.fill_outgoing_minute(clock.now)
        sleeping, cards_delivered = asyncio.Event(), asyncio.Event()
        self.bridge.starling.show_question = AsyncMock()

        async def hold_send(_):
            sleeping.set()
            await asyncio.Future()

        async def send_card(**kwargs):
            result = await send_message(**kwargs)
            if len(self.bot.messages) == 2:
                cards_delivered.set()
            return result

        send_message = self.bot.send_message
        self.bot.send_message = send_card
        with patch('starling.bot._outgoing_sleep', side_effect=hold_send):
            watcher = asyncio.create_task(self.bridge.watch(self.app))
            try:
                await asyncio.wait_for(sleeping.wait(), timeout=1)
                self.bridge.pass_sends['s-live'] = 8
                events = []
                for kind, tool, inputs in (
                    ('PermissionRequest', 'Bash', {'command': 'true'}),
                    ('PreToolUse', 'AskUserQuestion', {'questions': [{'question': 'Continue?'}]}),
                ):
                    event_id = str(uuid.uuid4())
                    events.append(event_id)
                    (self.config.events_dir / f'{event_id}.json').write_text(json.dumps({
                        '_bridge_event_id': event_id, '_created_at': time.time(),
                        '_kzc_id': 's-live', 'hook_event_name': kind, 'tool_name': tool,
                        'tool_input': inputs,
                    }))
                await asyncio.wait_for(cards_delivered.wait(), timeout=3)
                texts = '\n'.join(text for _, text in self.bot.messages)
                self.assertIn('требуется решение', texts)
                self.assertIn('Continue?', texts)
                self.assertTrue(all(self.bridge.state.event_delivered(event_id) for event_id in events))
                self.assertEqual(json.loads(self.bridge.state.get_setting('outgoing_times')),
                                 [*stamps, clock.now, clock.now])
                self.assertEqual(self.bridge.pass_sends['s-live'], 8)
            finally:
                watcher.cancel()
                await asyncio.gather(watcher, return_exceptions=True)

    async def test_pacing_forces_a_heartbeat_before_sleep(self):
        clock = OutgoingClock().start(self)
        self.fill_outgoing_minute(clock.now)

        async def check_heartbeat(seconds):
            heartbeat.assert_called_once_with(force=True)
            await clock.sleep(seconds)

        with patch.object(self.bridge, 'refresh_heartbeat') as heartbeat, \
             patch('starling.bot._outgoing_sleep', side_effect=check_heartbeat):
            await self.bridge._send_background_message(self.bot, chat_id=100, text='paced reply')
        self.assertEqual(len(clock.delays), 1)

    async def test_turn_admitted_during_pacing_waits_for_fresh_session_status(self):
        clock = OutgoingClock().start(self)
        self.info['claude']['status'] = 'idle'
        await self.bridge._watch_once(self.app)
        self.append('earlier reply')
        self.fill_outgoing_minute(clock.now)

        async def admit_turn(seconds):
            self.bridge.state.mark_pending('s-live')
            await clock.sleep(seconds)

        self.bridge.registry_polled_at = time.monotonic()
        with patch('starling.bot._outgoing_sleep', side_effect=admit_turn):
            await self.bridge._watch_once(self.app)
        self.assertEqual(self.bot.messages, [(100, 'earlier reply')])
        self.assertTrue(self.bridge.state.cursor('s-live')['pending'])
        self.assertEqual(self.bridge.registry_polled_at, float('-inf'))

    async def test_invalidated_during_sleep_consumes_no_time_slot_or_pass_budget(self):
        clock = OutgoingClock().start(self)
        for invalidation in ('muted', 'ineligible'):
            with self.subTest(invalidation=invalidation):
                self.bridge._set_live_owners([self.info])
                self.bridge.state.set_setting('muted', '0')
                stamps = self.fill_outgoing_minute(clock.now)
                delivery_id = self.bridge.state.enqueue_delivery('s-live', invalidation, {
                    'source': {'admitted': True},
                    'parts': [{'kind': 'plain', 'text': 'waiting reply', 'status': 'pending'}],
                })

                async def invalidate(seconds):
                    if invalidation == 'muted':
                        self.bridge.state.set_setting('muted', '1')
                    else:
                        # A single shrinking registry poll suspends eligibility
                        # while keeping queued deliveries available for a retry.
                        self.bridge._set_live_owners([], fresh_poll=True)
                    await clock.sleep(seconds)

                with patch('starling.bot._outgoing_sleep', side_effect=invalidate) as sleep:
                    sent = await self.bridge._deliver_item(self.bot, 100, delivery_id)
                sleep.assert_awaited_once()
                self.assertFalse(sent)
                self.assertEqual(self.bot.messages, [])
                self.assertEqual(self.bridge.state.delivery(delivery_id)['status'], 'pending')
                self.assertEqual(json.loads(self.bridge.state.get_setting('outgoing_times')), stamps)
                self.assertEqual(self.bridge.pass_sends.get('s-live', 0), 0)

    async def test_sustained_full_pace_pauses_after_120_sends(self):
        clock = OutgoingClock().start(self)
        started = clock.now
        for index in range(120):
            await self.bridge._send_background_message(self.bot, chat_id=100, text=str(index))
        self.assertNotEqual(self.bridge.state.get_setting('delivery_paused'), '1')
        with self.assertRaises(DeliveryPaused):
            await self.bridge._send_background_message(self.bot, chat_id=100, text='blocked')
        self.assertEqual(self.bridge.state.get_setting('delivery_paused'), '1')
        self.assertEqual(len(self.bot.messages), 121)
        self.assertIn('120 отправок за 3 минуты', self.bot.messages[-1][1])
        self.assertLess(clock.now - started, 150)

    async def test_three_hundred_sends_in_ten_minutes_pause_persistently(self):
        clock = OutgoingClock().start(self)
        for index in range(300):
            await self.bridge._send_background_message(self.bot, chat_id=100, text=str(index))
            if index < 299:
                clock.now += 2
        with self.assertRaises(DeliveryPaused):
            await self.bridge._send_background_message(self.bot, chat_id=100, text='blocked')
        self.assertEqual(len(self.bot.messages), 301)
        self.assertIn('300 отправок за 10 минут', self.bot.messages[-1][1])
        self.bridge = self.make_bridge()
        self.assertEqual(self.bridge.state.get_setting('delivery_paused'), '1')
        with self.assertRaises(DeliveryPaused):
            await self.bridge._send_background_message(self.bot, chat_id=100, text='restart blocked')
        self.assertEqual(len(self.bot.messages), 301)
        await self.bridge.resume(self.update(), SimpleNamespace(args=[]))
        await self.bridge._send_background_message(self.bot, chat_id=100, text='resumed')
        self.assertEqual(self.bot.messages[-1], (100, 'resumed'))
        self.assertEqual(clock.delays, [1.0, 1.0], 'the warning and /resume preserve pacing')

    async def test_upgrade_clears_a_legacy_minute_pause_and_keeps_pacing(self):
        clock = OutgoingClock().start(self)
        self.bridge.state.set_setting('delivery_paused', '1')
        self.bridge.state.set_setting('delivery_warning_at', str(clock.now))
        self.bridge.state.set_setting('outgoing_times', json.dumps([clock.now - i for i in reversed(range(20))]))
        self.bridge = self.make_bridge()
        await self.bridge._send_background_message(self.bot, chat_id=100, text='after upgrade')
        self.assertEqual(self.bot.messages, [(100, 'after upgrade')])
        self.assertEqual(clock.delays, [1.0])

    async def test_registry_failure_keeps_same_process_pending_queue(self):
        await self.bridge._watch_once(self.app)
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append('queued reply')
        await self.bridge._watch_once(self.app)
        self.bridge.starling.list_sessions = AsyncMock(side_effect=OSError('registry down'))
        await self.bridge._watch_once(self.app)
        self.assertEqual(len(self.bridge.state.deliveries()), 1)
        self.assertEqual(self.bot.messages, [])

    async def test_reaction_retry_uses_journal_and_retains_one_receipt(self):
        self.bridge.state.enqueue_attachment_text('s-live', 'owner prompt', telegram_message_id=1)
        item = self.bridge.state.attachment_for_message(1)
        self.bridge.state.save_attachment_signal(item['id'], chat_id=100)
        self.bot.set_message_reaction = AsyncMock(side_effect=[TimedOut('temporary'), None])
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertFalse(self.bridge.state.delivery_signal_rows()[0]['signal_signature'])
        receipt = self.bridge.state.delivery_signal_rows()[0]['receipt_message_id']
        self.assertIsNotNone(receipt)
        self.bot.edit_message_text = AsyncMock()
        await self.bridge._sync_delivery_signals(self.bot)
        self.bot.set_message_reaction.assert_awaited_once()
        retry_at = self.bridge.state.delivery_signal_rows()[0]['signal_next_at']
        with patch('starling.bot.time.time', return_value=retry_at):
            await self.bridge._sync_delivery_signals(self.bot)
        item = self.bridge.state.delivery_signal_rows()[0]
        self.assertTrue(item['signal_signature'])
        self.assertEqual(item['receipt_message_id'], receipt)
        self.assertEqual(self.bot.set_message_reaction.await_count, 2)
        self.bot.edit_message_text.assert_not_awaited()
        self.assertEqual(len(self.bot.messages), 1)

    async def test_callback_receipt_does_not_react_to_bot_card(self):
        self.bot.set_message_reaction = AsyncMock()
        self.bot.delete_message = AsyncMock()
        await self.bridge._delivery_receipt(self.update(callback=True), 's-live', 'live')
        self.bot.set_message_reaction.assert_not_awaited()

    async def test_unknown_compaction_send_and_restart_never_duplicate(self):
        self.bot.send_message = AsyncMock(side_effect=TimedOut('accepted but receipt lost'))
        with self.assertRaises(TimedOut):
            await self.bridge._compact_message(self.bot, 's-live', 'live', 90, event_id='pre')
        await self.bridge._compact_message(self.bot, 's-live', 'live', 90, after=30,
                                          completed=True, event_id='post')
        self.bridge = self.make_bridge()
        await self.bridge._compact_message(self.bot, 's-live', 'live', 90, after=30,
                                          completed=True, event_id='post')
        self.assertEqual(self.bot.send_message.await_count, 1)

    async def test_compaction_edit_timeout_retries_same_card(self):
        self.bot.delete_message = AsyncMock()
        await self.bridge._compact_message(self.bot, 's-live', 'live', 90, event_id='pre')
        self.bot.edit_message_text = AsyncMock(side_effect=[TimedOut('ambiguous edit'), None])
        with self.assertRaises(TimedOut):
            await self.bridge._compact_message(self.bot, 's-live', 'live', 90, after=30,
                                              completed=True, event_id='post')
        await self.bridge._compact_message(self.bot, 's-live', 'live', 90, after=30,
                                          completed=True, event_id='post')
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bot.edit_message_text.await_count, 2)

    async def test_first_stop_event_cannot_use_stale_cursor_fallback(self):
        for fallback in ('', 'old hook answer'):
            with self.subTest(fallback=fallback):
                self.append('old transcript history')
                self.bridge.state.save_cursor('s-live', claude_session_id='claude-live',
                    transcript_path=str(self.path), byte_offset=0, last_status='busy', pending=True)
                self.bridge = self.make_bridge()
                self.bridge._set_live_owners([self.info])
                await self.bridge._handle_event(self.app, 'old-stop', {
                    '_kzc_id': 's-live', 'hook_event_name': 'Stop', 'session_id': 'claude-live',
                    'transcript_path': str(self.path), 'last_assistant_message': fallback,
                }, titles={'s-live': 'live'})
                self.assertEqual(self.bot.messages, [])

    async def test_recovery_filter_survives_deferred_tool_release(self):
        now = time.time()
        self.bridge.state.set_setting('last_active_seen:s-live', json.dumps({
            'identity': [str(self.path), 'claude-live'], 'at': now - 100}))
        rows = [
            {'type': 'assistant', 'uuid': 'held', 'timestamp': datetime.fromtimestamp(now - 30, timezone.utc).isoformat(),
             'message': {'id': 'm', 'content': [{'type': 'tool_use', 'name': 'SendUserFile', 'id': 'held',
                                               'input': {'files': ['/missing/file']}}]}},
            {'type': 'assistant', 'uuid': 'no-time', 'message': {'id': 'm', 'content': [
                {'type': 'text', 'text': 'MISSING TIMESTAMP HISTORY'}]}},
        ]
        self.path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
        self.bridge = self.make_bridge()
        await self.bridge._watch_once(self.app)
        with self.path.open('a') as stream:
            stream.write(json.dumps({'type': 'user', 'message': {'content': [
                {'type': 'tool_result', 'tool_use_id': 'held', 'is_error': True}]}}) + '\n')
        await self.bridge._watch_once(self.app)
        self.assertEqual(self.bot.messages, [])

    async def test_unknown_compaction_does_not_block_a_later_explicit_cycle(self):
        self.bot.send_message = AsyncMock(side_effect=[TimedOut('unknown'), SimpleNamespace(message_id=7)])
        self.bot.delete_message = AsyncMock()
        with self.assertRaises(TimedOut):
            await self.bridge._compact_message(self.bot, 's-live', 'live', 90, event_id='pre-old')
        await self.bridge._compact_message(self.bot, 's-live', 'live', 80,
            request_started_at=time.time() + 1)
        self.assertEqual(self.bot.send_message.await_count, 2)
        record = json.loads(self.bridge.state.get_setting('compact_message:s-live'))
        self.assertEqual(record['message_id'], 7)
        self.assertEqual(record['delivery_status'], 'sent')

    async def test_compaction_definitely_rejected_send_can_retry_same_event(self):
        self.bot.send_message = AsyncMock(side_effect=[RetryAfter(1), SimpleNamespace(message_id=7)])
        self.bot.delete_message = AsyncMock()
        with self.assertRaises(RetryAfter):
            await self.bridge._compact_message(self.bot, 's-live', 'live', 90, event_id='pre')
        await self.bridge._compact_message(self.bot, 's-live', 'live', 90, event_id='pre')
        self.assertEqual(self.bot.send_message.await_count, 2)
        self.assertEqual(json.loads(self.bridge.state.get_setting('compact_message:s-live'))['message_id'], 7)

    def file_rows(self, source, tool_id, stamp, *, result_session=None):
        identity = self.path.stem
        return [
            {'type': 'assistant', 'uuid': tool_id, 'sessionId': identity, 'timestamp': stamp,
             'cwd': str(source.parent), 'message': {'id': tool_id, 'content': [{
                 'type': 'tool_use', 'name': 'SendUserFile', 'id': tool_id,
                 'input': {'files': [str(source)]}}]}},
            {'type': 'user', 'sessionId': result_session or identity, 'timestamp': stamp,
             'message': {'content': [{'type': 'tool_result', 'tool_use_id': tool_id}]},
             'toolUseResult': {'attachments': [{'path': str(source), 'pathValidated': True}]}},
        ]

    def pending_final(self, rows):
        stamp = datetime.fromtimestamp(time.time() - 30, timezone.utc).isoformat()
        prompt = {'type': 'user', 'sessionId': self.path.stem, 'timestamp': stamp,
                  'message': {'content': 'last owner turn'}}
        self.path.write_text(json.dumps(prompt) + '\n')
        offset = self.path.stat().st_size
        with self.path.open('a') as stream:
            for row in rows:
                stream.write(json.dumps(row) + '\n')
        self.bridge.state.save_cursor('s-final', claude_session_id=self.path.stem,
            transcript_path=str(self.path), byte_offset=offset, last_status='busy', pending=True)

    async def test_stopped_final_text_and_files_share_quota_and_survive_pending_clear(self):
        OutgoingClock().start(self)
        stamp = datetime.fromtimestamp(time.time() - 10, timezone.utc).isoformat()
        self.config.workspaces_dir.mkdir()
        rows = []
        for index in range(12):
            source = self.config.workspaces_dir / f'fresh-{index}.txt'
            source.write_text(f'fresh file {index}')
            rows.extend(self.file_rows(source, f'fresh-tool-{index}', stamp))
        for index in range(8):
            rows.append({'type': 'assistant', 'uuid': f'text-{index}', 'sessionId': self.path.stem,
                         'timestamp': stamp, 'message': {'content': f'fresh text {index}'}})
        self.pending_final(rows)
        self.bot.send_document = AsyncMock(wraps=self.bot.send_document)
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(self.bot.messages), 8)
        self.assertFalse(self.bridge.state.cursor('s-final')['pending'])
        self.assertEqual(len(self.bridge.state.deliveries('s-final')), 12)
        await self.bridge._process_outbox(self.app, [])
        self.assertEqual(len(self.bot.messages), 8)
        await self.bridge._watch_once(self.app, [])
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(self.bot.messages), 20)
        self.assertEqual(self.bot.send_document.await_count, 12)
        self.assertEqual(self.bridge.state.get_setting('delivery_paused') or '0', '0')
        self.assertEqual(self.bridge.state.deliveries('s-final'), [])

    async def test_stopped_final_requires_recent_owned_last_turn_and_owned_file_result(self):
        now = time.time()
        recent = datetime.fromtimestamp(now - 10, timezone.utc).isoformat()
        old = datetime.fromtimestamp(now - 1000, timezone.utc).isoformat()
        source = self.config.workspaces_dir / 'foreign-result.txt'
        source.parent.mkdir()
        source.write_text('never send')
        rows = [
            {'type': 'assistant', 'uuid': 'previous', 'sessionId': self.path.stem,
             'timestamp': recent, 'message': {'content': 'previous turn'}},
            {'type': 'user', 'sessionId': self.path.stem, 'message': {'content': 'new final turn'}},
            {'type': 'assistant', 'uuid': 'stale', 'sessionId': self.path.stem,
             'timestamp': old, 'message': {'content': 'stale'}},
            {'type': 'assistant', 'uuid': 'foreign', 'sessionId': 'wrong-session',
             'timestamp': recent, 'message': {'content': 'foreign'}},
            *self.file_rows(source, 'foreign-result', recent, result_session='wrong-session'),
            {'type': 'assistant', 'uuid': 'fresh-final', 'sessionId': self.path.stem,
             'timestamp': recent, 'message': {'content': 'only own fresh final'}},
        ]
        self.pending_final(rows)
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn('only own fresh final', self.bot.messages[0][1])
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(self.bot.messages), 1)

    async def test_restart_resumes_only_the_same_recent_stopped_turn(self):
        stamp = datetime.fromtimestamp(time.time() - 10, timezone.utc).isoformat()
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'final.txt'
        source.write_text('fresh file')
        rows = [{'type': 'assistant', 'uuid': str(i), 'sessionId': self.path.stem,
                 'timestamp': stamp, 'message': {'content': f'final {i}'}} for i in range(18)]
        rows[8:8] = self.file_rows(source, 'final-tool', stamp)
        self.pending_final(rows)
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(self.bot.messages), 8)
        self.bridge = self.make_bridge()
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(set(self.bot.messages)), 16)
        self.assertEqual(sum("document:final.txt" in text for _, text in self.bot.messages), 1)
        with self.path.open("a") as stream:
            stream.write(json.dumps({"type": "user", "sessionId": self.path.stem,
                                     "message": {"content": "new turn"}}) + "\n")
        self.bridge = self.make_bridge()
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(self.bot.messages), 16)
        self.assertFalse(self.bridge.state.deliveries("s-final"))

    async def test_new_active_owner_cancels_deferred_stopped_final(self):
        stamp = datetime.fromtimestamp(time.time() - 10, timezone.utc).isoformat()
        rows = [{'type': 'assistant', 'uuid': str(index), 'sessionId': self.path.stem,
                 'timestamp': stamp, 'message': {'content': f'final {index}'}} for index in range(12)]
        self.pending_final(rows)
        await self.bridge._watch_once(self.app, [])
        self.assertEqual(len(self.bot.messages), 8)
        self.assertEqual(len(self.bridge.state.deliveries('s-final')), 4)
        self.bridge = self.make_bridge()
        await self.bridge._watch_once(self.app, [self.info])
        await self.bridge._process_outbox(self.app, [self.info])
        self.assertEqual(len(self.bot.messages), 8)
        self.assertEqual(self.bridge.state.deliveries('s-final'), [])

    async def test_paced_stopped_final_waits_for_registry_recovery(self):
        clock = OutgoingClock().start(self)
        owners = [{'id': 's-other', 'active': True}, {'id': 's-spare', 'active': True}]
        self.bridge._set_live_owners(owners, fresh_poll=True)
        stamp = datetime.fromtimestamp(time.time() - 10, timezone.utc).isoformat()
        self.pending_final([{'type': 'assistant', 'uuid': 'paused-final', 'sessionId': self.path.stem,
                             'timestamp': stamp, 'message': {'content': 'queued final'}}])
        self.bridge.pass_sends['s-final'] = 8
        await self.bridge._watch_stopped_pending(self.app)
        item, = self.bridge.state.deliveries('s-final')
        self.bridge.pass_sends.clear()
        self.bridge.state.set_setting('outgoing_times', json.dumps([clock.now]))

        async def shrink_while_waiting(delay):
            self.bridge._set_live_owners(owners[:1], fresh_poll=True)
            await clock.sleep(delay)

        with patch('starling.bot._outgoing_sleep', side_effect=shrink_while_waiting):
            await self.bridge._drain_deliveries(self.app, 's-final')
        self.assertTrue(self.bridge.registry_suspended)
        self.assertTrue(clock.delays)
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bridge.state.delivery(item['id']), item)

        self.bridge._set_live_owners(owners, fresh_poll=True)
        await self.bridge._drain_deliveries(self.app, 's-final')
        await self.bridge._drain_deliveries(self.app, 's-final')
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn('queued final', self.bot.messages[0][1])
        self.assertEqual(self.bridge.state.delivery(item['id'])['status'], 'sent')

    async def test_ambiguous_active_claims_prevent_stopped_final_across_phases(self):
        stamp = datetime.fromtimestamp(time.time() - 10, timezone.utc).isoformat()
        self.pending_final([{'type': 'assistant', 'uuid': 'claimed-final', 'sessionId': self.path.stem,
                             'timestamp': stamp, 'message': {'content': 'must not leak'}}])
        alias = dict(self.info, id='s-other-active')
        self.bridge.starling = test_watcher.FakeStarling([self.info, alias])
        sessions = await self.bridge._refresh_live_owners()
        await self.bridge._watch_once(self.app, sessions)
        await self.bridge._process_outbox(self.app, sessions)
        self.assertFalse(self.bridge.state.cursor('s-final')['pending'])
        self.assertEqual(self.bot.messages, [])

    async def test_external_file_created_while_stopped_is_not_delivered_on_reactivation(self):
        await self.bridge._watch_once(self.app, [self.info])
        await self.bridge._watch_once(self.app, [])
        staged = self.config.outbox_dir / 'files' / 'while-stopped.txt'
        staged.write_text('old external file')
        event_id = str(uuid.uuid4())
        (self.config.outbox_dir / 'pending' / f'{event_id}.json').write_text(json.dumps({
            'id': event_id, 'session_id': 's-live', 'path': str(staged), 'filename': staged.name,
            'caption': 'while stopped', 'created_at': time.time(),
        }))
        await self.bridge._watch_once(self.app, [self.info])
        await self.bridge._process_outbox(self.app, [self.info])
        self.assertEqual(self.bot.messages, [])
