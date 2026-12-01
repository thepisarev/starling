"""Timestamp fences across process restarts, file replacement and hook delivery."""
import asyncio
import json
import hashlib
import tempfile
import time
import types
import unittest
import uuid
from starling.bot import FILE_NAMESPACE
from collections import defaultdict
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.error import TimedOut

from starling.bot import Bridge
from test_flood_safety import OutgoingClock
import test_watcher


def iso(stamp):
    return datetime.fromtimestamp(stamp, timezone.utc).isoformat()


def historical_state(revision, database):
    """Run frozen methods from the historical revision, never today's schema."""
    fixture = Path(__file__).parent / 'fixtures' / ('state_' + revision + '.py')
    expected = {
        'cf06648': 'bf656b59eecb76cabe7b588db94ff47561293d957c1ebdb34ed3e001d8a17fff',
        'de84879': 'e431dc33d5e60288e63657b66b39850ed82d12212e436ef4658ccc4a62c0d6bd',
    }
    source = fixture.read_bytes()
    assert hashlib.sha256(source).hexdigest() == expected[revision]
    module = types.ModuleType('_watermark_legacy_' + revision)
    exec(compile(source, str(fixture), 'exec'), module.__dict__)
    return module.StateStore(database)


class WatermarkSafetyTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = replace(test_watcher.WatcherTests().config(self.root),
                              workspaces_dir=self.root / 'workspace')
        self.path = self.root / '123e4567-e89b-42d3-a456-426614174000.jsonl'
        self.path.write_text('')
        self.info = {'id': 's-live', 'active': True, 'serviceState': 'active', 'claude': {
            'sessionId': self.path.stem, 'transcript': str(self.path), 'status': 'busy'}}
        self.bot = test_watcher.FakeBot()
        self.app = SimpleNamespace(bot=self.bot)
        self.now = round(time.time(), 6)
        self.bridge = self.make_bridge()

    def make_bridge(self):
        bridge = Bridge(self.config)
        self.addCleanup(bridge.state.close)
        bridge.state.set_owner_chat(100)
        bridge.state.set_active_session('s-live')
        bridge.starling = test_watcher.FakeStarling([self.info])
        return bridge

    def row(self, text, stamp, identity=None):
        return {'type': 'assistant', 'uuid': identity or text[:30], 'sessionId': self.path.stem,
                'timestamp': iso(stamp), 'message': {'id': identity or text[:30],
                'content': [{'type': 'text', 'text': text}]}}

    def append_rows(self, *rows):
        with self.path.open('a') as stream:
            for row in rows:
                stream.write(json.dumps(row) + '\n')

    async def tick(self, sessions=None):
        await self.bridge._watch_once(self.app, [self.info] if sessions is None else sessions)

    def pending_cursor(self):
        self.bridge.state.save_cursor('s-live', claude_session_id=self.info['claude']['sessionId'],
            transcript_path=str(self.path), byte_offset=self.path.stat().st_size,
            last_status='busy', pending=True)

    async def test_multi_megabyte_truncation_and_replacement_never_replay_prefix(self):
        self.append_rows(*(self.row('OLD ' + str(i) + 'x' * 16384, self.now - 3600 + i, str(i))
                           for i in range(200)))
        self.assertGreater(self.path.stat().st_size, 3 * 1024 * 1024)
        original = self.path.read_bytes()
        await self.tick()
        for replacement in (original[:original.index(b'\n') + 1], original):
            self.path.write_bytes(replacement)
            await self.tick()
            self.assertEqual(self.bot.messages, [], 'generation reset must baseline EOF')
        self.append_rows(self.row('FRESH after replacement', self.now - 1))
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'FRESH after replacement')])

    async def test_watermark_blocks_old_records_but_admits_unseen_equal_timestamp(self):
        self.append_rows(self.row('baseline', self.now - 30))
        await self.tick()
        self.append_rows(self.row('old appended', self.now - 31),
                         self.row('equal appended', self.now - 30),
                         self.row('fresh', self.now - 20))
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'equal appended'), (100, 'fresh')])
        self.append_rows(self.row('late old after delivered', self.now - 21),
                         self.row('fresh', self.now - 20))
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'equal appended'), (100, 'fresh')])

    async def test_restart_with_per_pass_deferrals_preserves_fresh_queue_exactly_once(self):
        clock = OutgoingClock().start(self)
        await self.tick()
        for index in range(30):
            self.append_rows(self.row(f'fresh reply {index}', self.now - 30 + index))
        await self.tick()
        queued = [item['id'] for item in self.bridge.state.deliveries()]
        self.assertEqual(len(queued), 22)
        self.bridge = self.make_bridge()
        self.assertEqual([item['id'] for item in self.bridge.state.deliveries()], queued)
        for _ in range(3):
            await self.tick()
        texts = [text for _, text in self.bot.messages if text.startswith('fresh reply')]
        self.assertEqual(texts, [f'fresh reply {index}' for index in range(30)])
        self.assertEqual(clock.delays, [1.0] * 29)
        self.assertEqual(self.bridge.state.get_setting('delivery_paused') or '0', '0')
        self.assertEqual(self.bridge.state.deliveries(), [])

    async def test_path_change_cancels_queue_but_same_path_uuid_change_preserves_it(self):
        for change in ('path', 'uuid'):
            with self.subTest(change=change):
                await self.tick()
                self.bridge.state.set_setting('delivery_paused', '1')
                queued_row = self.row('OLD GENERATION ' + change, self.now - 5)
                # The path-only case leaves the live UUID independent of the filename.
                queued_row['sessionId'] = self.info['claude']['sessionId']
                self.append_rows(queued_row)
                await self.tick()
                old_ids = [item['id'] for item in self.bridge.state.deliveries()]
                self.assertTrue(old_ids)
                self.info = dict(self.info, claude=dict(self.info['claude']))
                if change == 'path':
                    self.path = self.root / '123e4567-e89b-42d3-a456-426614174001.jsonl'
                    self.path.write_text('')
                    self.info['claude']['transcript'] = str(self.path)
                else:
                    self.info['claude']['sessionId'] = str(uuid.uuid4())
                await self.tick()
                self.bridge.state.set_setting('delivery_paused', '0')
                await self.tick()
                expected = 'cancelled' if change == 'path' else 'sent'
                self.assertTrue(all(self.bridge.state.delivery(item)['status'] == expected for item in old_ids))
                # Admission owns delivery on this path even when Claude rotates its UUID.
                self.assertEqual(self.bot.messages, [] if change == 'path' else
                                 [(100, 'OLD GENERATION uuid')])

    async def test_stop_timestamp_fence_and_ten_minute_age_preserve_new_pending_turn(self):
        self.append_rows(self.row('baseline answer', self.now - 30))
        await self.tick()
        for stamp in (self.now - 601, self.now - 30, self.now - 31):
            with self.subTest(stamp=stamp):
                self.pending_cursor()
                await self.bridge._handle_event(self.app, str(uuid.uuid4()), {
                    '_starling_id': 's-live', 'hook_event_name': 'Stop',
                    'session_id': self.info['claude']['sessionId'],
                    'transcript_path': str(self.path), '_created_at': stamp,
                    'timestamp': iso(stamp), 'last_assistant_message': 'STALE HOOK ANSWER',
                }, titles={})
                self.assertEqual(self.bot.messages, [])
                self.assertTrue(self.bridge.state.cursor('s-live')['pending'])

    def file_rows(self, source, stamp, *, result_stamp=None):
        return [
            {'type': 'assistant', 'uuid': 'file-origin', 'sessionId': self.path.stem,
             'timestamp': iso(stamp), 'cwd': str(source.parent), 'message': {'id': 'file-origin',
             'content': [{'type': 'tool_use', 'name': 'SendUserFile', 'id': 'file-tool',
                          'input': {'files': [str(source)]}}]}},
            {'type': 'user', 'sessionId': self.path.stem, 'timestamp': iso(stamp + 1 if result_stamp is None else result_stamp),
             'message': {'content': [{'type': 'tool_result', 'tool_use_id': 'file-tool'}]},
             'toolUseResult': {'attachments': [{'path': str(source), 'pathValidated': True}]}},
        ]

    async def test_unfinished_send_user_file_survives_short_restart_until_result(self):
        await self.tick()
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'report.txt'
        source.write_text('fresh report')
        origin, result = self.file_rows(source, self.now - 5)
        self.append_rows(origin)
        await self.tick()
        self.assertEqual(self.bot.messages, [])
        self.bridge = self.make_bridge()
        await self.tick()
        self.append_rows(result)
        await self.tick()
        await self.tick()
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn('document:report.txt:', self.bot.messages[0][1])

    async def test_unknown_after_restart_has_one_retry_skip_notice_and_unblocks(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('ambiguous response', self.now - 5), self.row('next answer', self.now - 4))
        await self.tick()
        item = self.bridge.state.deliveries()[0]
        item['payload']['parts'][0]['status'] = 'sending'
        self.bridge.state.update_delivery(item['id'], payload=item['payload'])
        self.bridge.state.set_setting('delivery_paused', '0')
        self.bridge = self.make_bridge()
        await self.tick()
        await self.tick()
        # The uncertain answer gets a card; the answer queued after it is not held back.
        self.assertEqual(len(self.bot.messages), 2)
        self.assertIn((100, 'next answer'), self.bot.messages)
        markup = self.bot.reply_markups[0]
        callbacks = [button.callback_data for row in markup.inline_keyboard for button in row]
        self.assertIn('delivery:' + item['id'], callbacks)
        self.assertIn('delivery-skip:' + item['id'], callbacks)
        update = SimpleNamespace(effective_chat=SimpleNamespace(id=100, type='private'),
            effective_user=SimpleNamespace(id=1), effective_message=SimpleNamespace(),
            callback_query=SimpleNamespace(data='delivery-skip:' + item['id'], answer=AsyncMock(),
                                           edit_message_reply_markup=AsyncMock()))
        await self.bridge.callback(update, None)
        await self.tick()
        self.assertEqual([text for _, text in self.bot.messages if text == 'next answer'], ['next answer'])
        self.assertNotIn((100, 'ambiguous response'), self.bot.messages)

    async def test_single_empty_registry_poll_suspends_without_cancelling_queue(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('fresh held answer', self.now - 5))
        await self.tick()
        ids = [item['id'] for item in self.bridge.state.deliveries()]
        self.bridge.state.set_setting('delivery_paused', '0')
        self.bridge.starling = test_watcher.FakeStarling([])
        sessions = await self.bridge._refresh_live_owners()
        await self.bridge._watch_once(self.app, sessions)
        await self.bridge._process_outbox(self.app, sessions)
        self.assertEqual([item['id'] for item in self.bridge.state.deliveries()], ids)
        self.assertEqual(self.bot.messages, [])
        self.bridge.starling = test_watcher.FakeStarling([self.info])
        sessions = await self.bridge._refresh_live_owners()
        await self.bridge._watch_once(self.app, sessions)
        self.assertEqual(self.bot.messages, [(100, 'fresh held answer')])

    async def test_two_independent_empty_registry_polls_confirm_inactive_queue(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('stopped queue', self.now - 5))
        await self.tick()
        self.bridge.starling = test_watcher.FakeStarling([])
        await self.bridge._refresh_live_owners()
        self.assertEqual(len(self.bridge.state.deliveries()), 1)
        await self.bridge._refresh_live_owners()
        self.assertEqual(self.bridge.state.deliveries(), [])

    async def test_interactive_hooks_deliver_when_registry_empty_or_unavailable(self):
        for failure in (False, True):
            for kind in ('PermissionRequest', 'AskUserQuestion', 'Elicitation'):
                with self.subTest(failure=failure, kind=kind):
                    self.bridge.live_owners = None
                    self.bridge.starling = SimpleNamespace(list_sessions=AsyncMock(
                        side_effect=OSError('registry down') if failure else None, return_value=[]))
                    event = {'_starling_id': 's-unlisted', '_created_at': time.time(),
                             'hook_event_name': kind, 'tool_name': 'Bash',
                             'tool_input': {'command': 'pwd'}, 'message': 'choose'}
                    if kind == 'AskUserQuestion':
                        event.update(hook_event_name='PreToolUse', tool_name='AskUserQuestion',
                            tool_input={'questions': [{'question': 'Which?', 'header': 'Pick',
                            'options': [{'label': 'A', 'description': 'first'},
                                        {'label': 'B', 'description': 'second'}], 'multiSelect': False}]})
                    count = len(self.bot.messages)
                    self.bridge._stage_tmux_question = lambda payload: None
                    await self.bridge._handle_event(self.app, str(uuid.uuid4()), event, titles={})
                    self.assertEqual(len(self.bot.messages), count + 1)
                    self.assertIsNotNone(self.bot.reply_markups[-1])

    async def test_actual_watch_pass_handles_permission_when_registry_fails_or_empty(self):
        for failure in (True, False):
            with self.subTest(failure=failure):
                event_id = str(uuid.uuid4())
                (self.config.events_dir / (event_id + '.json')).write_text(json.dumps({
                    '_bridge_event_id': event_id, '_starling_id': 's-live', '_created_at': time.time(),
                    'hook_event_name': 'PermissionRequest', 'tool_name': 'Bash',
                    'tool_input': {'command': 'pwd'},
                }))
                self.bridge.starling = SimpleNamespace(list_sessions=AsyncMock(
                    side_effect=OSError('offline') if failure else None, return_value=[]))
                self.bridge._watch_hook_drift = AsyncMock()
                self.bridge._watch_tui_gates = AsyncMock()
                self.bridge._ensure_question_popups = AsyncMock()
                before = len(self.bot.messages)
                # Permission cards run in their own loop beside the session
                # pass (they must not wait behind paced replies): let both
                # loops take a turn before stopping the watcher.
                real_sleep, sleeps = asyncio.sleep, [0]

                async def stop_after_a_few(*_args, **_kwargs):
                    sleeps[0] += 1
                    if sleeps[0] > 3:
                        raise asyncio.CancelledError
                    await real_sleep(0)

                with patch('starling.bot.asyncio.sleep', side_effect=stop_after_a_few):
                    with self.assertRaises(asyncio.CancelledError):
                        await self.bridge.watch(self.app)
                permissions = [text for _, text in self.bot.messages[before:] if 'требуется решение' in text]
                self.assertEqual(len(permissions), 1)
                self.assertTrue(any(self.bot.reply_markups[before:]))

    async def test_one_pass_budget_reset_across_watch_and_outbox_phases(self):
        class ClearCounter(defaultdict):
            clears = 0
            def clear(self):
                self.clears += 1
                super().clear()
        counter = ClearCounter(int)
        self.bridge.pass_sends = counter
        self.bridge._watch_hook_drift = AsyncMock()
        self.bridge._watch_tui_gates = AsyncMock()
        self.bridge._ensure_question_popups = AsyncMock()
        with patch('starling.bot.asyncio.sleep', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.bridge.watch(self.app)
        self.assertEqual(counter.clears, 1)

    async def test_databases_created_by_real_historical_code_do_not_replay_shared_history(self):
        for revision in ('cf06648', 'de84879'):
            with self.subTest(revision=revision):
                database = self.root / revision / 'state.sqlite3'
                legacy = historical_state(revision, database)
                path = self.root / revision / self.path.name
                rows = [self.row('OLD HISTORY ' + str(i) + 'x' * 16384,
                                 self.now - 3600 + i, str(i)) for i in range(200)]
                path.write_text(''.join(json.dumps(row) + '\n' for row in rows))
                legacy.set_owner_chat(100)
                for index in range(40):
                    legacy.save_cursor(f's-stopped-{index}', claude_session_id=path.stem,
                        transcript_path=str(path), byte_offset=0, last_status='stopped', pending=True)
                legacy.save_live_cursor('s-live', claude_session_id=path.stem,
                                        transcript_path=str(path), byte_offset=0)
                if hasattr(legacy, 'enqueue_delivery'):
                    for index, age in enumerate((3600, 30, 1)):
                        with patch('time.time', return_value=self.now - age):
                            legacy.enqueue_delivery('s-live' if index % 2 else 's-stopped-0',
                                'old:' + str(index), {'parts': [{'kind': 'plain', 'text': 'LEGACY QUEUED',
                                                               'status': 'pending'}]})
                legacy.close()
                config = replace(self.config, data_dir=database.parent)
                self.assertEqual(config.state_db, database)
                bridge = Bridge(config)
                self.addCleanup(bridge.state.close)
                info = dict(self.info, claude=dict(self.info['claude'], transcript=str(path), sessionId=path.stem))
                bridge.starling = test_watcher.FakeStarling([info])
                for _ in range(3):
                    await bridge._watch_once(self.app, [info])
                self.assertEqual(self.bot.messages, [])
                self.assertEqual(bridge.state.deliveries(), [])
                self.assertTrue(all(not c['pending'] for sid, c in bridge.state.cursors().items()
                                    if sid.startswith('s-stopped')))

    async def test_partially_sent_long_answer_and_queued_file_survive_process_restart(self):
        await self.tick()
        self.bot._post = None  # Plain transport splits a single source into many parts.
        text = '\n'.join(f'PART {index}: ' + chr(65 + index) * 3500 for index in range(12))
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'after-long-answer.txt'
        source.write_text('fresh file')
        self.append_rows(self.row(text, self.now - 10), *self.file_rows(source, self.now - 5))
        await self.tick()
        delivered_before_restart = list(self.bot.messages)
        self.assertEqual(len(delivered_before_restart), 8)
        self.assertTrue(self.bridge.state.deliveries())
        self.bridge = self.make_bridge()
        for _ in range(3):
            await self.tick()
        self.assertEqual(self.bot.messages[:8], delivered_before_restart)
        plain = [value for _, value in self.bot.messages if not value.startswith('document:')]
        self.assertEqual(''.join(value.replace('\n', '') for value in plain), text.replace('\n', ''))
        self.assertEqual(sum('document:after-long-answer.txt:' in value for _, value in self.bot.messages), 1)
        self.assertEqual(self.bridge.state.deliveries(), [])

    async def test_old_tool_result_does_not_release_fresh_file(self):
        self.append_rows(self.row('baseline', self.now - 30))
        await self.tick()
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'report.txt'
        source.write_text('should remain withheld')
        origin, result = self.file_rows(source, self.now - 10)
        result['timestamp'] = iso(self.now - 30)
        self.append_rows(origin, result)
        await self.tick()
        self.assertEqual(self.bot.messages, [])

    async def test_watermark_never_decreases_and_follows_resolved_path(self):
        self.append_rows(self.row('baseline', self.now - 30))
        await self.tick()
        key = ('s-live', str(self.path), self.path.stem)
        initial = self.bridge.state.transcript_watermark(*key)
        self.assertEqual(initial, self.now - 30)
        self.bridge.state.advance_transcript_watermark(*key, self.now - 40)
        self.assertEqual(self.bridge.state.transcript_watermark(*key), initial)
        alias = self.root / 'alias.jsonl'
        alias.symlink_to(self.path)
        self.assertEqual(self.bridge.state.transcript_watermark('s-other', str(alias), self.path.stem), initial)
        self.path.write_text(json.dumps(self.row('older replacement', self.now - 100)) + '\n')
        await self.tick()
        self.assertEqual(self.bridge.state.transcript_watermark(*key), initial)

    async def test_stale_unknown_skip_callback_cannot_release_old_generation(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('old pending', self.now - 5))
        await self.tick()
        item = self.bridge.state.deliveries()[0]
        item['payload']['parts'][0]['status'] = 'unknown'
        self.bridge.state.update_delivery(item['id'], payload=item['payload'], status='unknown')
        # A foreign path revokes ownership; UUID rotation on the same path now
        # preserves admitted output, including an unknown send awaiting a choice.
        foreign_path = self.root / (str(uuid.uuid4()) + '.jsonl')
        foreign_path.write_text('')
        self.info = dict(self.info, claude=dict(self.info['claude'],
                         sessionId=foreign_path.stem, transcript=str(foreign_path)))
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '0')
        for prefix in ('delivery:', 'delivery-skip:'):
            update = SimpleNamespace(effective_chat=SimpleNamespace(id=100, type='private'),
                effective_user=SimpleNamespace(id=1), effective_message=SimpleNamespace(),
                callback_query=SimpleNamespace(data=prefix + item['id'], answer=AsyncMock(),
                                               edit_message_reply_markup=AsyncMock()))
            await self.bridge.callback(update, None)
        await self.tick()
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bridge.state.delivery(item['id'])['status'], 'cancelled')

    async def test_historical_fresh_record_text_and_file_queues_resume_without_replaying_sent_parts(self):
        config = replace(self.config, data_dir=self.root / 'fresh-upgrade')
        legacy = historical_state('de84879', config.state_db)
        self.append_rows(*(self.row('HISTORY ' + str(i) + 'x' * 16384,
                                   self.now - 3600 + i, 'old-' + str(i)) for i in range(200)))
        baseline_offset = self.path.stat().st_size
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'legacy-report.txt'
        source.write_text('fresh legacy file')
        self.append_rows(self.row('already sent part\nstill pending part', self.now - 50, 'fresh-record'))
        text_offset = self.path.stat().st_size
        self.append_rows(self.row('fresh text helper', self.now - 40, 'fresh-text'),
                         *self.file_rows(source, self.now - 30))
        legacy.set_owner_chat(100)
        legacy.set_setting('active_session', 's-live')
        legacy.set_setting('delivery_paused', '1')
        legacy.save_live_cursor('s-live', claude_session_id=self.path.stem,
                                transcript_path=str(self.path), byte_offset=baseline_offset)
        for index in range(40):
            legacy.save_cursor('s-stopped-' + str(index), claude_session_id=self.path.stem,
                transcript_path=str(self.path), byte_offset=0, last_status='stopped', pending=True)
        old_id = legacy.enqueue_delivery('s-live', 'record:uuid:old-0:text:0', {'parts': [
            {'kind': 'plain', 'text': 'OLD QUEUED', 'status': 'pending'}]})
        record_id = legacy.enqueue_delivery('s-live', 'record:uuid:fresh-record:text:0', {'parts': [
            {'kind': 'plain', 'text': 'already sent part', 'status': 'sent', 'message_id': 1},
            {'kind': 'plain', 'text': 'still pending part', 'status': 'pending'}]})
        text_cursor = {'claude_session_id': self.path.stem, 'transcript_path': str(self.path),
                       'byte_offset': text_offset, 'last_status': 'busy', 'pending': True}
        legacy.save_cursor('s-live', **text_cursor)
        text_key = 'text:' + hashlib.sha256(json.dumps([text_cursor, 'fresh text helper'], sort_keys=True).encode()).hexdigest()
        text_id = legacy.enqueue_delivery('s-live', text_key, {'parts': [
            {'kind': 'plain', 'text': 'fresh text helper', 'status': 'pending'}]})
        staged = config.outbox_dir / 'files' / source.name
        staged.parent.mkdir(parents=True)
        staged.write_bytes(source.read_bytes())
        native_id = str(uuid.uuid5(uuid.NAMESPACE_URL, f'{FILE_NAMESPACE}:s-live:file-tool:0'))
        file_id = legacy.enqueue_delivery('s-live', 'file:' + native_id, {'parts': [
            {'kind': 'file', 'path': str(staged), 'filename': source.name,
             'caption': 'fresh legacy file', 'status': 'pending'}]})
        legacy.close()
        self.bot.messages.append((100, 'already sent part'))
        bridge = Bridge(config)
        self.addCleanup(bridge.state.close)
        bridge.starling = test_watcher.FakeStarling([self.info])
        await bridge._watch_once(self.app, [self.info])
        self.assertEqual(self.bot.messages, [(100, 'already sent part')])
        self.assertEqual(bridge.state.delivery(old_id)['status'], 'cancelled')
        for identity in (record_id, text_id, file_id):
            self.assertEqual(bridge.state.delivery(identity)['status'], 'pending')
        bridge.state.set_setting('delivery_paused', '0')
        for _ in range(3):
            await bridge._watch_once(self.app, [self.info])
        values = [text for _, text in self.bot.messages]
        self.assertEqual(values.count('already sent part'), 1)
        self.assertEqual(values.count('still pending part'), 1)
        self.assertEqual(values.count('fresh text helper'), 1)
        self.assertEqual(sum('document:legacy-report.txt:' in text for text in values), 1)
        self.assertEqual(len(values), 4)
        self.assertEqual(bridge.state.deliveries(), [])

    async def test_successful_tool_result_settles_only_assistant_origin_timestamp(self):
        await self.tick()
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'completed.txt'
        source.write_text('completed report')
        origin, result = self.file_rows(source, self.now - 5)
        self.append_rows(origin, result)
        await self.tick()
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bridge.state.transcript_watermark('s-live', str(self.path), self.path.stem),
                         self.now - 5)
        self.append_rows(self.row('between origin and result', self.now - 4.5),
                         self.row('equal to result', self.now - 4))
        await self.tick()
        self.assertEqual([text for _, text in self.bot.messages[1:]],
                         ['between origin and result', 'equal to result'])
        self.append_rows(origin, result)
        await self.tick()
        self.assertEqual(len(self.bot.messages), 3, 'the acknowledged file cannot repeat')

    async def test_receipt_saved_before_watermark_crash_is_repaired_on_restart(self):
        await self.tick()
        stamp = self.now - 5
        self.append_rows(self.row('durably delivered', stamp))
        settle = self.bridge._settle_watermark
        def crash_after_receipt(session_id, source):
            if any(item['status'] == 'sent' for item in self.bridge.state.deliveries(pending_only=False)):
                raise RuntimeError('process died after receipt')
            return settle(session_id, source)
        with patch.object(self.bridge, '_settle_watermark', side_effect=crash_after_receipt):
            await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'durably delivered')])
        self.assertEqual(self.bridge.state.deliveries(), [])
        self.bridge = self.make_bridge()
        await self.tick()
        self.assertEqual(self.bridge.state.transcript_watermark('s-live', str(self.path), self.path.stem), stamp)
        self.append_rows(self.row('different uuid same consumed timestamp', stamp, 'new-after-crash'),
                         self.row('durably delivered', stamp))
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'durably delivered'),
                         (100, 'different uuid same consumed timestamp')])
        self.append_rows(self.row('different uuid same consumed timestamp', stamp, 'new-after-crash'))
        await self.tick()
        self.assertEqual(len(self.bot.messages), 2)

    async def test_actual_failed_registry_pass_keeps_existing_queue_for_recovery(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('waiting through registry outage', self.now - 5))
        await self.tick()
        pending_ids = [item['id'] for item in self.bridge.state.deliveries()]
        self.bridge.starling = SimpleNamespace(list_sessions=AsyncMock(side_effect=OSError('offline')))
        self.bridge._watch_hook_drift = AsyncMock()
        self.bridge._watch_tui_gates = AsyncMock()
        self.bridge._ensure_question_popups = AsyncMock()
        with patch('starling.bot.asyncio.sleep', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.bridge.watch(self.app)
        self.assertEqual([item['id'] for item in self.bridge.state.deliveries()], pending_ids)
        self.bridge.starling = test_watcher.FakeStarling([self.info])
        self.bridge.state.set_setting('delivery_paused', '0')
        await self.bridge._refresh_live_owners()
        await self.tick()
        await self.tick()
        self.assertEqual([text for _, text in self.bot.messages if text == 'waiting through registry outage'],
                         ['waiting through registry outage'])

    async def test_first_empty_poll_preserves_persisted_queue_even_without_any_cursor(self):
        source = {'transcript_path': str(self.path.resolve()), 'claude_session_id': self.path.stem,
                  'timestamp': self.now - 5}
        identity = self.bridge.state.enqueue_delivery('s-live', 'record:unobserved', {
            'source': source, 'parts': [{'kind': 'plain', 'text': 'pending without cursor', 'status': 'pending'}]})
        self.assertEqual(self.bridge.state.cursors(), {})
        self.bridge = self.make_bridge()
        self.bridge.starling = test_watcher.FakeStarling([])
        await self.bridge._refresh_live_owners()
        self.assertEqual(self.bridge.state.delivery(identity)['status'], 'pending')
        await self.bridge._refresh_live_owners()
        self.assertEqual(self.bridge.state.delivery(identity)['status'], 'cancelled')

    async def test_abrupt_nonempty_registry_shrink_needs_two_real_polls(self):
        others = [{'id': 's-other-' + str(index), 'active': True, 'serviceState': 'active'} for index in range(9)]
        all_sessions = [self.info, *others]
        self.bridge.starling = test_watcher.FakeStarling(all_sessions)
        await self.bridge._refresh_live_owners()
        await self.bridge._watch_once(self.app, all_sessions)
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('queue during registry shrink', self.now - 5))
        await self.bridge._watch_once(self.app, all_sessions)
        ids = [item['id'] for item in self.bridge.state.deliveries()]
        self.assertEqual(len(ids), 1)
        self.bridge.starling = test_watcher.FakeStarling(others[:1])
        sessions = await self.bridge._refresh_live_owners()
        await self.bridge._watch_once(self.app, sessions)
        await self.bridge._process_outbox(self.app, sessions)
        self.assertEqual([item['id'] for item in self.bridge.state.deliveries()], ids)
        await self.bridge._refresh_live_owners()
        self.assertEqual(self.bridge.state.deliveries(), [])

    async def test_historical_text_key_disambiguates_repeated_old_and_fresh_answers(self):
        config = replace(self.config, data_dir=self.root / 'repeat-upgrade')
        legacy = historical_state('de84879', config.state_db)
        answer = 'Repeated answer'
        self.append_rows(self.row(answer, self.now - 3600, 'old-repeat'))
        offset = self.path.stat().st_size
        self.append_rows(self.row(answer, self.now - 1, 'fresh-repeat'))
        legacy.set_owner_chat(100)
        legacy.set_setting('active_session', 's-live')
        cursor = {'claude_session_id': self.path.stem, 'transcript_path': str(self.path),
                  'byte_offset': offset, 'last_status': 'busy', 'pending': True}
        legacy.save_cursor('s-live', **cursor)
        legacy.save_live_cursor('s-live', claude_session_id=self.path.stem,
                                transcript_path=str(self.path), byte_offset=offset)
        key = 'text:' + hashlib.sha256(json.dumps([cursor, answer], sort_keys=True).encode()).hexdigest()
        with patch('time.time', return_value=self.now - 0.5):
            item_id = legacy.enqueue_delivery('s-live', key, {'parts': [
                {'kind': 'plain', 'text': answer, 'status': 'pending'}]})
        legacy.close()
        bridge = Bridge(config)
        self.addCleanup(bridge.state.close)
        bridge.starling = test_watcher.FakeStarling([self.info])
        for _ in range(3):
            await bridge._watch_once(self.app, [self.info])
        self.assertEqual(self.bot.messages, [(100, answer)])
        self.assertEqual(bridge.state.delivery(item_id)['status'], 'sent')
        self.assertEqual(bridge.state.deliveries(), [])

    async def test_historical_external_file_queue_uses_manifest_time_without_transcript_record(self):
        config = replace(self.config, data_dir=self.root / 'external-upgrade')
        legacy = historical_state('de84879', config.state_db)
        self.append_rows(self.row('old baseline', self.now - 3600))
        legacy.set_owner_chat(100)
        legacy.set_setting('active_session', 's-live')
        legacy.save_live_cursor('s-live', claude_session_id=self.path.stem,
            transcript_path=str(self.path), byte_offset=self.path.stat().st_size)
        items = {}
        for name, stamp in (('old', self.now - 3601), ('fresh', self.now - 5)):
            event_id = str(uuid.uuid4())
            staged = config.outbox_dir / 'files' / (name + '.txt')
            staged.parent.mkdir(parents=True, exist_ok=True)
            staged.write_text(name + ' external file')
            event_path = config.outbox_dir / 'pending' / (event_id + '.json')
            event_path.parent.mkdir(parents=True, exist_ok=True)
            event_path.write_text(json.dumps({'id': event_id, 'session_id': 's-live',
                'path': str(staged), 'filename': staged.name, 'caption': name, 'created_at': stamp}))
            with patch('time.time', return_value=stamp):
                items[name] = legacy.enqueue_delivery('s-live', 'file:' + event_id, {
                    'event_id': event_id, 'event_path': str(event_path), 'parts': [
                    {'kind': 'file', 'path': str(staged), 'filename': staged.name,
                     'caption': name, 'status': 'pending'}]})
        legacy.close()
        bridge = Bridge(config)
        self.addCleanup(bridge.state.close)
        bridge.starling = test_watcher.FakeStarling([self.info])
        for _ in range(3):
            await bridge._watch_once(self.app, [self.info])
            await bridge._process_outbox(self.app, [self.info])
        self.assertEqual(self.bot.messages, [(100, 'document:fresh.txt:fresh')])
        self.assertEqual(bridge.state.delivery(items['old'])['status'], 'cancelled')
        self.assertEqual(bridge.state.delivery(items['fresh'])['status'], 'sent')
