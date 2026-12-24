"""Lossless transcript fencing: regressions for review task-631b1002."""
import hashlib
import json
import time
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.transcript import read_assistant_records
import test_watermark_safety as fixtures
from test_flood_safety import OutgoingClock


class WatermarkRevisionTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.WatermarkSafetyTests.setUp
    make_bridge = fixtures.WatermarkSafetyTests.make_bridge
    row = fixtures.WatermarkSafetyTests.row
    append_rows = fixtures.WatermarkSafetyTests.append_rows
    tick = fixtures.WatermarkSafetyTests.tick
    pending_cursor = fixtures.WatermarkSafetyTests.pending_cursor
    file_rows = fixtures.WatermarkSafetyTests.file_rows

    def stop(self, text, *, created=None, **extra):
        return {'_kzc_id': 's-live', 'hook_event_name': 'Stop',
                'session_id': self.path.stem, 'transcript_path': str(self.path),
                '_created_at': self.now if created is None else created,
                'last_assistant_message': text, **extra}

    def update(self):
        message = SimpleNamespace(message_id=42, reply_text=AsyncMock(), get_bot=lambda: self.bot)
        return SimpleNamespace(effective_message=message,
                               effective_chat=SimpleNamespace(id=100, type='private'),
                               effective_user=SimpleNamespace(id=1), callback_query=None)

    def watermark(self):
        return self.bridge.state.transcript_watermark('s-live', str(self.path), self.path.stem)

    def delivery_status(self, source_key):
        return next((item['status'] for item in self.bridge.state.deliveries('s-live', pending_only=False)
                     if item['source_key'] == source_key), None)

    async def test_future_system_timestamp_cannot_hide_next_answer(self):
        await self.tick()
        self.append_rows({'type': 'system', 'timestamp': 9999999999,
                          'message': {'content': 'service bookkeeping'}})
        with self.assertLogs('starling.transcript', level='WARNING') as logged:
            await self.tick()
        self.assertTrue(any('future' in line.lower() for line in logged.output))
        self.append_rows(self.row('answer after bookkeeping', self.now - 1))
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'answer after bookkeeping')])
        self.assertLessEqual(self.watermark(), time.time() + 120)

    async def test_service_and_sidechain_records_near_now_never_advance_watermark(self):
        # First-observation baselines and later incremental scans must agree.
        self.append_rows({'type': 'system', 'timestamp': self.now + 60,
                          'message': {'content': 'baseline bookkeeping'}})
        await self.tick()
        self.append_rows(self.row('first ordinary answer', self.now - 3))
        await self.tick()
        sidechain = self.row('sidechain text', self.now + 60)
        sidechain['isSidechain'] = True
        self.append_rows(sidechain, {'type': 'system', 'timestamp': self.now + 60,
                                     'message': {'content': 'later bookkeeping'}})
        await self.tick()
        self.append_rows(self.row('second ordinary answer', self.now - 2))
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'first ordinary answer'),
                                            (100, 'second ordinary answer')])

    async def test_upgrade_repairs_future_poisoned_watermark_without_replaying_history(self):
        self.append_rows(self.row('old baseline history', self.now - 30))
        await self.tick()
        # Reproduce the persisted cc4eafd schema, bypassing the new input guard.
        with self.bridge.state._db:
            self.bridge.state._db.execute('UPDATE transcript_watermarks SET timestamp=?', (9999999999,))
            self.bridge.state._db.execute('UPDATE session_watermarks SET timestamp=?', (9999999999,))
        key = 'observed_timestamp:' + hashlib.sha256(
            json.dumps([str(self.path.resolve()), self.path.stem]).encode()).hexdigest()
        self.bridge.state.set_setting(key, '9999999999')
        self.bridge = self.make_bridge()
        await self.tick()
        self.assertEqual(self.bot.messages, [])
        self.append_rows(self.row('ordinary answer after upgrade', self.now - 1))
        await self.tick()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'ordinary answer after upgrade')])
        self.assertLessEqual(self.watermark(), time.time() + 120)

    async def test_same_timestamp_parts_across_polls_restart_and_duplicate(self):
        await self.tick()
        stamp = self.now - 2
        for index in range(4):
            self.append_rows(self.row(f'answer part {index}', stamp))
            await self.tick()
            self.append_rows(self.row(f'answer part {index}', stamp))
            await self.tick()
            if index == 1:
                self.bridge = self.make_bridge()
                await self.tick()
        self.assertEqual(self.bot.messages, [(100, f'answer part {i}') for i in range(4)])
        self.assertEqual(self.watermark(), stamp)

    async def test_equal_timestamp_without_uuid_uses_distinct_byte_positions(self):
        await self.tick()
        row = self.row('repeated intentional part', self.now - 2)
        del row['uuid']
        for index in range(3):
            self.append_rows(row)
            await self.tick()
            await self.tick()
            if index == 1:
                self.bridge = self.make_bridge()
                await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'repeated intentional part')] * 3)

    async def test_uuidless_new_record_reusing_offset_after_truncation_is_delivered(self):
        await self.tick()
        first = self.row('same answer in separate turns', self.now - 5)
        del first['uuid']
        self.append_rows(first)
        await self.tick()
        self.path.write_text('')
        await self.tick()
        later = self.row('same answer in separate turns', self.now - 1)
        del later['uuid']
        self.append_rows(later)
        await self.tick()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'same answer in separate turns')] * 2)

    async def test_stop_waits_for_transcript_then_sends_answer_and_file_once(self):
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        event = self.stop('final answer')
        handled = await self.bridge._handle_event(self.app, 'early-stop', event, titles={})
        self.assertFalse(handled, 'Stop must give transcript writes a five-second grace period')
        self.assertEqual(self.bot.messages, [])
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'report.txt'
        source.write_text('report')
        self.append_rows(self.row('final answer', self.now - 0.5),
                         *self.file_rows(source, self.now - 0.4))
        await self.tick()
        await self.bridge._handle_event(self.app, 'early-stop', event, titles={})
        await self.tick()
        self.assertEqual(sum(text == 'final answer' for _, text in self.bot.messages), 1)
        self.assertEqual(sum(text.startswith('document:report.txt:') for _, text in self.bot.messages), 1)
        self.assertEqual(len(self.bot.messages), 2)

    async def test_delivered_record_owns_stop_reply_past_response_cursor(self):
        await self.tick()
        answer = 'delivered answer before Stop'
        identity = 'final-record'
        self.append_rows(self.row(answer, self.now - 0.5, identity))
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, answer)])

        # The response cursor can move past a record while its Stop is in flight.
        with patch('time.time', return_value=self.now):
            self.pending_cursor()
        event = self.stop(answer, _last_assistant_uuid=identity,
                          _transcript_size=self.path.stat().st_size)
        await self.bridge._handle_event(self.app, 'late-stop', event, titles={})
        with patch('time.time', return_value=self.now + 6):
            self.assertTrue(await self.bridge._handle_event(self.app, 'late-stop', event, titles={}))
        self.assertEqual(self.bot.messages, [(100, answer)])
        self.assertIsNone(self.delivery_status('hook:late-stop'))

    async def test_unknown_record_owns_stop_reply(self):
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        answer = 'answer with lost receipt'
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row(answer, self.now - 0.5, 'unknown-record'))
        await self.tick()
        item, = self.bridge.state.deliveries()
        item['payload']['parts'][0]['status'] = 'sending'
        self.bridge.state.update_delivery(item['id'], payload=item['payload'])
        self.bridge.state.set_setting('delivery_paused', '0')
        self.bridge = self.make_bridge()
        await self.tick()
        self.assertEqual(self.delivery_status('record:uuid:unknown-record:text:0'), 'unknown')
        with patch('time.time', return_value=self.now - 1):
            self.bridge.state.save_cursor('s-live', claude_session_id=self.path.stem,
                transcript_path=str(self.path), byte_offset=0, last_status='busy', pending=True)

        event = self.stop(answer, _last_assistant_uuid='unknown-record')
        self.assertTrue(await self.bridge._handle_event(self.app, 'unknown-stop', event, titles={}))
        self.assertIsNone(self.delivery_status('hook:unknown-stop'))
        self.assertNotIn((100, answer), self.bot.messages)

    async def test_stop_fallback_deduplicates_later_record_without_suppressing_file(self):
        await self.tick()
        floor = self.watermark()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        event = self.stop('fallback answer')
        await self.bridge._handle_event(self.app, 'fallback-stop', event, titles={})
        with patch('time.time', return_value=self.now + 6):
            await self.bridge._handle_event(self.app, 'fallback-stop', event, titles={})
        self.assertEqual(self.bot.messages, [(100, 'fallback answer')])
        self.assertEqual(self.delivery_status('hook:fallback-stop'), 'sent')
        self.assertEqual(self.watermark(), floor, 'hook delivery is not a transcript timestamp')
        self.config.workspaces_dir.mkdir()
        source = self.config.workspaces_dir / 'late-file.txt'
        source.write_text('same turn attachment')
        self.append_rows(self.row('fallback answer', self.now - 0.5),
                         *self.file_rows(source, self.now - 0.4))
        # Persisted fallback identity reconciliation must survive a process restart.
        self.bridge = self.make_bridge()
        await self.tick()
        await self.tick()
        self.assertEqual(sum(text == 'fallback answer' for _, text in self.bot.messages), 1)
        self.assertEqual(sum(text.startswith('document:late-file.txt:') for _, text in self.bot.messages), 1)
        self.assertEqual(len(self.bot.messages), 2)
        self.assertIsNone(self.delivery_status('record:uuid:fallback answer:text:0'))
        self.assertEqual(self.bridge.state.owned_reply_records('s-live', {'uuid:fallback answer:text:0'}),
                         {'uuid:fallback answer:text:0'})

    async def test_stop_fallback_only_sends_unowned_text_blocks(self):
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        row = self.row('first text block', self.now - 0.5, 'split-answer')
        row['message']['content'].extend([
            {'type': 'tool_use', 'name': 'SendUserFile', 'id': 'waiting-file',
             'input': {'files': ['/not-yet-confirmed.txt']}},
            {'type': 'text', 'text': 'last text block'},
        ])
        self.append_rows(row)
        parsed = read_assistant_records(self.path, 0, {}, pending_tools={})
        first = parsed.deferred_records[0]
        source = self.bridge._record_source('s-live', first, str(self.path), self.path.stem)
        self.bridge._enqueue_text('s-live', 'live', first.text, 'record:' + first.record_id, source=source)
        self.bridge.state.mark_record_seen('s-live', first.record_id)
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'first text block')])
        event = self.stop('first text block\n\nlast text block', _last_assistant_uuid='split-answer')
        self.assertFalse(await self.bridge._handle_event(self.app, 'split-stop', event, titles={}))
        with patch('time.time', return_value=self.now + 6):
            self.assertTrue(await self.bridge._handle_event(self.app, 'split-stop', event, titles={}))
        self.assertEqual(self.bot.messages, [(100, 'first text block'), (100, 'last text block')])

    async def test_partial_live_answer_does_not_suppress_missing_final_stop_text(self):
        await self.tick()
        with patch('time.time', return_value=self.now - 2):
            self.pending_cursor()
        self.append_rows(self.row('intermediate answer', self.now - 1))
        await self.tick()
        event = self.stop('final answer still unflushed')
        handled = await self.bridge._handle_event(self.app, 'partial-stop', event, titles={})
        self.assertFalse(handled)
        self.assertEqual(self.bot.messages, [(100, 'intermediate answer')])
        with patch('time.time', return_value=self.now + 6):
            await self.bridge._handle_event(self.app, 'partial-stop', event, titles={})
        self.assertEqual(self.bot.messages, [(100, 'intermediate answer'),
                                            (100, 'final answer still unflushed')])

    async def test_stop_crash_before_enqueue_cannot_forge_delivered_identity(self):
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        event = self.stop('answer after interrupted fallback')
        await self.bridge._handle_event(self.app, 'crashed-stop', event, titles={})
        # Stop answers go through the paced delivery queue: crash before enqueuing.
        with patch('time.time', return_value=self.now + 6), patch.object(
                self.bridge, '_enqueue_text', side_effect=RuntimeError('crash before enqueue')):
            with self.assertRaisesRegex(RuntimeError, 'crash before enqueue'):
                await self.bridge._handle_event(self.app, 'crashed-stop', event, titles={})
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bridge.state.deliveries(), [])
        self.append_rows(self.row('answer after interrupted fallback', self.now - 0.5))
        self.bridge = self.make_bridge()
        await self.tick()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'answer after interrupted fallback')])

    async def test_delayed_stop_from_previous_turn_keeps_current_request_pending(self):
        self.append_rows(self.row('previous answer', self.now - 30))
        await self.tick()
        with patch('time.time', return_value=self.now):
            self.pending_cursor()
        event = self.stop('obsolete answer', created=self.now - 1)
        await self.bridge._handle_event(self.app, 'delayed-stop', event, titles={})
        with patch('time.time', return_value=self.now + 6):
            await self.bridge._handle_event(self.app, 'delayed-stop', event, titles={})
        self.assertEqual(self.bot.messages, [])
        self.assertTrue(self.bridge.state.cursor('s-live')['pending'])

    async def test_stop_new_hook_time_but_old_prompt_boundary_is_rejected(self):
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'previous prompt'}})
        previous_end = self.path.stat().st_size
        await self.tick()
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'current prompt'}})
        with patch('time.time', return_value=self.now):
            self.pending_cursor()
        event = self.stop('obsolete response', created=self.now + 1,
                          _transcript_prompt_end=previous_end)
        await self.bridge._handle_event(self.app, 'old-prompt-stop', event, titles={})
        with patch('time.time', return_value=self.now + 7):
            await self.bridge._handle_event(self.app, 'old-prompt-stop', event, titles={})
        self.assertEqual(self.bot.messages, [])
        self.assertTrue(self.bridge.state.cursor('s-live')['pending'])

    async def test_unterminated_untimed_history_is_not_new_when_newline_arrives(self):
        old = self.row('unterminated untimed history', self.now)
        del old['timestamp']
        self.path.write_text(json.dumps(old))
        await self.tick()
        with self.path.open('a') as stream:
            stream.write('\n')
        fresh = self.row('fresh untimed after partial', self.now)
        del fresh['timestamp']
        self.append_rows(fresh)
        await self.tick()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'fresh untimed after partial')])

    async def test_timestamp_missing_old_bytes_blocked_new_bytes_survive_restart(self):
        old = self.row('untimed history', self.now)
        del old['timestamp']
        self.append_rows(old)
        await self.tick()
        self.assertEqual(self.bot.messages, [])
        fresh = self.row('untimed appended answer', self.now)
        del fresh['timestamp']
        self.append_rows(fresh)
        self.bridge = self.make_bridge()
        await self.tick()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'untimed appended answer')])

    async def test_fifty_answers_after_five_minutes_recover_without_loss_or_duplicates(self):
        OutgoingClock().start(self)
        with patch('time.time', return_value=self.now - 301):
            await self.tick()
        self.append_rows(*(self.row(f'recovered answer {i}', self.now - 300 + i * 6)
                           for i in range(50)))
        self.bridge = self.make_bridge()
        for _ in range(7):
            await self.tick()
        self.assertEqual(self.bridge.state.get_setting('delivery_paused') or '0', '0')
        self.assertEqual(len(self.bot.messages), 50)
        texts = [text for _, text in self.bot.messages if text.startswith('recovered answer')]
        self.assertEqual(texts, [f'recovered answer {i}' for i in range(50)])
        self.assertEqual(self.bridge.state.deliveries(), [])
        await self.tick()
        self.assertEqual([text for _, text in self.bot.messages if text.startswith('recovered answer')], texts)

    async def test_upgrade_from_previous_source_schema_preserves_queue_on_truncation(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('queued before upgrade', self.now - 10),
                         {'type': 'system', 'message': {'content': 'padding' * 1000}})
        await self.tick()
        item = self.bridge.state.deliveries()[0]
        # cc4eafd already persisted source metadata, but no admission flag or
        # record identity; migration must preserve its durable queue ownership.
        item['payload']['source'] = {key: value for key, value in item['payload']['source'].items()
            if key in {'transcript_path', 'claude_session_id', 'timestamp',
                       'timestamp_required', 'settled_timestamp'}}
        self.bridge.state.update_delivery(item['id'], payload=item['payload'])
        self.path.write_text(json.dumps(self.row('replacement baseline', self.now - 1)) + '\n')
        self.bridge = self.make_bridge()
        await self.tick()
        self.assertEqual([queued['id'] for queued in self.bridge.state.deliveries()], [item['id']])
        self.bridge.state.set_setting('delivery_paused', '0')
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'queued before upgrade')])

    async def test_truncation_preserves_unconfirmed_queue_in_current_generation(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('queued answer', self.now - 10),
                         {'type': 'system', 'message': {'content': 'padding' * 1000}})
        await self.tick()
        queued = [item['id'] for item in self.bridge.state.deliveries()]
        self.assertEqual(len(queued), 1)
        self.path.write_text(json.dumps(self.row('replacement baseline', self.now - 1)) + '\n')
        await self.tick()
        self.assertEqual([item['id'] for item in self.bridge.state.deliveries()], queued)
        self.bridge.state.set_setting('delivery_paused', '0')
        await self.tick()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'queued answer')])
