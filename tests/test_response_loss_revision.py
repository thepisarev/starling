"""Lossless admitted replies and files: regressions for review task-db9f0f3f."""
import asyncio
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import test_watermark_revision as fixtures
from test_flood_safety import OutgoingClock


class ResponseLossRevisionTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.WatermarkRevisionTests.setUp
    make_bridge = fixtures.WatermarkRevisionTests.make_bridge
    row = fixtures.WatermarkRevisionTests.row
    append_rows = fixtures.WatermarkRevisionTests.append_rows
    tick = fixtures.WatermarkRevisionTests.tick
    pending_cursor = fixtures.WatermarkRevisionTests.pending_cursor
    file_rows = fixtures.WatermarkRevisionTests.file_rows
    stop = fixtures.WatermarkRevisionTests.stop
    watermark = fixtures.WatermarkRevisionTests.watermark

    def source_file(self):
        self.config.workspaces_dir.mkdir(exist_ok=True)
        source = self.config.workspaces_dir / 'report.txt'
        source.write_text('legitimate attachment')
        return source

    def assert_file_once(self):
        self.assertEqual(sum(text.startswith('document:report.txt:')
                             for _, text in self.bot.messages), 1)

    async def test_equal_origin_and_result_at_live_watermark_deliver_once(self):
        stamp = self.now - 5
        self.append_rows(self.row('baseline', stamp))
        await self.tick()
        rows = self.file_rows(self.source_file(), stamp, result_stamp=stamp)
        self.append_rows(*rows)
        await self.tick()
        self.append_rows(*rows)
        await self.tick()
        self.bridge = self.make_bridge()
        await self.tick()
        self.assert_file_once()
        self.assertEqual(len(self.bot.messages), 1)

    async def test_equal_origin_and_result_at_stopped_watermark_deliver_once(self):
        stamp = self.now - 5
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'send my file'}})
        self.pending_cursor()
        self.bridge.state.advance_transcript_watermark('s-live', str(self.path), self.path.stem, stamp)
        self.append_rows(*self.file_rows(self.source_file(), stamp, result_stamp=stamp))
        await self.tick([])
        await self.tick([])
        self.assert_file_once()

    async def test_equal_timestamp_result_confirms_each_file_in_the_same_row(self):
        stamp = self.now - 5
        self.append_rows(self.row('baseline', stamp))
        await self.tick()
        source = self.source_file()
        second = source.with_name('second.txt')
        second.write_text('second legitimate attachment')
        origin, result = self.file_rows(source, stamp, result_stamp=stamp)
        origin['message']['content'].append({'type': 'tool_use', 'name': 'SendUserFile',
            'id': 'second-tool', 'input': {'files': [str(second)]}})
        result['message']['content'].append({'type': 'tool_result', 'tool_use_id': 'second-tool'})
        result['toolUseResult']['attachments'].append({'path': str(second), 'pathValidated': True})
        self.append_rows(origin, result)
        await self.tick()
        await self.tick()
        self.assert_file_once()
        self.assertEqual(sum(text.startswith('document:second.txt:') for _, text in self.bot.messages), 1)
        self.assertEqual(len(self.bot.messages), 2)

    async def test_admitted_file_survives_uuid_change_on_same_path_and_restart(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(*self.file_rows(self.source_file(), self.now - 5))
        await self.tick()
        queued = self.bridge.state.deliveries('s-live')
        self.assertEqual(len(queued), 1)
        self.assertTrue(queued[0]['payload']['source']['admitted'])
        self.info = dict(self.info, claude=dict(self.info['claude'],
                         sessionId='123e4567-e89b-42d3-a456-426614174001'))
        self.bridge = self.make_bridge()
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '0')
        await self.tick()
        await self.tick()
        self.assert_file_once()
        self.assertEqual(self.bridge.state.delivery(queued[0]['id'])['status'], 'sent')

    async def test_unknown_send_after_same_path_uuid_rotation_retains_owner_retry(self):
        await self.tick()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('answer awaiting owner retry', self.now - 5))
        await self.tick()
        item = self.bridge.state.deliveries('s-live')[0]
        item['payload']['parts'][0]['status'] = 'unknown'
        self.bridge.state.update_delivery(item['id'], payload=item['payload'], status='unknown')
        self.info = dict(self.info, claude=dict(self.info['claude'],
                         sessionId='123e4567-e89b-42d3-a456-426614174001'))
        await self.tick()
        self.assertEqual(self.bot.messages, [], 'unknown delivery must await an owner decision')
        self.assertEqual(self.bridge.state.delivery(item['id'])['status'], 'unknown')
        self.bridge.state.set_setting('delivery_paused', '0')
        update = SimpleNamespace(effective_chat=SimpleNamespace(id=100, type='private'),
            effective_user=SimpleNamespace(id=1), effective_message=SimpleNamespace(),
            callback_query=SimpleNamespace(data='delivery:' + item['id'], answer=AsyncMock(),
                                           edit_message_reply_markup=AsyncMock()))
        await self.bridge.callback(update, None)
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'answer awaiting owner retry')])
        self.assertEqual(self.bridge.state.delivery(item['id'])['status'], 'sent')

    async def test_shutdown_while_waiting_for_pacing_leaves_reply_pending(self):
        OutgoingClock().start(self)
        await self.tick()
        self.append_rows(self.row('first answer', self.now - 5),
                         self.row('second answer', self.now - 4))
        with patch('starling.bot._outgoing_sleep', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'first answer')])
        item, = self.bridge.state.deliveries('s-live')
        self.assertEqual(item['payload']['parts'][0]['status'], 'pending')
        self.bridge = self.make_bridge()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'first answer'), (100, 'second answer')])
        self.assertEqual(self.bridge.state.deliveries('s-live'), [])

    async def accepted_stop_then_new_prompt(self, restart):
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'prompt A'}})
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        event = self.stop('accepted answer A', _transcript_prompt_end=self.path.stat().st_size)
        self.assertFalse(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'next prompt B'}})
        with patch('time.time', return_value=self.now + 1):
            self.bridge.state.mark_pending('s-live')
        cursor_before = self.bridge.state.cursor('s-live')
        self.bridge._mark_live_coverage('s-live', self.path.stem, cursor_before['byte_offset'])
        coverage_before = self.bridge.state.get_setting('live_covered:s-live')
        if restart:
            self.bridge = self.make_bridge()
        with patch('time.time', return_value=self.now + 6):
            await self.bridge._handle_event(self.app, 'stop-A', event, titles={})
            await self.bridge._handle_event(self.app, 'stop-A', event, titles={})
        self.assertEqual(self.bot.messages, [(100, 'accepted answer A')])
        self.assertTrue(self.bridge.state.cursor('s-live')['pending'], 'A must not finish B')
        self.assertEqual(float(self.bridge.state.get_setting('pending_started_at:s-live')), self.now + 1)
        self.assertEqual(self.bridge.state.cursor('s-live'), cursor_before)
        self.assertEqual(self.bridge.state.get_setting('live_covered:s-live'), coverage_before)

    async def test_accepted_stop_survives_new_prompt_during_grace(self):
        await self.accepted_stop_then_new_prompt(restart=False)

    async def test_accepted_stop_survives_new_prompt_and_process_restart(self):
        await self.accepted_stop_then_new_prompt(restart=True)

    async def test_next_turn_identical_answer_does_not_consume_accepted_stop(self):
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'prompt A'}})
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        answer = 'same legitimate answer in both turns'
        event = self.stop(answer, _transcript_prompt_end=self.path.stat().st_size)
        self.assertFalse(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'prompt B'}})
        with patch('time.time', return_value=self.now + 1):
            self.bridge.state.mark_pending('s-live')
        self.append_rows(self.row(answer, self.now + 2, 'answer-B'))
        with patch('time.time', return_value=self.now + 3):
            await self.tick()
        self.assertEqual(self.bot.messages, [(100, answer)])
        with patch('time.time', return_value=self.now + 6):
            await self.bridge._handle_event(self.app, 'stop-A', event, titles={})
        self.assertEqual(self.bot.messages, [(100, answer), (100, answer)])
        self.assertTrue(self.bridge.state.cursor('s-live')['pending'])

    async def test_accepted_stop_delivers_when_uuid_rotation_baselines_its_late_row(self):
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'prompt A'}})
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        event = self.stop('answer A before UUID rotation',
                          _transcript_prompt_end=self.path.stat().st_size)
        self.assertFalse(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        self.append_rows(self.row('answer A before UUID rotation', self.now + 1, 'answer-A'))
        self.info = dict(self.info, claude=dict(self.info['claude'],
                         sessionId='123e4567-e89b-42d3-a456-426614174001'))
        self.bridge = self.make_bridge()
        with patch('time.time', return_value=self.now + 6):
            await self.tick()
            self.assertEqual(self.bot.messages, [], 'new UUID baselines the late row')
            await self.bridge._handle_event(self.app, 'stop-A', event, titles={})
            await self.bridge._handle_event(self.app, 'stop-A', event, titles={})
        self.assertEqual(self.bot.messages, [(100, 'answer A before UUID rotation')])

    async def test_recovery_accepts_text_at_allowed_future_clock_boundary(self):
        with patch('time.time', return_value=self.now):
            await self.tick()
            self.append_rows(self.row('clock-skewed answer', self.now + 120))
            self.bridge = self.make_bridge()
            await self.tick()
            await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'clock-skewed answer')])

    async def test_recovery_accepts_file_at_allowed_future_clock_boundary(self):
        with patch('time.time', return_value=self.now):
            await self.tick()
            self.append_rows(*self.file_rows(self.source_file(), self.now + 119,
                                             result_stamp=self.now + 120))
            self.bridge = self.make_bridge()
            await self.tick()
            await self.tick()
        self.assert_file_once()

    async def test_recovery_still_rejects_clock_skew_beyond_allowance(self):
        with patch('time.time', return_value=self.now):
            await self.tick()
            self.append_rows(self.row('too far in future', self.now + 121))
            self.bridge = self.make_bridge()
            await self.tick()
            self.append_rows(self.row('valid next answer', self.now + 1))
            await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'valid next answer')])

    async def test_saved_pending_origin_at_watermark_survives_long_restart(self):
        with patch('time.time', return_value=self.now):
            self.append_rows(self.row('baseline', self.now - 5))
            await self.tick()
            origin, result = self.file_rows(self.source_file(), self.now - 5,
                                            result_stamp=self.now + 701)
            self.append_rows(origin)
            await self.tick()
            pending = self.bridge.state.transcript_pending_tools('s-live', str(self.path), self.path.stem)
            self.assertTrue(pending.values, 'origin must already be durably parsed')
            self.assertEqual(self.watermark(), self.now - 5)
        self.append_rows(result)
        with patch('time.time', return_value=self.now + 702):
            self.bridge = self.make_bridge()
            await self.tick()
            await self.tick()
        self.assert_file_once()

    async def replacement_boundary(self, restart):
        stamp = self.now - 5
        self.append_rows(self.row('first baseline', stamp),
                         {'type': 'system', 'message': {'content': 'padding' * 1000}})
        await self.tick()
        skipped = self.row('replacement baseline', stamp)
        # Grow while replacing the prefix so the incremental fingerprint branch,
        # rather than the short-file response-cursor branch, must seed identities.
        self.path.write_text(json.dumps(skipped) + '\n' + json.dumps(
            {'type': 'system', 'message': {'content': 'replacement padding' * 1000}}) + '\n')
        if restart:
            self.bridge = self.make_bridge()
        await self.tick()
        self.assertEqual(self.bot.messages, [])
        self.append_rows(skipped, self.row('new boundary identity', stamp))
        await self.tick()
        await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'new boundary identity')])

    async def test_replacement_baseline_registers_equal_timestamp_identities(self):
        await self.replacement_boundary(restart=False)

    async def test_replacement_baseline_after_restart_registers_equal_timestamp_identities(self):
        await self.replacement_boundary(restart=True)
