"""Late rows, deferred files and empty Stops: review task-5e52f0c6."""
import json
import unittest
from unittest.mock import patch

from starling.transcript import AssistantRecordsRead, read_assistant_records, transcript_fingerprint
import test_response_loss_revision as fixtures
from test_flood_safety import OutgoingClock


class ResponseLossFollowupTests(unittest.IsolatedAsyncioTestCase):
    setUp = fixtures.ResponseLossRevisionTests.setUp
    make_bridge = fixtures.ResponseLossRevisionTests.make_bridge
    row = fixtures.ResponseLossRevisionTests.row
    append_rows = fixtures.ResponseLossRevisionTests.append_rows
    tick = fixtures.ResponseLossRevisionTests.tick
    pending_cursor = fixtures.ResponseLossRevisionTests.pending_cursor
    file_rows = fixtures.ResponseLossRevisionTests.file_rows
    stop = fixtures.ResponseLossRevisionTests.stop
    watermark = fixtures.ResponseLossRevisionTests.watermark
    source_file = fixtures.ResponseLossRevisionTests.source_file
    assert_file_once = fixtures.ResponseLossRevisionTests.assert_file_once

    def rotate_uuid(self):
        self.info = dict(self.info, claude=dict(self.info['claude'],
                         sessionId='123e4567-e89b-42d3-a456-426614174001'))

    async def accept_stop(self, text):
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'prompt A'}})
        await self.tick()
        with patch('time.time', return_value=self.now - 1):
            self.pending_cursor()
        event = self.stop(text, _transcript_prompt_end=self.path.stat().st_size)
        with patch('time.time', return_value=self.now):
            self.assertFalse(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        return event

    async def late_row_after_new_baseline(self, restart):
        answer = 'answer A appended after the new UUID baseline'
        event = await self.accept_stop(answer)
        self.rotate_uuid()
        with patch('time.time', return_value=self.now + 1):
            await self.tick()
        self.assertEqual(self.bot.messages, [])
        with patch('time.time', return_value=self.now + 6):
            self.assertTrue(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        self.assertEqual(self.bot.messages, [(100, answer)])
        # This row belongs to A even though the path's registry UUID is now B.
        self.append_rows(self.row(answer, self.now + 1, 'late-answer-A'))
        if restart:
            self.bridge = self.make_bridge()
        with patch('time.time', return_value=self.now + 7):
            await self.tick()
            await self.tick()
        self.assertEqual(self.bot.messages, [(100, answer)])
        self.assertEqual(json.loads(self.bridge.state.get_setting('stop_fallbacks:s-live') or '[]'), [])
        # A subsequent B response is still owned by the current session.
        next_row = self.row('ordinary answer B', self.now + 8, 'answer-B')
        next_row['sessionId'] = self.info['claude']['sessionId']
        self.append_rows(next_row)
        with patch('time.time', return_value=self.now + 9):
            await self.tick()
        self.assertEqual(self.bot.messages, [(100, answer), (100, 'ordinary answer B')])

    async def test_late_old_uuid_row_after_new_baseline_does_not_repeat_fallback(self):
        await self.late_row_after_new_baseline(restart=False)

    async def test_late_old_uuid_row_after_new_baseline_and_restart_does_not_repeat_fallback(self):
        await self.late_row_after_new_baseline(restart=True)

    async def prepare_deferred_file(self, *, origin_stamp=None, result_stamp=None):
        await self.tick()
        origin, result = self.file_rows(self.source_file(), self.now - 4 if origin_stamp is None else origin_stamp,
            result_stamp=self.now - 3 if result_stamp is None else result_stamp)
        unfinished = self.row('', self.now - 5, 'unfinished-origin')
        unfinished['message']['id'] = origin['message']['id']
        unfinished['message']['content'] = [{'type': 'tool_use', 'name': 'SendUserFile',
            'id': 'unfinished-tool', 'input': {'files': ['never-completed.txt']}}]
        self.append_rows(unfinished, origin, result)
        await self.tick()
        deferred = self.bridge.state.ready_transcript_records(
            's-live', str(self.path), self.path.stem, AssistantRecordsRead((), 0), reset=True)
        self.assertEqual(len(deferred), 1, 'confirmed file must be durably withheld behind incomplete origin')
        self.assertTrue(deferred[0].files)
        self.assertFalse(self.bridge.state.record_seen('s-live', deferred[0].record_id))
        self.assertEqual(self.bridge.state.deliveries('s-live'), [])
        self.assertEqual(self.bot.messages, [])
        return deferred[0]

    async def deferred_file_at_uuid_baseline(self, restart):
        await self.prepare_deferred_file()
        self.bridge.state.set_setting('delivery_paused', '1')
        self.rotate_uuid()
        if restart:
            self.bridge = self.make_bridge()
        await self.tick()
        queued = self.bridge.state.deliveries('s-live')
        self.assertEqual(len(queued), 1, 'baseline must transfer the deferred file before clearing old state')
        self.assertTrue(queued[0]['payload']['source']['admitted'])
        self.assertEqual(queued[0]['payload']['source']['claude_session_id'], self.path.stem)
        self.assertEqual(self.bot.messages, [], 'generation handoff must respect delivery pause')
        self.assertEqual(self.bridge.state.transcript_pending_tools(
            's-live', str(self.path), self.path.stem).values, {})
        self.bridge = self.make_bridge()
        self.bridge.state.set_setting('delivery_paused', '0')
        await self.tick()
        await self.tick()
        self.assert_file_once()
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bridge.state.delivery(queued[0]['id'])['status'], 'sent')

    async def test_uuid_baseline_queues_deferred_file_before_resetting_incomplete_origin(self):
        await self.deferred_file_at_uuid_baseline(restart=False)

    async def test_uuid_baseline_after_restart_queues_deferred_file_before_resetting_incomplete_origin(self):
        await self.deferred_file_at_uuid_baseline(restart=True)

    async def test_reply_cancelled_while_waiting_for_pacing_is_not_dispatched(self):
        clock = OutgoingClock().start(self)
        await self.tick()
        self.append_rows(self.row('first answer', self.now - 5),
                         self.row('cancelled answer', self.now - 4))

        async def cancel_queued_reply(delay):
            item, = self.bridge.state.deliveries('s-live')
            self.bridge.state.update_delivery(item['id'], status='cancelled')
            await clock.sleep(delay)

        with patch('starling.bot._outgoing_sleep', side_effect=cancel_queued_reply):
            await self.tick()
        self.assertEqual(self.bot.messages, [(100, 'first answer')])
        self.assertEqual(self.bridge.state.deliveries('s-live'), [])

    async def empty_stop_after_next_prompt(self, restart, elapsed):
        event = await self.accept_stop('')
        self.append_rows({'type': 'user', 'sessionId': self.path.stem,
                          'message': {'content': 'next prompt B'}})
        with patch('time.time', return_value=self.now + 1):
            self.bridge.state.mark_pending('s-live')
        cursor = self.bridge.state.cursor('s-live')
        self.bridge._mark_live_coverage('s-live', self.path.stem, cursor['byte_offset'])
        coverage = self.bridge.state.get_setting('live_covered:s-live')
        if restart:
            self.bridge = self.make_bridge()
        with patch('time.time', return_value=self.now + elapsed):
            handled = await self.bridge._handle_event(self.app, 'stop-A', event, titles={})
        self.assertTrue(handled, 'accepted empty Stop must retire after its turn is superseded')
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bridge.state.cursor('s-live'), cursor, 'old Stop must not finish B')
        self.assertEqual(self.bridge.state.get_setting('live_covered:s-live'), coverage)
        self.assertEqual(float(self.bridge.state.get_setting('pending_started_at:s-live')), self.now + 1)

    async def test_empty_accepted_stop_retires_after_next_prompt(self):
        await self.empty_stop_after_next_prompt(restart=False, elapsed=6)

    async def test_empty_accepted_stop_after_next_prompt_cannot_survive_timeout_and_restart(self):
        await self.empty_stop_after_next_prompt(restart=True, elapsed=601)

    async def test_empty_accepted_stop_expires_at_600_seconds_without_output(self):
        event = await self.accept_stop('')
        with patch('time.time', return_value=self.now + 599):
            self.assertFalse(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        self.bridge = self.make_bridge()
        with patch('time.time', return_value=self.now + 600):
            self.assertTrue(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        self.assertEqual(self.bot.messages, [])

    async def assert_deferred_rejected(self, *, origin_stamp=None, result_stamp=None, floor=None):
        with patch('time.time', return_value=self.now):
            await self.prepare_deferred_file(origin_stamp=origin_stamp, result_stamp=result_stamp)
            if floor is not None:
                self.bridge.state.advance_transcript_watermark('s-live', str(self.path), self.path.stem, floor)
            self.rotate_uuid()
            await self.tick()
            await self.tick()
        self.assertEqual(self.bridge.state.deliveries('s-live'), [])
        self.assertEqual(self.bot.messages, [])

    async def test_deferred_handoff_rejects_origin_below_watermark(self):
        await self.assert_deferred_rejected(floor=self.now - 2)

    async def test_deferred_handoff_rejects_future_origin(self):
        await self.assert_deferred_rejected(origin_stamp=self.now + 121, result_stamp=self.now + 122)

    async def test_deferred_handoff_rejects_future_confirmation(self):
        await self.assert_deferred_rejected(result_stamp=self.now + 121)

    async def test_deferred_handoff_rejects_confirmation_before_origin(self):
        await self.assert_deferred_rejected(result_stamp=self.now - 5)

    async def test_deferred_handoff_rejects_changed_transcript_path(self):
        await self.prepare_deferred_file()
        replacement = self.root / '123e4567-e89b-42d3-a456-426614174002.jsonl'
        replacement.write_text('')
        self.rotate_uuid()
        self.info['claude']['transcript'] = str(replacement)
        await self.tick()
        await self.tick()
        self.assertEqual(self.bridge.state.deliveries('s-live'), [])
        self.assertEqual(self.bot.messages, [])

    async def test_deferred_handoff_waits_for_unambiguous_live_owner(self):
        await self.prepare_deferred_file()
        self.rotate_uuid()
        competing = dict(self.info, id='s-other')
        await self.tick([self.info, competing])
        self.assertEqual(self.bridge.state.deliveries('s-live'), [])
        self.assertEqual(self.bot.messages, [])

    async def test_parser_preserves_text_and_pending_file_origin_uuid_across_restart(self):
        own_id = '123e4567-e89b-42d3-a456-426614174099'
        text = self.row('row owns its UUID', self.now - 5)
        text['sessionId'] = own_id
        self.append_rows(text)
        parsed = read_assistant_records(self.path, 0, {}, pending_tools={})
        self.assertEqual(parsed.records[0].claude_session_id, own_id)
        origin, result = self.file_rows(self.source_file(), self.now - 4)
        origin['sessionId'] = own_id
        self.append_rows(origin)
        parsed = read_assistant_records(self.path, 0, {}, pending_tools={})
        self.bridge.state.save_transcript_generation('s-live', str(self.path), self.path.stem,
            parsed.new_offset, transcript_fingerprint(self.path, parsed.scan_offset),
            occurrences=parsed.occurrences, pending_tools=parsed.pending_tools,
            scan_offset=parsed.scan_offset, deferred_records=parsed.deferred_records)
        self.bridge = self.make_bridge()
        saved = self.bridge.state.transcript_pending_tools('s-live', str(self.path), self.path.stem)
        self.append_rows(result)  # Confirmation has the registry UUID, not the origin UUID.
        confirmed = read_assistant_records(self.path, parsed.scan_offset, {}, pending_tools=saved)
        self.assertEqual(len(confirmed.records), 1)
        self.assertEqual(confirmed.records[0].claude_session_id, own_id)
        self.assertTrue(confirmed.records[0].files)

    async def test_empty_accepted_stop_timeout_precedes_blocked_delivery_queue(self):
        event = await self.accept_stop('')
        self.bridge.state.set_setting('delivery_paused', '1')
        self.append_rows(self.row('queued reply', self.now + 1))
        with patch('time.time', return_value=self.now + 2):
            await self.tick()
        queued = self.bridge.state.deliveries('s-live')
        self.assertEqual(len(queued), 1)
        with patch('time.time', return_value=self.now + 600):
            self.assertTrue(await self.bridge._handle_event(self.app, 'stop-A', event, titles={}))
        self.assertEqual([item['id'] for item in self.bridge.state.deliveries('s-live')],
                         [item['id'] for item in queued])
        self.assertEqual(self.bot.messages, [])
