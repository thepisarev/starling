"""Bound expensive polls without delaying work or losing ownership evidence."""
import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.error import TimedOut

from starling.bot import Bridge
from starling.starling import StarlingClient, StarlingError
import test_watcher


class PollBudgetTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.home = self.root / 'home'
        self.home.mkdir()
        self.patch_home = patch('pathlib.Path.home', return_value=self.home)
        self.patch_home.start()
        self.addCleanup(self.patch_home.stop)
        self.bridge = Bridge(test_watcher.WatcherTests().config(self.root))
        self.addCleanup(self.bridge.state.close)
        self.bridge.state.set_owner_chat(100)
        self.path = self.root / '123e4567-e89b-42d3-a456-426614174000.jsonl'
        self.path.write_text('')
        self.info = {'id': 's-one', 'active': True, 'socket': '/fake/socket', 'claude': {
            'sessionId': self.path.stem, 'transcript': str(self.path), 'status': 'idle'}}
        self.bridge.starling = SimpleNamespace(
            list_sessions=AsyncMock(return_value=[self.info]),
            inspect=AsyncMock(return_value={'tui': {'class': 'ready'}}))
        self.bridge._pane_activity = AsyncMock(return_value='100')
        self.bridge._pane_hash = AsyncMock(return_value='screen-one')
        self.app = SimpleNamespace(bot=test_watcher.FakeBot())

    async def test_quiet_registry_full_poll_at_60_seconds(self):
        with patch('starling.bot.time.monotonic', return_value=100):
            first = await self.bridge._poll_live_owners()
        for second in range(102, 160, 2):
            with patch('starling.bot.time.monotonic', return_value=second):
                self.assertIs(await self.bridge._poll_live_owners(), first)
        self.bridge.starling.list_sessions.assert_awaited_once()
        with patch('starling.bot.time.monotonic', return_value=160):
            await self.bridge._poll_live_owners()
        self.assertEqual(self.bridge.starling.list_sessions.await_count, 2)

    async def test_registry_in_place_write_and_socket_replacement_force_poll(self):
        for relative in ('.local/state/kzc/sessions/s-one.json',
                         '.claude/sessions/one.json', '.local/state/kzc/tmux/s-one.sock'):
            with self.subTest(path=relative):
                path = self.home / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('first')
                await self.bridge._poll_live_owners()
                before = self.bridge.starling.list_sessions.await_count
                parent_stamp = path.parent.stat().st_mtime_ns
                path.write_text('changed in place')
                self.assertEqual(path.parent.stat().st_mtime_ns, parent_stamp)
                await self.bridge._poll_live_owners()
                self.assertEqual(self.bridge.starling.list_sessions.await_count, before + 1)
                path.unlink()
                await self.bridge._poll_live_owners()
                self.assertEqual(self.bridge.starling.list_sessions.await_count, before + 2)

    async def test_hook_and_owner_actions_force_poll(self):
        await self.bridge._poll_live_owners()
        await self.bridge._poll_live_owners(hook_events=True)
        self.assertEqual(self.bridge.starling.list_sessions.await_count, 2)
        self.bridge.allowed = lambda update: True
        update = SimpleNamespace(update_id=42, effective_message=None)
        await self.bridge.guard(update, None)
        await self.bridge.registry_refresh_task
        self.assertEqual(self.bridge.starling.list_sessions.await_count, 3)

    async def test_slow_registry_poll_does_not_delay_known_owner_file_send(self):
        self.bridge.allowed = lambda update: True
        self.bridge._set_live_owners([self.info])
        self.bridge.starling.inspect.return_value = self.info
        self.bridge.starling.send = AsyncMock()
        self.bridge.state.enqueue_attachment_text('s-one', 'ready attachment prompt', title='One')
        started, finish = asyncio.Event(), asyncio.Event()

        async def delayed_refresh():
            started.set()
            await finish.wait()
            return [self.info]

        self.bridge._refresh_live_owners = delayed_refresh
        update = SimpleNamespace(update_id=42, effective_message=SimpleNamespace(text=None))
        with patch('starling.bot._incoming_media', return_value=object()):
            await self.bridge.guard(update, None)
            first = self.bridge.registry_refresh_task
            await self.bridge.guard(update, None)
            self.assertIs(self.bridge.registry_refresh_task, first)
        await started.wait()
        try:
            await asyncio.wait_for(self.bridge._deliver_attachments(
                's-one', now=time.time(), force=True), timeout=1)
            self.assertFalse(first.done(), 'file dispatch must not await a global registry poll')
            self.bridge.starling.inspect.assert_awaited_once_with('s-one')
            self.bridge.starling.send.assert_awaited_once()
            self.assertEqual(self.bridge.starling.send.call_args.args, ('s-one', 'ready attachment prompt'))
            self.assertEqual(len(self.bridge.starling.send.call_args.kwargs['delivery_id']), 64)
        finally:
            finish.set()
            await first

    async def test_refresh_removing_owner_during_file_inspect_preserves_queue(self):
        self.bridge._set_live_owners([self.info])
        self.bridge.starling.send = AsyncMock()
        self.bridge.state.enqueue_attachment_text('s-one', 'ready attachment prompt', title='One')

        async def inspect_while_owner_disappears(session_id):
            self.bridge._set_live_owners([])
            return self.info

        self.bridge.starling.inspect = inspect_while_owner_disappears
        await self.bridge._deliver_attachments('s-one', now=time.time(), force=True)
        self.bridge.starling.send.assert_not_awaited()
        self.assertTrue(self.bridge.state.has_pending_attachments('s-one'))

    async def test_late_hook_is_tried_in_its_pass_and_completes_after_fresh_poll(self):
        await self.bridge._poll_live_owners()
        event_id = '123e4567-e89b-42d3-a456-426614174101'
        event_path = self.bridge.config.events_dir / (event_id + '.json')
        new_path = self.root / '223e4567-e89b-42d3-a456-426614174000.jsonl'
        new_path.write_text('')
        new_owner = {'id': 's-two', 'active': True, 'claude': {
            'sessionId': new_path.stem, 'transcript': str(new_path), 'status': 'idle'}}
        inserted = False

        async def append_after_registry(*args):
            nonlocal inserted
            if not inserted:
                event_path.write_text(json.dumps({'_bridge_event_id': event_id,
                    '_kzc_id': 's-two', 'hook_event_name': 'Stop', '_created_at': time.time()}))
                self.bridge.starling.list_sessions.return_value = [self.info, new_owner]
                inserted = True

        async def handle_after_fresh_poll(*args, **kwargs):
            # A late Stop is tried in the same pass (deferring it let the
            # watcher settle the turn first); an unknown owner just retries.
            return await self.bridge._eligible_session('s-two')

        self.bridge._watch_once = append_after_registry
        self.bridge._handle_event = AsyncMock(side_effect=handle_after_fresh_poll)
        for name in ('_watch_hook_drift', '_watch_tui_gates', '_sync_session_keyboard',
                     '_watch_context_thresholds', '_send_typing_status'):
            setattr(self.bridge, name, AsyncMock())
        for pass_number in (1, 2):
            with patch('starling.bot.asyncio.sleep', side_effect=asyncio.CancelledError):
                with self.assertRaises(asyncio.CancelledError):
                    await self.bridge.watch(self.app)
            if pass_number == 1:
                self.assertTrue(event_path.exists(), 'unowned late hook must remain queued')
                self.bridge._handle_event.assert_awaited_once()
                self.bridge.starling.list_sessions.assert_awaited_once()
        self.assertEqual(self.bridge._handle_event.await_count, 2)
        self.assertEqual(self.bridge.starling.list_sessions.await_count, 2)
        self.assertFalse(event_path.exists())

    async def test_failures_retry_each_pass_and_retain_owners_twice(self):
        await self.bridge._poll_live_owners()
        self.bridge.starling.list_sessions.side_effect = StarlingError('offline')
        await self.bridge._poll_live_owners(hook_events=True)
        self.assertIn('s-one', self.bridge.live_owners)
        await self.bridge._poll_live_owners()
        self.assertIn('s-one', self.bridge.live_owners)
        await self.bridge._poll_live_owners()
        self.assertFalse(self.bridge.registry_available)
        self.assertEqual(self.bridge.registry_failures, 3)

    async def test_shrink_requires_second_independent_poll(self):
        await self.bridge._poll_live_owners()
        self.bridge.starling.list_sessions.return_value = []
        await self.bridge._poll_live_owners(hook_events=True)
        self.assertTrue(self.bridge.registry_suspended)
        await self.bridge._poll_live_owners()
        self.assertFalse(self.bridge.registry_suspended)
        self.assertEqual(self.bridge.starling.list_sessions.await_count, 3)

    async def test_shrink_confirmed_by_starling_does_not_suspend(self):
        # 08.12: sessions starting and stopping between polls kept the guard
        # suspended for hours, taking typing and drafts with it.
        await self.bridge._poll_live_owners()
        self.bridge.starling.list_sessions.return_value = []
        self.bridge.starling.inspect.return_value = {'id': 's-one', 'active': False}
        await self.bridge._poll_live_owners(hook_events=True)
        self.assertFalse(self.bridge.registry_suspended)
        self.bridge.starling.inspect.side_effect = StarlingError('Session not found: s-gone')
        self.bridge.confirmed_owner_ids = {'s-gone'}
        await self.bridge._poll_live_owners(hook_events=True)
        self.assertFalse(self.bridge.registry_suspended)

    async def test_shrink_starling_cannot_confirm_still_suspends(self):
        await self.bridge._poll_live_owners()
        self.bridge.starling.list_sessions.return_value = []
        self.bridge.starling.inspect.side_effect = StarlingError('timeout')
        await self.bridge._poll_live_owners(hook_events=True)
        self.assertTrue(self.bridge.registry_suspended)

    async def test_cached_snapshot_preserves_ambiguous_claims(self):
        other = {**self.info, 'id': 's-two'}
        rows = [self.info, other]
        self.bridge.starling.list_sessions.return_value = rows
        await self.bridge._poll_live_owners()
        self.assertFalse(self.bridge.live_owners)
        self.assertIs(await self.bridge._poll_live_owners(), rows)
        self.bridge._set_live_owners(rows)
        self.assertEqual(self.bridge.active_transcript_claims, {str(self.path.resolve())})
        self.assertFalse(self.bridge.live_owners)

    async def test_busy_screen_only_safety_poll_without_pane_subprocess(self):
        self.info['claude']['status'] = 'busy'
        self.bridge._set_live_owners([self.info])
        for second in range(100, 160, 2):
            with patch('starling.bot.time.monotonic', return_value=second):
                await self.bridge._watch_tui_gates(self.app, [self.info])
        self.bridge.starling.inspect.assert_awaited_once()
        self.bridge._pane_activity.assert_not_awaited()
        self.bridge._pane_hash.assert_not_awaited()
        with patch('starling.bot.time.monotonic', return_value=160):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 2)

    async def test_idle_safety_hash_skips_same_screen_and_inspects_changed_screen(self):
        self.bridge._set_live_owners([self.info])
        for second in (100, 159, 160, 161, 219, 220):
            with patch('starling.bot.time.monotonic', return_value=second):
                await self.bridge._watch_tui_gates(self.app, [self.info])
        self.bridge.starling.inspect.assert_awaited_once()
        # Inspect is bracketed by two captures; each safety check takes one.
        self.assertEqual(self.bridge._pane_hash.await_count, 4)
        self.bridge._pane_hash.return_value = 'screen-two'
        with patch('starling.bot.time.monotonic', return_value=280):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 2)
        self.assertEqual(self.bridge.tui_gate_hashes['s-one'], 'screen-two')

    async def test_failed_capture_falls_back_to_full_inspect(self):
        self.bridge._set_live_owners([self.info])
        with patch('starling.bot.time.monotonic', return_value=100):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.bridge._pane_hash.return_value = None
        with patch('starling.bot.time.monotonic', return_value=160):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 2)
        self.assertNotIn('s-one', self.bridge.tui_gate_hashes)

    async def test_failed_inspect_does_not_acknowledge_changed_safety_hash(self):
        self.bridge._set_live_owners([self.info])
        with patch('starling.bot.time.monotonic', return_value=100):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.bridge._pane_hash.return_value = 'new-screen'
        self.bridge.starling.inspect.side_effect = StarlingError('temporary failure')
        for second in (160, 162):
            with patch('starling.bot.time.monotonic', return_value=second):
                await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 3)
        self.assertEqual(self.bridge.tui_gate_hashes['s-one'], 'screen-one')
        self.assertEqual(self.bridge.tui_gate_checked_at['s-one'], 100)

    async def test_control_during_equal_hash_probe_still_inspects(self):
        self.bridge._set_live_owners([self.info])
        with patch('starling.bot.time.monotonic', return_value=100):
            await self.bridge._watch_tui_gates(self.app, [self.info])

        async def same_screen_with_new_command(socket):
            self.bridge.tui_gate_requested.add('s-one')
            return 'screen-one'

        self.bridge._pane_hash = same_screen_with_new_command
        with patch('starling.bot.time.monotonic', return_value=160):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 2)

    async def test_alert_send_failure_retries_despite_equal_screen(self):
        self.bridge._set_live_owners([self.info])
        self.bridge.starling.inspect.return_value = {'tui': {'class': 'resume-choice', 'hint': 'continue'}}
        self.bridge._send_resume_choice = AsyncMock(side_effect=TimedOut('failed send'))
        with patch('starling.bot.time.monotonic', return_value=100):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        retry_at = 100 + self.bridge.TUI_GATE_INTERVAL
        self.assertEqual(self.bridge.tui_gate_retry_at['s-one'], retry_at)
        self.assertFalse(self.bridge.state.get_setting('tui_alert:s-one'))
        self.bridge._send_resume_choice.side_effect = None
        with patch('starling.bot.time.monotonic', return_value=retry_at - 1):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.bridge._send_resume_choice.assert_awaited_once()
        with patch('starling.bot.time.monotonic', return_value=retry_at):
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 2)
        self.assertEqual(self.bridge._send_resume_choice.await_count, 2)
        self.assertNotIn('s-one', self.bridge.tui_gate_retry_at)
        self.assertEqual(self.bridge.state.get_setting('tui_alert:s-one'), 'resume-choice:continue')

    async def test_expired_card_ignores_equal_hash(self):
        self.bridge._set_live_owners([self.info])
        await self.bridge._watch_tui_gates(self.app, [self.info])
        for alert, key in (('resume-choice:continue', 'resume_choice_expires:s-one'),
                           ('model-switch-choice:history-reread:Opus', 'model_switch_alert_at:s-one')):
            self.bridge.state.set_setting('tui_alert:s-one', alert)
            self.bridge.state.set_setting(key, '1')
            await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 3)

    async def test_capture_hash_distinguishes_failure_and_empty_screen(self):
        with patch.object(Bridge, '_pane_output', AsyncMock(return_value=b'')) as query:
            empty = await Bridge._pane_hash('/test/socket')
            query.assert_awaited_once_with('/test/socket', 'capture-pane', '-p', '-J', '-t', 'main')
        self.assertEqual(len(empty), 64)
        with patch.object(Bridge, '_pane_output', AsyncMock(return_value=None)):
            self.assertIsNone(await Bridge._pane_hash('/test/socket'))

    async def test_tmux_probe_timeout_reaps_child_and_returns_unknown(self):
        process = SimpleNamespace(communicate=AsyncMock(side_effect=asyncio.TimeoutError), returncode=None)
        with patch('starling.bot.asyncio.create_subprocess_exec', AsyncMock(return_value=process)) as launch, \
             patch.object(StarlingClient, '_kill_process_group', AsyncMock()) as reap:
            self.assertIsNone(await Bridge._pane_output('/test/socket', 'capture-pane', '-p'))
        self.assertTrue(launch.call_args.kwargs['start_new_session'])
        self.assertIs(reap.call_args.args[0], process)

    async def test_tmux_probe_cancellation_reaps_before_propagating(self):
        started = asyncio.Event()

        async def communicate():
            started.set()
            await asyncio.Event().wait()

        async def reap_child(process, communication):
            communication.cancel()
            await asyncio.gather(communication, return_exceptions=True)

        process = SimpleNamespace(communicate=communicate, returncode=None)
        with patch('starling.bot.asyncio.create_subprocess_exec', AsyncMock(return_value=process)), \
             patch.object(StarlingClient, '_kill_process_group', AsyncMock(side_effect=reap_child)) as reap:
            probe = asyncio.create_task(Bridge._pane_output('/test/socket', 'capture-pane', '-p'))
            await started.wait()
            probe.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await probe
            reap.assert_awaited_once()

    async def test_idle_activity_generation_and_requested_control_force_inspect(self):
        self.bridge._set_live_owners([self.info])
        await self.bridge._watch_tui_gates(self.app, [self.info])
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 1)
        self.bridge._pane_activity.return_value = '101'
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 1, 'unchanged panel needs no reclassification')
        captures = self.bridge._pane_hash.await_count
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge._pane_hash.await_count, captures, 'acknowledge activity after equal hash')
        self.bridge._pane_activity.return_value = '102'
        self.bridge._pane_hash.return_value = 'new-screen'
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 2)
        self.info['claude']['sessionId'] = 'new-generation'
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 3)
        self.bridge.tui_gate_requested.add('s-one')
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertEqual(self.bridge.starling.inspect.await_count, 4)
        self.assertNotIn('s-one', self.bridge.tui_gate_requested)

    async def test_control_rearms_after_watcher_runs_during_send(self):
        self.info['claude']['status'] = 'busy'
        self.bridge._set_live_owners([self.info])
        self.bridge._inspect_ready = AsyncMock(return_value=self.info)
        self.bridge.starling.capture = AsyncMock(return_value='Working')
        self.bridge._wait_control_result = AsyncMock(return_value=(True, 'done'))
        self.bridge._audit_control_result = AsyncMock(return_value=True)
        self.bridge._verify_model_snapshot = AsyncMock(return_value=True)
        message = SimpleNamespace(reply_text=AsyncMock())

        async def interleaved_send(*args):
            await self.bridge._watch_tui_gates(self.app, [self.info])
            self.assertNotIn('s-one', self.bridge.tui_gate_requested)

        self.bridge.starling.send_control = interleaved_send
        for kind, value in (('effort', 'high'), ('model', 'opus')):
            self.bridge.tui_gate_requested.add('s-one')
            await self.bridge._execute_control_command(
                SimpleNamespace(effective_message=message), kind, value, session_id='s-one')
            self.assertIn('s-one', self.bridge.tui_gate_requested)

    async def test_resume_rearms_after_watcher_runs_during_send(self):
        self.bridge._set_live_owners([self.info])
        self.bridge.tui_gate_requested.add('s-one')

        async def interleaved_resume(*args):
            await self.bridge._watch_tui_gates(self.app, [self.info])
            self.assertNotIn('s-one', self.bridge.tui_gate_requested)

        self.bridge.starling.resume_choice = interleaved_resume
        update = SimpleNamespace(effective_message=SimpleNamespace(reply_text=AsyncMock()))
        await self.bridge._run_action(update, 'resume_choice', {'session_id': 's-one', 'choice': 'full'})
        self.assertIn('s-one', self.bridge.tui_gate_requested)

    async def test_unknown_activity_is_not_reason_to_inspect_every_two_seconds(self):
        self.bridge._set_live_owners([self.info])
        self.bridge._pane_activity.return_value = ''
        await self.bridge._watch_tui_gates(self.app, [self.info])
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.bridge.starling.inspect.assert_awaited_once()

    async def test_control_request_arriving_during_inspect_survives(self):
        self.bridge._set_live_owners([self.info])
        self.bridge.tui_gate_requested.add('s-one')

        async def old_screen(*args):
            self.bridge.tui_gate_requested.add('s-one')
            return {'tui': {'class': 'ready'}}

        self.bridge.starling.inspect = old_screen
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertIn('s-one', self.bridge.tui_gate_requested)

    async def test_failed_inspect_keeps_control_request(self):
        self.bridge._set_live_owners([self.info])
        self.bridge.tui_gate_requested.add('s-one')
        self.bridge.starling.inspect.side_effect = StarlingError('offline')
        await self.bridge._watch_tui_gates(self.app, [self.info])
        self.assertIn('s-one', self.bridge.tui_gate_requested)
        self.assertNotIn('s-one', self.bridge.tui_gate_seen)

    async def test_quiet_transcript_skips_work_but_new_bytes_and_pending_do_not(self):
        sessions = [self.info]
        self.bridge.watcher_signatures['_watch_once'] = self.bridge._transcript_work_signature(sessions)
        self.bridge.watcher_transcripts_at = time.monotonic()
        self.assertFalse(self.bridge._watch_phase_needed('_watch_once', sessions))
        self.path.write_text('new bytes')
        self.assertTrue(self.bridge._watch_phase_needed('_watch_once', sessions))
        self.bridge.watcher_signatures['_watch_once'] = self.bridge._transcript_work_signature(sessions)
        self.bridge.state.save_cursor('s-one', claude_session_id=self.path.stem,
            transcript_path=str(self.path), byte_offset=self.path.stat().st_size,
            last_status='busy', pending=True)
        self.assertTrue(self.bridge._watch_phase_needed('_watch_once', sessions))
        self.bridge.state.save_cursor('s-one', claude_session_id=self.path.stem,
            transcript_path=str(self.path), byte_offset=self.path.stat().st_size,
            last_status='idle', pending=False)
        self.bridge.state.enqueue_delivery('s-one', 'new', {'parts': []})
        self.assertTrue(self.bridge._watch_phase_needed('_watch_once', sessions))

    async def test_same_size_rewrite_with_restored_mtime_is_not_skipped(self):
        # Equal device, inode, size and mtime model a same-size rewrite with
        # restored mtime. Supply ctime independently of filesystem granularity.
        unchanged = dict(st_dev=1, st_ino=2, st_size=3, st_mtime_ns=4)
        before = SimpleNamespace(**unchanged, st_ctime_ns=5)
        after = SimpleNamespace(**unchanged, st_ctime_ns=6)
        sessions = [self.info]
        with patch.object(Path, 'stat', autospec=True, side_effect=[before, after]) as stat:
            previous = self.bridge._transcript_work_signature(sessions)
            self.assertNotEqual(previous, self.bridge._transcript_work_signature(sessions))
        self.assertEqual([args for args, _ in stat.call_args_list], [(self.path,), (self.path,)])

    async def test_final_dirty_attachment_summary_remains_retryable(self):
        self.bridge.attachment_prune_at = time.time() + 3600
        with patch.object(self.bridge.state, 'pending_attachment_sessions', return_value=[]), \
             patch.object(self.bridge.state, 'attachment_batches', return_value=[{'dirty': 1}]) as batches:
            self.assertTrue(self.bridge._watch_phase_needed('schedule_attachment_queue', [self.info]))
        batches.assert_called_once_with(dirty_only=True)

    async def test_phase_checks_see_new_queues_without_waiting_for_registry_poll(self):
        for phase in ('_process_events', '_process_outbox', '_retry_question_cards',
                      '_ensure_question_popups', '_sync_delivery_signals'):
            self.assertFalse(self.bridge._watch_phase_needed(phase, [self.info]))
        (self.bridge.config.events_dir / 'event.json').write_text('{}')
        self.assertTrue(self.bridge._watch_phase_needed('_process_events', [self.info]))
        (self.bridge.config.outbox_dir / 'pending' / 'file.json').write_text('{}')
        self.assertTrue(self.bridge._watch_phase_needed('_process_outbox', [self.info]))

    async def test_context_file_change_reenables_threshold_phase(self):
        sessions = [self.info]
        self.bridge.watcher_signatures['_watch_context_thresholds'] = self.bridge._context_work_signature(sessions)
        self.assertFalse(self.bridge._watch_phase_needed('_watch_context_thresholds', sessions))
        self.bridge.config.status_dir.mkdir(parents=True, exist_ok=True)
        (self.bridge.config.status_dir / (self.path.stem + '.json')).write_text('{}')
        self.assertTrue(self.bridge._watch_phase_needed('_watch_context_thresholds', sessions))

    async def test_idle_watch_does_not_keep_old_pass_send_budget(self):
        self.bridge._watch_tui_gates = AsyncMock()
        self.bridge._watch_hook_drift = AsyncMock()
        self.bridge._sync_session_keyboard = AsyncMock()
        with patch('starling.bot.asyncio.sleep', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.bridge.watch(self.app)
        self.bridge.pass_sends['s-one'] = 8
        with patch('starling.bot.asyncio.sleep', side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.bridge.watch(self.app)
        self.assertEqual(self.bridge.pass_sends['s-one'], 0)
