"""Delivery deadlines and concurrency without Telegram, tmux, or real sessions."""
import asyncio
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from test_attachment_queue import FakeBot, FakeStarling
import test_attachments as attachment_fixtures
from starling.bot import Bridge, _cloud_send_rich_message


class FileDeliveryPerformanceTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.bridge = Bridge(attachment_fixtures.AttachmentTests.config(self, self.root))
        self.bridge.starling = FakeStarling(self.root / 'transcript.jsonl')
        self.bot = FakeBot()
        self.app = SimpleNamespace(bot=self.bot)
        self.bridge.state.set_owner_chat(100)
        self.bridge.state.set_active_session('s-one')
        self.bridge._set_live_owners(await self.bridge.starling.list_sessions())

    async def asyncTearDown(self):
        await self.bridge._stop_attachment_tasks()
        if self.bridge.rich_send_client is not None:
            await self.bridge.rich_send_client.aclose()
        self.bridge.state.close()

    def claim(self, number=1, group=None):
        return self.bridge.state.claim_attachment(
            number, 's-one', str(self.root / f'{number}.txt'), f'{number}.txt',
            '', number, group, file_id=f'file-{number}',
        )

    async def wait_sent(self, count=1, timeout=1.5):
        async def wait():
            while len(self.bridge.starling.calls) < count:
                await asyncio.sleep(.005)
        await asyncio.wait_for(wait(), timeout)

    async def test_download_wakes_single_file_without_watch_or_debounce(self):
        item = self.claim()
        before = time.monotonic()
        await self.bridge._download_attachment(self.bot, item)
        await self.wait_sent(timeout=.3)
        self.assertLess(time.monotonic() - before, .3)
        self.assertEqual(self.bridge.state.attachment_items()[0]['status'], 'delivered')

    async def test_album_uses_targeted_300ms_timer_without_watch(self):
        item = self.claim(group='album')
        before = time.monotonic()
        await self.bridge._download_attachment(self.bot, item)
        await asyncio.sleep(.12)
        self.assertEqual(self.bridge.starling.calls, [])
        await self.wait_sent(timeout=.6)
        self.assertGreaterEqual(time.monotonic() - before, .28)
        self.assertLess(time.monotonic() - before, .8)

    async def test_transient_send_retries_same_payload_without_watch(self):
        self.bridge.starling.failures = 1
        await self.bridge._download_attachment(self.bot, self.claim())
        # A proved busy-field refusal deliberately waits three seconds before retrying.
        await self.wait_sent(2, timeout=4)
        self.assertEqual(self.bridge.starling.calls[0], self.bridge.starling.calls[1])
        self.assertEqual(self.bridge.state.attachment_items()[0]['status'], 'delivered')

    async def test_send_network_does_not_hold_session_lock_or_allow_text_overtake(self):
        entered, release = asyncio.Event(), asyncio.Event()
        original = self.bridge.starling.send
        async def send(*args, **kwargs):
            entered.set()
            await release.wait()
            await original(*args, **kwargs)
        self.bridge.starling.send = send
        await self.bridge._download_attachment(self.bot, self.claim())
        await asyncio.wait_for(entered.wait(), .5)
        lock = self.bridge.session_locks['s-one']
        await asyncio.wait_for(lock.acquire(), .2)
        try:
            self.assertTrue(self.bridge.state.has_pending_attachments('s-one'))
            self.bridge.state.enqueue_attachment_text('s-one', 'follow-up')
        finally:
            lock.release()
        release.set()
        await self.wait_sent(2)
        self.assertEqual(self.bridge.starling.calls[1][1], 'follow-up')

    async def test_slow_summary_does_not_block_new_file_delivery(self):
        entered = asyncio.Event()
        async def summary(*args, **kwargs):
            entered.set()
            await asyncio.Future()
        self.bridge._update_attachment_summaries = summary
        self.bridge._schedule_attachment_summary(self.bot)
        await entered.wait()
        await self.bridge._download_attachment(self.bot, self.claim())
        await self.wait_sent(timeout=.3)

    async def test_unreadable_local_path_uses_http_immediately(self):
        self.bridge.config = replace(self.bridge.config, telegram_api_base='http://127.0.0.1:8081')
        self.bot.get_file = AsyncMock(return_value=SimpleNamespace(file_path='/unreadable/container/file.bin'))
        async def stream(url, dest):
            dest.write_bytes(b'data')
        with patch('starling.bot._stream_http_file', side_effect=stream) as http, \
             patch('starling.bot.asyncio.sleep', new=AsyncMock()) as sleep:
            await self.bridge._save_telegram_file(self.bot, 'file-id', self.root / 'copy.bin')
        self.bot.get_file.assert_awaited_once()
        http.assert_awaited_once()
        sleep.assert_not_awaited()

    async def test_rich_sends_reuse_bridge_client(self):
        response = SimpleNamespace(status_code=200, json=lambda: {'ok': True, 'result': {'message_id': 1}})
        client = SimpleNamespace(post=AsyncMock(return_value=response), aclose=AsyncMock())
        with patch('httpx.AsyncClient', return_value=client) as factory:
            for _ in range(2):
                await _cloud_send_rich_message('test', 100, 'body', client=self.bridge._rich_client())
        factory.assert_called_once()
        self.assertEqual(client.post.await_count, 2)

    async def test_stop_cancels_retry_timer(self):
        self.bridge.starling.failures = 1
        await self.bridge._download_attachment(self.bot, self.claim())
        await self.wait_sent()
        await asyncio.sleep(.02)
        self.assertIn('s-one', self.bridge.attachment_timers)
        await self.bridge._stop_attachment_tasks()
        await asyncio.sleep(.55)
        self.assertEqual(len(self.bridge.starling.calls), 1)
        self.assertEqual(self.bridge.attachment_timers, {})

    async def test_generation_change_during_inspect_cannot_prepare_stale_cursor(self):
        entered, release = asyncio.Event(), asyncio.Event()
        original = self.bridge.starling.inspect
        async def inspect(session_id):
            old = await original(session_id)
            entered.set()
            await release.wait()
            return old
        self.bridge.starling.inspect = inspect
        await self.bridge._download_attachment(self.bot, self.claim())
        await asyncio.wait_for(entered.wait(), .5)
        self.bridge.state.save_cursor(
            's-one', claude_session_id='replacement', transcript_path='/replacement',
            byte_offset=123, last_status='idle', pending=False,
        )
        expected = self.bridge.state.cursor('s-one')
        release.set()
        await asyncio.gather(*list(self.bridge.attachment_tasks.values()))
        self.assertEqual(self.bridge.starling.calls, [])
        self.assertEqual(self.bridge.state.cursor('s-one'), expected)

    async def test_muting_during_inspect_prevents_send(self):
        entered, release = asyncio.Event(), asyncio.Event()
        original = self.bridge.starling.inspect
        async def inspect(session_id):
            old = await original(session_id)
            entered.set()
            await release.wait()
            return old
        self.bridge.starling.inspect = inspect
        await self.bridge._download_attachment(self.bot, self.claim())
        await asyncio.wait_for(entered.wait(), .5)
        self.bridge.state.set_setting('muted', '1')
        release.set()
        await asyncio.gather(*list(self.bridge.attachment_tasks.values()))
        self.assertEqual(self.bridge.starling.calls, [])
        self.assertEqual(self.bridge.state.attachment_items()[0]['status'], 'pending')

    async def test_model_control_cannot_overtake_inflight_file(self):
        self.bridge.starling.send_control = AsyncMock()
        message = SimpleNamespace(reply_text=AsyncMock())
        update = SimpleNamespace(effective_message=message)
        self.bridge._inspect_ready = AsyncMock(return_value=await self.bridge.starling.inspect('s-one'))
        self.bridge.starling.capture = AsyncMock(return_value='')
        self.bridge._wait_control_result = AsyncMock(return_value=(True, 'done'))
        self.bridge._audit_control_result = AsyncMock(return_value=True)
        self.bridge._verify_model_snapshot = AsyncMock(return_value=True)
        async with self.bridge.attachment_send_locks['s-one']:
            command = asyncio.create_task(self.bridge._execute_control_command(
                update, 'model', 'opus', session_id='s-one'))
            await asyncio.sleep(0)
            self.assertFalse(command.done())
            self.bridge.starling.send_control.assert_not_awaited()
            message.reply_text.assert_not_awaited()
        self.assertTrue(await asyncio.wait_for(command, 1))
        self.bridge.starling.send_control.assert_awaited_once_with('s-one', '/model opus')
