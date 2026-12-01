"""Regression coverage for titles, voice replies and Telegram transport limits."""
import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock

from telegram.error import RetryAfter

import test_voice_queue_order as fixtures
from starling.bot import _cloud_send_rich_message
from starling.outbound import OutboundLimiter
from test_outbound import Clock


class RoutingRegressions(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.VoiceQueueOrderTests.asyncSetUp
    asyncTearDown = fixtures.VoiceQueueOrderTests.asyncTearDown
    update = fixtures.VoiceQueueOrderTests.update
    voice_update = fixtures.VoiceQueueOrderTests.voice_update
    items = fixtures.VoiceQueueOrderTests.items

    async def test_reply_to_voice_transcript_keeps_original_session(self):
        await self.bridge.voice(self.voice_update(), self.application)
        await self.bridge._download_attachment(self.bot, self.items()[0])
        await asyncio.gather(*self.bridge.receipt_tasks)
        transcript = next(message for message in self.bot.messages if message.text.startswith('🎤 '))
        self.bridge.state.set_active_session('s-two')
        update = self.update(2, reply_to=transcript)
        route = await self.bridge._capture_text_route(update)
        self.assertEqual(route['session_id'], 's-one')
        self.assertFalse(route.get('unlinked_reply', False))

    async def test_voice_and_control_wait_with_one_named_receipt(self):
        original = self.starling.inspect
        async def inspect(session_id):
            return {**await original(session_id), 'title': 'Named session'}
        self.starling.inspect = inspect
        await self.bridge.voice(self.voice_update(), self.application)
        await self.bridge._queue_control_command(self.update(2), 'model', 'opus', session_id='s-one')
        await asyncio.gather(*self.bridge.receipt_tasks)
        self.assertEqual([message.text for message in self.bot.messages],
                         ['👀 → Named session'])
        self.assertEqual(self.bot.reactions, [(1, '👀'), (2, '👀')])
        self.assertEqual([(item['session_id'], item['kind']) for item in self.items()],
                         [('s-one', 'text'), ('s-one', 'control')])

    async def test_control_uses_remembered_name_without_live_cache(self):
        self.bridge.state.session_title('s-one', 'Remembered name')
        self.bridge.active_sessions_cache = []
        await self.bridge._queue_control_command(self.update(2), 'effort', 'high', session_id='s-one')
        await asyncio.gather(*self.bridge.receipt_tasks)
        self.assertEqual(self.bot.messages[-1].text, '👀 → Remembered name')

    async def test_deferred_reply_uses_name_observed_during_session_refresh(self):
        self.bridge.state.claim_attachment(None, '', '', 'Текст', 'reply', 2,
                                           file_id=None, kind='text', reply_to_message_id=500)
        self.bridge._cache_live_sessions([{**await self.starling.inspect('s-one'), 'title': 'Refreshed name'}])
        self.bridge.state.remember_route(500, 's-one')
        self.assertEqual(self.bridge.state.resolve_attachment_replies(), {'s-one'})
        await self.bridge._delivery_receipt(self.update(2), 's-one', 's-one', queued=True)
        self.assertEqual(self.bot.messages[-1].text, '👀 → Refreshed name')

    async def test_voice_transcript_route_tracks_reassignment_during_telegram_send(self):
        await self.bridge.voice(self.voice_update(), self.application)
        await asyncio.gather(*self.bridge.receipt_tasks)
        send = self.bot.send_message
        async def reassign(**kwargs):
            if kwargs['text'].startswith('🎤 '):
                self.bridge.state.reassign_attachments('s-one', 's-two')
            return await send(**kwargs)
        self.bot.send_message = reassign
        await self.bridge._download_attachment(self.bot, self.items()[0])
        transcript = next(message for message in self.bot.messages if message.text.startswith('🎤 '))
        self.assertEqual(self.bridge.state.route_for_message(transcript.message_id), 's-two')


class TransportRegressions(unittest.IsolatedAsyncioTestCase):
    async def test_default_budget_allows_burst_then_refills_one_request_per_second(self):
        clock = Clock()
        limiter = OutboundLimiter(clock=clock, sleep=clock.sleep)
        starts = []
        async def send():
            starts.append(clock())
        for _ in range(24):
            await limiter.call(send)
        self.assertEqual(starts, [0.0] * 20 + [1.0, 2.0, 3.0, 4.0])

    async def test_cloud_http_429_pauses_shared_budget_without_resending(self):
        clock = Clock()
        limiter = OutboundLimiter(clock=clock, sleep=clock.sleep)
        client = SimpleNamespace(post=AsyncMock(return_value=SimpleNamespace(
            status_code=429, json=lambda: {'ok': False, 'error_code': 429,
                                         'description': 'Too Many Requests',
                                         'parameters': {'retry_after': 17}})))
        with self.assertRaises(RetryAfter):
            await limiter.call(_cloud_send_rich_message, 'test', 100, 'body', client=client)
        starts = []
        async def next_request():
            starts.append(clock())
        await limiter.call(next_request)
        self.assertEqual(starts, [17.0])
        client.post.assert_awaited_once()
