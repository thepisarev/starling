"""Queue status is the observable delivery UI, without transcript guessing."""
import asyncio
import unittest
from unittest.mock import AsyncMock, patch

import test_attachment_queue as fixtures
from starling.delivery import QUEUED_REASON
from starling.starling import StarlingError


class DeliverySignalTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AttachmentQueueTests.asyncSetUp
    asyncTearDown = fixtures.AttachmentQueueTests.asyncTearDown
    update = fixtures.AttachmentQueueTests.update
    items = fixtures.AttachmentQueueTests.items
    drain = fixtures.AttachmentQueueTests.drain
    async def admit_text(self, number=1):
        self.bridge.state.set_owner_chat(100)
        update = self.update(number)
        with patch.object(self.bridge, '_schedule_attachment_queue'):
            await self.bridge._enqueue_prompt(update, 's-one', 'hello', switch_active=False)
        await asyncio.gather(*self.bridge.receipt_tasks)
        return self.items()[-1]

    async def test_receipt_edits_same_line_after_delivery(self):
        await self.admit_text()
        self.assertEqual(self.bot.reactions[-1], (1, '👀'))
        receipt = self.bot.messages[-1]
        await self.drain()
        self.assertEqual(self.bot.reactions[-1], (1, '👌'))
        self.assertEqual(receipt.text, '→ s-one')
        self.assertEqual(len(self.bot.messages), 1)

    async def test_topic_input_keeps_reactions_and_skips_normal_receipt(self):
        with patch.object(self.bridge, '_topic_target', return_value='s-one'):
            await self.admit_text()
        self.assertEqual(self.bot.reactions[-1], (1, '👀'))
        await self.drain()
        self.assertEqual(self.bot.reactions[-1], (1, '👌'))
        self.assertEqual(self.bot.messages, [])

    async def test_topic_input_announces_claude_queue(self):
        with patch.object(self.bridge, '_topic_target', return_value='s-one'):
            await self.admit_text()
        self.starling.send = AsyncMock(side_effect=StarlingError(QUEUED_REASON))
        await self.drain()
        self.assertTrue(any('в очереди Claude' in m.text for m in self.bot.messages))

    async def test_topic_input_still_announces_unknown_outcome(self):
        with patch.object(self.bridge, '_topic_target', return_value='s-one'):
            await self.admit_text()
        self.starling.send = AsyncMock(side_effect=StarlingError('starling send timed out'))
        await self.drain()
        self.assertTrue(any('неизвестен' in m.text for m in self.bot.messages))
        self.assertFalse(any(m.text == '→ s-one' for m in self.bot.messages))

    async def test_busy_registry_refresh_is_same_claude_session(self):
        await self.admit_text()
        self.bridge.live_owners = {'s-one': await self.starling.inspect('s-one')}
        original = self.starling.inspect
        async def inspect(session_id):
            info = await original(session_id)
            self.bridge.live_owners[session_id] = {**info, 'updatedAt': 'now', 'claude': {**info['claude'], 'status': 'busy'}}
            return info
        self.starling.inspect = inspect
        await self.drain()
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual(self.items()[0]['status'], 'delivered')
        self.assertEqual(len(self.bot.messages), 1)

    async def test_modal_card_after_repeated_refusal_has_screen_and_disappears(self):
        await self.admit_text()
        self.starling.capture = AsyncMock(return_value='Teach auto mode about your environment?\n1. Yes\n2. Not now')
        self.starling.failures = 3
        for at in (1004, 1007):
            await self.drain(at)
            self.assertFalse(any(m.reply_markup for m in self.bot.messages))
            self.assertEqual(self.bot.reactions[-1], (1, []))
        await self.drain(1010)
        cards = [m for m in self.bot.messages if m.reply_markup]
        self.assertEqual(len(cards), 1)
        self.assertIn('Teach auto mode', cards[0].text)
        self.assertNotIn('Дошлю сам', cards[0].text)
        self.assertNotEqual(self.bot.reactions[-1][1], '👀')
        await self.drain(1013)
        self.assertEqual(self.items()[0]['status'], 'delivered')
        self.assertIn(cards[0].message_id, self.bot.deleted)
        self.assertEqual(len(self.starling.calls), 4)
        self.starling.capture.assert_awaited_once_with('s-one', lines=120)

    async def test_clear_queue_removes_pending_eyes(self):
        await self.admit_text()
        self.bridge.state.clear_attachments('s-one', item_ids=[self.items()[0]['id']])
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertNotEqual(self.bot.reactions[-1][1], '👀')

    async def test_delivered_voice_has_no_action_card(self):
        self.bridge.state.set_owner_chat(100)
        self.bridge.state.claim_attachment(None, 's-one', '', 'Голосовое', 'words', 1,
                                           file_id='voice', kind='text')
        item = self.items()[0]
        self.bridge.state.finish_attachment_download(item['id'], caption='words')
        await self.drain()
        self.assertFalse(any(m.reply_markup for m in self.bot.messages))

    async def test_dead_session_clears_eyes_and_keeps_one_problem_card(self):
        await self.admit_text()
        self.starling.sessions['s-one'] = False
        self.bridge.live_owners = None
        await self.drain()
        self.assertEqual(self.items()[0]['status'], 'blocked')
        self.assertEqual(self.bot.reactions[-1], (1, []))
        self.assertFalse(any(m.reply_markup for m in self.bot.messages))
        await self.drain(1010)
        self.assertFalse(any(m.reply_markup for m in self.bot.messages))
        await self.drain(1016)
        cards = [m for m in self.bot.messages if m.reply_markup]
        self.assertEqual(len(cards), 1)
        self.assertIn('остановлена', cards[0].text)
        await self.drain(1022)
        self.assertEqual(len([m for m in self.bot.messages if m.reply_markup]), 1)
        self.assertEqual(self.starling.calls, [])

    async def test_unknown_send_error_requires_decision_without_automatic_retry(self):
        await self.admit_text()
        self.starling.send = AsyncMock(side_effect=StarlingError('starling send timed out'))
        await self.drain()
        self.assertEqual(self.items()[0]['status'], 'uncertain')
        self.assertEqual(self.bot.reactions[-1], (1, []))
        await self.drain(1010, force=True)
        self.starling.send.assert_awaited_once()
        cards = [m for m in self.bot.messages if m.reply_markup]
        self.assertEqual(len(cards), 1)
        self.assertIn('неизвестен', cards[0].text)

    async def test_changed_claude_identity_is_not_sent_to_new_session(self):
        await self.admit_text()
        self.bridge.live_owners = {'s-one': await self.starling.inspect('s-one')}
        original = self.starling.inspect
        async def inspect(session_id):
            info = await original(session_id)
            self.bridge.live_owners[session_id] = {**info, 'claude': {**info['claude'], 'sessionId': 'another-uuid'}}
            return info
        self.starling.inspect = inspect
        await self.drain()
        self.assertEqual(self.starling.calls, [])
        self.assertEqual(self.items()[0]['status'], 'pending')
        self.assertFalse(any(message.reply_markup for message in self.bot.messages))
        self.assertIn('Сессия изменилась', self.items()[0]['last_error'])

    async def test_hanging_capture_does_not_delay_problem_card(self):
        await self.admit_text()
        cancelled = asyncio.Event()

        async def hanging_capture(*args, **kwargs):
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

        self.starling.capture = AsyncMock(side_effect=hanging_capture)
        self.starling.failures = 3
        wait_for = asyncio.wait_for

        async def quick_capture_timeout(awaitable, timeout):
            self.assertEqual(timeout, 0.5)
            return await wait_for(awaitable, timeout=0.01)

        with patch('starling.bot.asyncio.wait_for', side_effect=quick_capture_timeout):
            await wait_for(self.drain(), timeout=1.2)
        self.assertTrue(cancelled.is_set())
        self.assertFalse(any(m.reply_markup for m in self.bot.messages))
        await self.drain(1007)
        self.assertFalse(any(m.reply_markup for m in self.bot.messages))
        await self.drain(1010)
        self.assertEqual(self.items()[0]['status'], 'blocked')
        cards = [m for m in self.bot.messages if m.reply_markup]
        self.assertEqual(len(cards), 1)
        self.assertIn('Снимок экрана недоступен', cards[0].text)
        self.assertNotIn('Дошлю сам', cards[0].text)
        self.starling.capture.assert_awaited_once_with('s-one', lines=120)
