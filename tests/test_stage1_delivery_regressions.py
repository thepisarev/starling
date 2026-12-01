"""Delivery claims cover the insertion, never preflight or Telegram notices."""
import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, patch

import test_attachment_queue as fixtures
from starling.starling import StarlingClient, StarlingError
from telegram.error import TelegramError


class DeliveryRegressionTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AttachmentQueueTests.asyncSetUp
    asyncTearDown = fixtures.AttachmentQueueTests.asyncTearDown
    items = fixtures.AttachmentQueueTests.items
    drain = fixtures.AttachmentQueueTests.drain

    def admit(self, kind='text'):
        self.bridge.state.set_owner_chat(100)
        return self.bridge.state.claim_attachment(
            None, 's-one', '', 'input',
            json.dumps({'kind': 'effort', 'value': 'high'}) if kind == 'control' else 'hello',
            1, file_id=None, kind=kind, title='One', now=1000,
        )

    async def test_inspection_is_pending_and_restart_does_not_invent_insertion(self):
        self.admit()
        original = self.starling.inspect
        async def inspect(session):
            self.assertEqual(self.items()[0]['status'], 'pending')
            self.bridge.state.recover_attachment_insertions()
            self.assertEqual(self.items()[0]['status'], 'pending')
            return await original(session)
        self.bridge._inspect_attachment_session = inspect
        await self.drain()
        self.assertEqual(self.items()[0]['status'], 'delivered')

    async def test_reassign_during_inspection_is_provably_unsent(self):
        self.admit()
        original = self.starling.inspect
        async def inspect(session):
            self.bridge.state.reassign_attachments('s-one', 's-two', title='Two')
            return await original(session)
        self.bridge._inspect_attachment_session = inspect
        await self.drain()
        self.assertEqual(self.items()[0]['status'], 'pending')
        self.assertEqual(self.items()[0]['session_id'], 's-two')
        self.assertEqual(self.starling.calls, [])

    async def test_unexpected_preflight_error_keeps_safe_retry(self):
        self.admit()
        self.bridge._baseline_session = AsyncMock(side_effect=ValueError('invalid local snapshot'))
        await self.drain()
        self.assertEqual(self.items()[0]['status'], 'pending')
        self.assertEqual(self.starling.calls, [])

    async def test_spawn_oserror_is_not_uncertain(self):
        self.admit()
        client = StarlingClient(Path('/missing/starling'))
        self.starling.send = client.send
        with patch('starling.starling.asyncio.create_subprocess_exec', side_effect=OSError('binary did not start')):
            await self.drain()
        self.assertEqual(self.items()[0]['status'], 'pending')
        self.assertFalse(any(m.reply_markup for m in self.bot.messages))

    async def test_transient_preflight_retries_with_backoff_without_card(self):
        self.admit()
        self.bridge._inspect_attachment_session = AsyncMock(side_effect=StarlingError('Сессия изменилась во время проверки'))
        await self.drain()
        self.assertEqual(self.items()[0]['status'], 'pending')
        first = self.bridge.state.attachment_next_wake('s-one', now=1004)
        await self.drain(first)
        second = self.bridge.state.attachment_next_wake('s-one', now=first)
        self.assertGreater(second-first, first-1004)
        self.assertFalse(any(m.reply_markup for m in self.bot.messages))

    async def test_modal_snapshot_is_not_refreshed_each_retry(self):
        self.admit()
        self.starling.failures = 3
        self.starling.capture = AsyncMock(side_effect=['modal first screen', 'modal changed frame'])
        await self.drain()
        first = [m.text for m in self.bot.messages if m.reply_markup]
        await self.drain(1010, force=True)
        self.assertEqual([m.text for m in self.bot.messages if m.reply_markup], first)
        self.assertEqual(self.starling.capture.await_count, 1)

    async def test_successful_control_closes_before_failed_telegram_notice(self):
        self.admit('control')
        self.bridge._inspect_ready = self.starling.inspect
        self.starling.capture = AsyncMock(return_value='idle')
        self.starling.send_control = AsyncMock()
        self.bridge._wait_control_result = AsyncMock(return_value=(True, 'Effort high'))
        self.bridge._audit_control_result = AsyncMock(return_value=True)
        async def reject_notice(**kwargs):
            self.assertEqual(self.items()[0]['status'], 'delivered')
            raise TelegramError('notification unavailable')
        self.bot.send_message = reject_notice
        await self.bridge._deliver_attachments('s-one', now=1004, force=False, bot=self.bot)
        self.assertEqual(self.items()[0]['status'], 'delivered')
        self.starling.send_control.assert_awaited_once()

    async def test_control_preflight_does_not_claim_insertion(self):
        self.admit('control')
        async def inspect(session):
            self.assertEqual(self.items()[0]['status'], 'pending')
            raise StarlingError('temporary inspect failure')
        self.bridge._inspect_ready = inspect
        await self.bridge._deliver_attachments('s-one', now=1004, force=False, bot=self.bot)
        self.assertEqual(self.items()[0]['status'], 'pending')

    async def test_oserror_after_helper_started_is_uncertain(self):
        self.admit()
        client = StarlingClient(Path('/fake/starling'))
        self.starling.send = client.send
        process = SimpleNamespace(communicate=AsyncMock(side_effect=OSError('pipe broke after paste')))
        recovery = SimpleNamespace(communicate=AsyncMock(return_value=(b'', b'')), returncode=0)
        with patch('starling.starling.asyncio.create_subprocess_exec', side_effect=[process, recovery]) as spawn, \
                patch.object(StarlingClient, '_kill_process_group', new=AsyncMock()):
            try:
                await self.drain()
                await asyncio.wait_for(asyncio.gather(*client._recovery_tasks), timeout=2)
            finally:
                await client.close()
        self.assertEqual([call.args[1] for call in spawn.await_args_list], ['send', 'send-recover'])
        self.assertEqual(self.items()[0]['status'], 'uncertain')

    async def test_failed_control_notice_cannot_strand_inserting(self):
        self.admit('control')
        self.bridge._inspect_ready = self.starling.inspect
        self.starling.capture = AsyncMock(return_value='idle')
        self.starling.send_control = AsyncMock(side_effect=StarlingError('send timed out'))
        async def reject_notice(**kwargs):
            self.assertEqual(self.items()[0]['status'], 'uncertain')
            raise TelegramError('notification unavailable')
        self.bot.send_message = reject_notice
        await self.bridge._deliver_attachments('s-one', now=1004, force=False, bot=self.bot)
        self.assertEqual(self.items()[0]['status'], 'uncertain')

    async def test_failed_model_choice_notice_releases_claim_after_delivery(self):
        from starling.bot import MODEL_CONFIRMATION_PENDING
        self.admit('control')
        self.bridge.state._db.execute("UPDATE attachment_queue SET caption=?", (
            json.dumps({'kind': 'model', 'value': 'opus'}),))
        self.bridge._inspect_ready = self.starling.inspect
        self.starling.capture = AsyncMock(return_value='idle')
        self.starling.send_control = AsyncMock()
        self.bridge._model_switch_target = lambda info, value: 'Opus'
        async def wait_result(*args, on_confirmation, **kwargs):
            await on_confirmation('Opus')
            return False, MODEL_CONFIRMATION_PENDING
        self.bridge._wait_control_result = wait_result
        async def reject_notice(**kwargs):
            self.assertEqual(self.items()[0]['status'], 'delivered')
            raise TelegramError('notification unavailable')
        self.bot.send_message = reject_notice
        await self.bridge._deliver_attachments('s-one', now=1004, force=False, bot=self.bot)
        self.assertEqual(self.items()[0]['status'], 'delivered')
        self.assertEqual(self.bridge.state.get_setting('tui_alert:s-one'), '')

    async def test_compact_card_is_deferred_until_delivery_closes(self):
        self.admit('control')
        self.bridge.state._db.execute("UPDATE attachment_queue SET caption=?", (
            json.dumps({'kind': 'compact', 'value': ''}),))
        self.starling.transcript.write_text('')
        self.bridge._transcript_for_info = lambda info: self.starling.transcript
        self.bridge._inspect_idle_stable = self.starling.inspect
        self.starling.send_control = AsyncMock()
        self.bridge._verify_submitted_control = AsyncMock()
        async def compact_notice(*args, **kwargs):
            self.assertEqual(self.items()[0]['status'], 'delivered')
            raise TelegramError('notification unavailable')
        self.bridge._compact_message = compact_notice
        await self.bridge._deliver_attachments('s-one', now=1004, force=False, bot=self.bot)
        self.assertEqual(self.items()[0]['status'], 'delivered')

    async def test_old_preflight_error_cannot_reset_new_recipient_insertion(self):
        self.admit()
        async def inspect(session):
            self.bridge.state.reassign_attachments('s-one', 's-two', title='Two')
            new_delivery = self.bridge.state.prepare_attachment_delivery('s-two', now=1004)
            self.bridge.state.start_attachment_delivery(new_delivery['id'], now=1004)
            raise StarlingError('old preflight failed after recipient changed')
        self.bridge._inspect_attachment_session = inspect
        await self.bridge._deliver_attachments('s-one', now=1004, force=False, bot=self.bot)
        self.assertEqual(self.items()[0]['status'], 'inserting')
        self.assertEqual(self.items()[0]['session_id'], 's-two')
