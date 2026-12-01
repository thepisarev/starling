"""Final part-2 regressions: deferred payload migration and retired receipts."""
import fcntl
import json
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from telegram.error import BadRequest, NetworkError

import test_attachment_queue as fixtures
from starling.bot import Bridge
from starling.state import StateStore


class FinalRoundDeliveryTests(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AttachmentQueueTests.asyncSetUp
    asyncTearDown = fixtures.AttachmentQueueTests.asyncTearDown
    drain = fixtures.AttachmentQueueTests.drain

    def freeze_legacy_file(self):
        state = self.bridge.state
        state.enqueue_attachment('s-one', '/saved/photo.jpg', 'photo', 'caption', now=1)
        delivery = state.prepare_attachment_delivery('s-one', force=True)
        with state._db:
            state._db.execute('UPDATE attachment_deliveries SET prompt=? WHERE id=?',
                              ('caption\n/saved/photo.jpg', delivery['id']))
        return delivery['id']

    async def test_startup_lock_deferral_is_migrated_before_dispatch_without_restart(self):
        old_id = self.freeze_legacy_file()
        root = Path(self.temp.name) / 'starling'
        sessions = root / 'sessions'
        sessions.mkdir(parents=True)
        with patch.dict('os.environ', {'STARLING_STATE_DIR': str(root)}):
            with (sessions / '.send-s-one.lock').open('w') as lock:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                self.bridge.state.close()
                self.bridge = Bridge(self.config)
                self.bridge.starling = self.starling
                self.assertEqual(self.bridge.state.attachment_items()[0]['delivery_id'], old_id)
            await self.drain(force=True)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual(self.starling.calls[0][1], 'caption\nФайл: /saved/photo.jpg')
        self.assertNotEqual(self.starling.calls[0][2], old_id)
        old = self.bridge.state._db.execute(
            'SELECT prompt,status FROM attachment_deliveries WHERE id=?', (old_id,)).fetchone()
        self.assertEqual(old, ('caption\n/saved/photo.jpg', 'superseded'))

    async def test_started_receipt_keeps_frozen_bytes_on_dispatch(self):
        old_id = self.freeze_legacy_file()
        root = Path(self.temp.name) / 'starling'
        receipt = root / 'sessions' / 'deliveries' / 's-one' / (old_id + '.json')
        receipt.parent.mkdir(parents=True)
        receipt.write_text(json.dumps({'phase': 'pasting', 'accepted': False}))
        before = receipt.read_bytes()
        with patch.dict('os.environ', {'STARLING_STATE_DIR': str(root)}):
            self.bridge.state.close()
            self.bridge = Bridge(self.config)
            self.bridge.starling = self.starling
            await self.drain(force=True)
        self.assertEqual(self.starling.calls, [('s-one', 'caption\n/saved/photo.jpg', old_id)])
        self.assertEqual(receipt.read_bytes(), before)

    async def coalesce_receipts(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        for number, session in ((1, 's-one'), (2, 's-two')):
            state.enqueue_attachment_text(session, f'text {number}', telegram_message_id=number,
                                          title='Работа', now=1)
            item = state.attachment_for_message(number)
            state.save_attachment_signal(item['id'], chat_id=100)
            await self.bridge._sync_delivery_signals(self.bot)
        self.assertEqual(len(self.bot.messages), 2)
        retained, replaced = [message.message_id for message in self.bot.messages]
        state.reassign_attachments('s-two', 's-one', title='Работа')
        await self.drain(force=True)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual({row['receipt_message_id'] for row in state.attachment_items()}, {retained})
        return retained, replaced

    async def test_coalesced_receipt_is_deleted_and_canonical_receipt_survives(self):
        retained, replaced = await self.coalesce_receipts()
        await self.bridge._delete_expired_messages(self.bot)
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._delete_expired_messages(self.bot)
        self.assertEqual(self.bot.deleted, [replaced])
        self.assertNotIn(retained, self.bot.deleted)
        self.assertEqual(self.bot.messages[0].text, '→ Работа')
        self.assertEqual(self.bridge.state.pending_message_deletes(), [])

    async def test_coalesced_receipt_cleanup_survives_restart_and_transient_failure(self):
        retained, replaced = await self.coalesce_receipts()
        state = self.bridge.state
        state.close()
        self.bridge.state = StateStore(state._path)
        self.bot.delete_message = AsyncMock(side_effect=NetworkError('offline'))
        with patch('starling.bot.time.time', return_value=2000):
            await self.bridge._delete_expired_messages(self.bot)
            await self.bridge._delete_expired_messages(self.bot)
        self.bot.delete_message.assert_awaited_once_with(chat_id=100, message_id=replaced)
        self.bot.delete_message = AsyncMock()
        with patch('starling.bot.time.time', return_value=2031):
            await self.bridge._delete_expired_messages(self.bot)
        self.bot.delete_message.assert_awaited_once_with(chat_id=100, message_id=replaced)
        self.assertEqual(self.bridge.state.pending_message_deletes(now=9999), [])

    async def test_undeletable_coalesced_receipt_is_finished_without_pending_eyes(self):
        retained, replaced = await self.coalesce_receipts()
        self.bot.delete_message = AsyncMock(side_effect=BadRequest("Message can't be deleted"))
        await self.bridge._delete_expired_messages(self.bot)
        await self.bridge._delete_expired_messages(self.bot)
        self.bot.delete_message.assert_awaited_once_with(chat_id=100, message_id=replaced)
        self.assertNotIn('👀', self.bot.messages[1].text)
        self.assertIn('/queue', self.bot.messages[1].text)
        self.assertEqual(self.bot.messages[0].text, '→ Работа')

    async def test_shared_receipt_is_retired_only_after_last_input_rebinds(self):
        state = self.bridge.state
        for number in (1, 2):
            state.enqueue_attachment_text('s-one', 'text', telegram_message_id=number)
            item = state.attachment_for_message(number)
            state.save_attachment_signal(item['id'], chat_id=100, receipt_message_id=90)
        first, second = state.attachment_items()
        state.save_attachment_signal(first['id'], receipt_message_id=91)
        self.assertEqual(state.pending_message_deletes(), [])
        state.save_attachment_signal(second['id'], receipt_message_id=91)
        self.assertEqual([(row['chat_id'], row['message_id']) for row in state.pending_message_deletes()],
                         [(100, 90)])

    async def test_terminal_peer_without_receipt_reuses_existing_follower_receipt(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        state.enqueue_attachment_text('s-one', 'first', telegram_message_id=1, now=1)
        first = state.attachment_for_message(1)
        state.save_attachment_signal(first['id'], chat_id=100, signal_receipt_terminal=1)
        state.enqueue_attachment_text('s-two', 'second', telegram_message_id=2, now=2)
        second = state.attachment_for_message(2)
        state.save_attachment_signal(second['id'], chat_id=100)
        await self.bridge._sync_delivery_signals(self.bot)
        retained = self.bot.messages[0].message_id
        state.reassign_attachments('s-two', 's-one', title='Работа')
        await self.drain(force=True)
        await self.bridge._delete_expired_messages(self.bot)
        self.assertEqual(self.bot.deleted, [])
        self.assertEqual(self.bot.messages[0].text, '→ Работа')
        self.assertEqual({row['receipt_message_id'] for row in state.attachment_items()}, {retained})
