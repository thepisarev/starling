"""Rollout history stays untouched; current delivery work stays responsive."""
import unittest
from unittest.mock import AsyncMock, patch

from telegram.error import NetworkError

import test_attachment_queue as fixtures
from starling.state import StateStore


class StartupRegressions(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AttachmentQueueTests.asyncSetUp
    asyncTearDown = fixtures.AttachmentQueueTests.asyncTearDown

    def reopen(self, *, migrate=False):
        state = self.bridge.state
        if migrate:
            state._db.execute("DELETE FROM settings WHERE key='delivery_signal_repair_v2'")
        state._db.commit()
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        return self.bridge.state

    async def sync(self):
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._update_attachment_summaries(self.bot)
        await self.bridge._delete_expired_messages(self.bot)

    async def test_completed_history_and_old_uncertain_cards_do_no_io_on_both_starts(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        # Legacy outbox entries represent still-owed reactions. These rows
        # already have completed outcomes; the outbox is empty at upgrade.
        state._db.execute("CREATE TABLE delivery_reactions(chat_id INTEGER,message_id INTEGER,payload TEXT)")
        for number in range(1, 255):
            status = ('delivered', 'stored', 'uncertain', 'pending')[number % 4]
            batch = state.enqueue_attachment_text('s-one', 'old', telegram_message_id=number, now=number)
            state._db.execute("UPDATE attachment_queue SET status=?,removed=?,signal_chat_id=NULL WHERE telegram_message_id=?",
                              (status, int(status == 'pending'), number))
            state._db.execute("UPDATE attachment_queue SET receipt_message_id=? WHERE telegram_message_id=?", (20000 + number, number))
            state.save_attachment_summary(batch, 10000 + number, 'old card')
        state.set_setting('last_delivery_receipt:100', '9000')
        state.remember_route(9000, 's-one')
        state.schedule_message_delete(100, 9000, 0)
        for restart in range(2):
            self.reopen(migrate=restart == 0)
            await self.sync()
            self.assertEqual(self.bot.reactions, [])
            self.assertEqual(self.bot.messages, [])
            self.assertEqual(self.bot.edits, [])
            self.assertEqual(self.bot.deleted, [])
            self.assertFalse(self.bridge.state.delivery_signals_due())
            self.assertEqual(self.bridge.state.attachment_batches(dirty_only=True), [])
        # Silence is only for the old outcome: an explicit decision still updates it.
        delivery = self.bridge.state.uncertain_attachment_deliveries(2)[0]
        self.bridge.state.resolve_uncertain_attachment(delivery['id'], 'delivered')
        self.assertTrue(self.bridge.state.delivery_signals_due())

    async def test_pending_and_unrepresented_decision_are_reconciled(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        for number, status in ((1, 'pending'), (2, 'uncertain')):
            state.enqueue_attachment_text('s-one', 'work', telegram_message_id=number)
            state._db.execute("UPDATE attachment_queue SET status=? WHERE telegram_message_id=?", (status, number))
        self.reopen(migrate=True)
        await self.sync()
        self.assertEqual([message_id for message_id, _ in self.bot.reactions], [1, 2])
        self.assertEqual(len([message for message in self.bot.messages if message.reply_markup]), 1)
        before = (len(self.bot.messages), len(self.bot.reactions), len(self.bot.edits), len(self.bot.deleted))
        self.reopen()
        await self.sync()
        self.assertEqual((len(self.bot.messages), len(self.bot.reactions), len(self.bot.edits), len(self.bot.deleted)), before)

    async def test_old_uncertain_card_stays_quiet_with_pending_sibling(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        for number in (1, 2):
            state.enqueue_attachment_text('s-one', 'work', telegram_message_id=number)
        state._db.execute("UPDATE attachment_queue SET batch_id=1 WHERE telegram_message_id=2")
        state._db.execute("UPDATE attachment_queue SET status='uncertain' WHERE telegram_message_id=1")
        state.save_attachment_summary(1, 9000, 'old card')
        self.reopen(migrate=True)
        await self.sync()
        self.assertEqual(self.bot.reactions, [(2, '👀')])
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bot.edits, [])
        self.assertEqual(self.bot.deleted, [])
        self.assertIsNone(self.bridge.state.prepare_attachment_delivery('s-one'))

    async def test_migration_retires_only_proven_receipt_jobs_in_their_chat(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        state.set_setting('last_delivery_receipt:100', '12')
        state.set_setting('legacy_signal_cleanup:100:14', '0')
        state.remember_route(13, 's-one')  # A routed compaction card, not a receipt.
        for chat_id, message_id in ((100, 12), (200, 12), (100, 13), (100, 14)):
            state.schedule_message_delete(chat_id, message_id, 0)
        self.reopen(migrate=True)
        remaining = {(row['chat_id'], row['message_id']) for row in self.bridge.state.pending_message_deletes()}
        self.assertEqual(remaining, {(200, 12), (100, 13)})

    async def test_stage1_transient_receipt_failure_retries_after_migration_and_restart(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        state.enqueue_attachment_text('s-one', 'work', telegram_message_id=1)
        item = state.attachment_for_message(1)
        state.save_attachment_signal(item['id'], chat_id=100)
        original_send = self.bot.send_message
        self.bot.send_message = AsyncMock(side_effect=NetworkError('offline'))
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertIsNone(state.attachment_for_message(1)['receipt_message_id'])
        self.reopen(migrate=True)
        self.bot.send_message = original_send
        retry_at = self.bridge.state.attachment_for_message(1)['signal_next_at']
        with patch('starling.bot.time.time', return_value=retry_at + 0.1):
            await self.sync()
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIsNotNone(self.bridge.state.attachment_for_message(1)['receipt_message_id'])
        self.reopen()
        await self.sync()
        self.assertEqual(len(self.bot.messages), 1)

    async def test_owner_wait_retries_within_three_seconds_without_force(self):
        for index, (reason, blocked) in enumerate((
            ('modal dialog is open', True),
            ('input is not empty', True),
            ('Claude ждёт ответа на вопрос', True),
            ('восстановление ввода сессии ещё не завершено', False),
            ('Сессия изменилась во время проверки; очередь сохранена', False),
        )):
            with self.subTest(reason=reason):
                state = self.bridge.state
                session = f'wait-{index}'
                state.enqueue_attachment_text(session, 'work')
                delivery = state.prepare_attachment_delivery(session, now=100)
                for attempt in range(12):
                    now = 100 + attempt * 10
                    state.finish_attachment_delivery(delivery['id'], reason, blocked=blocked, now=now)
                    due = state._db.execute('SELECT next_attempt_at FROM attachment_deliveries WHERE id=?', (delivery['id'],)).fetchone()[0]
                    self.assertGreater(due, now)
                    self.assertLessEqual(due, now + 3)
                    self.assertIsNotNone(state.prepare_attachment_delivery(session, now=now + 3))

    async def test_infrastructure_backoff_still_reaches_sixty_seconds_after_escalation(self):
        state = self.bridge.state
        state.enqueue_attachment_text('s-one', 'work')
        delivery = state.prepare_attachment_delivery('s-one', now=100)
        for _ in range(12):
            state.finish_attachment_delivery(delivery['id'], 'binary unavailable', now=100)
        self.assertEqual(state._db.execute('SELECT next_attempt_at FROM attachment_deliveries WHERE id=?', (delivery['id'],)).fetchone()[0], 160)
        self.assertIsNone(state.prepare_attachment_delivery('s-one', now=103))
