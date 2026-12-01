"""Regression evidence for title, migration, and durable Telegram outcomes."""
import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from telegram.error import BadRequest, Forbidden, NetworkError
import test_attachment_queue as fixtures
from starling.state import StateStore


class SignalRegressions(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AttachmentQueueTests.asyncSetUp
    asyncTearDown = fixtures.AttachmentQueueTests.asyncTearDown

    def admit(self, number=1, title='Работа'):
        state = self.bridge.state
        state.set_owner_chat(100)
        state.enqueue_attachment_text('s-one', 'hello', telegram_message_id=number, title=title)
        item = state.attachment_for_message(number)
        state.save_attachment_signal(item['id'], chat_id=100)
        return item

    async def test_deferred_reply_and_missing_title_reuse_session_name(self):
        state = self.bridge.state
        self.admit()
        voice = state.claim_attachment(None, 's-one', '', 'Голосовое', '', 2, file_id='v')
        reply = state.claim_attachment(None, '', '', 'Текст', '', 3, file_id=None,
                                       kind='text', reply_to_message_id=90)
        state.remember_route(90, 's-one')
        state.resolve_attachment_replies()
        for item in (voice, reply):
            self.assertEqual(state.attachment_batches()[item['batch_id'] - 1]['title'], 'Работа')

    async def test_permanent_reaction_failure_is_final(self):
        self.admit()
        self.bot.set_message_reaction = AsyncMock(side_effect=Forbidden('gone'))
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._sync_delivery_signals(self.bot)
        self.bot.set_message_reaction.assert_awaited_once()
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bot.edits, [])
        self.assertFalse(self.bridge._watch_phase_needed('_sync_delivery_signals', []))

    async def test_transient_reaction_retries_with_backoff_without_reediting_receipt(self):
        self.admit()
        self.bot.set_message_reaction = AsyncMock(side_effect=NetworkError('offline'))
        with patch('starling.bot.time.time', return_value=100):
            await self.bridge._sync_delivery_signals(self.bot)
            await self.bridge._sync_delivery_signals(self.bot)
        self.bot.set_message_reaction.assert_awaited_once()
        with patch('starling.bot.time.time', return_value=102):
            await self.bridge._sync_delivery_signals(self.bot)
        self.assertEqual(self.bot.set_message_reaction.await_count, 2)
        self.assertEqual(self.bot.edits, [])

    async def test_legacy_history_stays_quiet_and_unrepresented_uncertain_is_reconciled_once(self):
        state = self.bridge.state
        self.admit(1)
        self.admit(2)
        self.admit(3)
        state._db.execute("CREATE TABLE delivery_reactions(chat_id INTEGER,message_id INTEGER,payload TEXT)")
        for number, status in ((1, 'delivered'), (2, 'uncertain')):
            state._db.execute('INSERT INTO delivery_reactions VALUES(100,?,?)', (number, '{}'))
            state._db.execute('UPDATE attachment_queue SET signal_chat_id=NULL,status=? WHERE telegram_message_id=?', (status, number))
            self.bot.messages.append(SimpleNamespace(message_id=1000 + number, text='👀 → Работа', reply_markup=None))
        state.set_setting('last_delivery_receipt:100', '1001')
        state.remember_route(1001, 's-one')
        # Item 1 still owes its imported reaction. Item 3 is completed history
        # with no outstanding signal and must cause no Telegram requests.
        state._db.execute("UPDATE attachment_queue SET receipt_message_id=1001 WHERE telegram_message_id=1")
        state._db.execute("UPDATE attachment_queue SET status='delivered',signal_chat_id=NULL,receipt_message_id=1004 WHERE telegram_message_id=3")
        self.bot.messages.append(SimpleNamespace(message_id=1004, text='→ Работа', reply_markup=None))
        state._db.execute("UPDATE attachment_queue SET telegram_message_id=1002,receipt_message_id=1003,signal_legacy_quiet=1 WHERE telegram_message_id=2")
        state._db.execute("UPDATE delivery_reactions SET message_id=1002 WHERE message_id=2")
        self.bot.messages[1].message_id = 1003
        state._db.execute("UPDATE attachment_batches SET summary_message_id=2000,summary_text='Дошлю сам',summary_dirty=0 WHERE id=1")
        state._db.execute("UPDATE attachment_batches SET summary_message_id=2001,summary_text='История',summary_dirty=0 WHERE id=3")
        state._db.commit()
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertEqual(self.bot.reactions, [(1, '👌'), (1002, [])])
        self.assertEqual(self.bot.messages[0].text, '→ Работа')
        self.assertEqual(self.bot.messages[1].text, '→ Работа')
        self.assertEqual([edit[0] for edit in self.bot.edits], [1001, 1003])
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(self.bot.deleted, [2000])  # Retire only the owed item's obsolete card.
        self.assertEqual(len([m for m in self.bot.messages if m.reply_markup]), 1)
        count = len(self.bot.messages)
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), count)
        before = (len(self.bot.reactions), len(self.bot.edits), len(self.bot.deleted))
        path = self.bridge.state._path
        self.bridge.state.close()
        self.bridge.state = StateStore(path)
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), count)
        self.assertEqual((len(self.bot.reactions), len(self.bot.edits), len(self.bot.deleted)), before)

    async def test_preflight_errors_remain_pending_then_escalate_with_bounded_backoff(self):
        self.admit()
        state = self.bridge.state
        delivery = state.prepare_attachment_delivery('s-one', now=100)
        deadlines = []
        for attempt in range(8):
            state.finish_attachment_delivery(delivery['id'], 'temporarily unavailable', now=100)
            row = state.attachment_for_message(1)
            self.assertEqual(row['status'], 'pending' if attempt < 7 else 'blocked')
            deadlines.append(state._db.execute('SELECT next_attempt_at FROM attachment_deliveries WHERE id=?', (delivery['id'],)).fetchone()[0])
        self.assertEqual(deadlines, sorted(set(deadlines)))
        self.assertLessEqual(deadlines[-1], 160)

    async def test_permanent_receipt_error_does_not_repeat_on_status_change(self):
        self.admit()
        self.bot.send_message = AsyncMock(side_effect=BadRequest('chat not found'))
        await self.bridge._sync_delivery_signals(self.bot)
        self.bridge.state._db.execute("UPDATE attachment_queue SET status='delivered'")
        await self.bridge._sync_delivery_signals(self.bot)
        self.bot.send_message.assert_awaited_once()
        self.assertIn((1, '👌'), self.bot.reactions)
        self.assertFalse(self.bridge.state.delivery_signals_due())

    async def test_due_check_uses_partial_index_and_does_not_hydrate_history(self):
        self.admit()
        await self.bridge._sync_delivery_signals(self.bot)
        state = self.bridge.state
        plan = state._db.execute("EXPLAIN QUERY PLAN SELECT 1 FROM attachment_queue WHERE signal_dirty=1 "
            "AND signal_chat_id IS NOT NULL AND signal_next_at<=0 LIMIT 1").fetchall()
        self.assertIn('attachment_signals_due', str(plan))
        with patch.object(state, 'delivery_signal_rows', side_effect=AssertionError('history hydrated')):
            self.assertFalse(self.bridge._watch_phase_needed('_sync_delivery_signals', []))

    async def test_partial_clear_after_safe_preflight_retry_does_not_become_uncertain(self):
        self.admit(1)
        self.admit(2)
        state = self.bridge.state
        delivery = state.prepare_attachment_delivery('s-one', now=100)
        state.finish_attachment_delivery(delivery['id'], 'temporarily offline', now=100)
        state.clear_attachments('s-one', item_ids=[state.attachment_for_message(1)['id']])
        self.assertEqual(state.attachment_for_message(2)['status'], 'pending')
        retry = state.prepare_attachment_delivery('s-one', now=101)
        self.assertEqual(retry['prompt'], 'hello')

    async def test_download_failure_is_quiet_and_backoff_is_bounded(self):
        state = self.bridge.state
        item = state.claim_attachment(None, 's-one', '', 'file', '', 1, file_id='f')
        deadlines = []
        for attempt in range(10):
            state.start_attachment_download(item['id'], now=100)
            state.finish_attachment_download(item['id'], 'network unavailable', now=100)
            row = state.attachment_for_message(1)
            self.assertEqual(row['status'], 'pending' if attempt < 7 else 'blocked')
            deadlines.append(row['next_download_at'])
        self.assertEqual(deadlines, sorted(deadlines))
        self.assertEqual(deadlines[-1], 160)

    async def test_delivery_during_awaited_signal_cannot_hide_new_outcome(self):
        self.admit()
        original = self.bot.set_message_reaction
        async def finish_during_reaction(**kwargs):
            await original(**kwargs)
            self.bridge.state._db.execute("UPDATE attachment_queue SET status='delivered' WHERE telegram_message_id=1")
        self.bot.set_message_reaction = finish_during_reaction
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertTrue(self.bridge.state.delivery_signals_due())
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertEqual(self.bot.reactions[-1], (1, '👌'))
        self.assertEqual(self.bot.messages[0].text, '→ Работа')
        self.assertFalse(self.bridge.state.delivery_signals_due())

    async def test_same_title_reassign_during_signal_updates_reply_route(self):
        self.admit()
        original = self.bot.set_message_reaction
        async def move_during_reaction(**kwargs):
            await original(**kwargs)
            self.bridge.state.reassign_attachments('s-one', 's-two', title='Работа')
        self.bot.set_message_reaction = move_during_reaction
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertEqual(self.bridge.state.route_for_message(self.bot.messages[0].message_id), 's-two')
        self.assertFalse(self.bridge.state.delivery_signals_due())

    async def test_existing_stage1_without_receipt_does_not_broadcast_history(self):
        self.admit()
        state = self.bridge.state
        state._db.execute("UPDATE attachment_queue SET status='delivered'")
        state._db.execute("DELETE FROM settings WHERE key='delivery_signal_repair_v2'")
        state._db.commit()
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertEqual(self.bot.messages, [])
        self.assertEqual(self.bot.reactions, [])
        self.assertFalse(self.bridge.state.delivery_signals_due())

    async def test_repeated_safe_send_refusal_escalates_to_only_one_card(self):
        self.admit()
        state = self.bridge.state
        delivery = state.prepare_attachment_delivery('s-one')
        for attempt in range(10):
            state.start_attachment_delivery(delivery['id'])
            state.finish_attachment_delivery(delivery['id'], 'starling temporarily unavailable')
            await self.bridge._update_attachment_summaries(self.bot)
            self.assertEqual(len(self.bot.messages), int(attempt >= 7))
        self.assertEqual(self.bot.edits, [])

    async def test_ambiguous_legacy_receipt_stays_untouched_and_active_input_gets_own_receipt(self):
        self.admit(10)
        self.admit(11)
        state = self.bridge.state
        state._db.execute("UPDATE attachment_queue SET status='delivered' WHERE telegram_message_id=10")
        state.set_setting('last_delivery_receipt:100', '12')
        state.remember_route(12, 's-one')
        state._db.execute("DELETE FROM settings WHERE key='delivery_signal_repair_v2'")
        state._db.commit()
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._delete_expired_messages(self.bot)
        self.assertEqual(self.bot.deleted, [])
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bot.edits, [])
        self.assertEqual(self.bot.reactions, [(11, '👀')])
        self.assertNotEqual(self.bridge.state.attachment_for_message(11)['receipt_message_id'], 12)

    async def test_legacy_terminal_key_receipt_is_not_bound_to_only_queued_input(self):
        self.admit(10)
        state = self.bridge.state
        # A terminal-key callback emitted receipt12 after queued input10.
        state.set_setting('last_delivery_receipt:100', '12')
        state.remember_route(12, 's-one')
        state._db.execute("DELETE FROM settings WHERE key='delivery_signal_repair_v2'")
        state._db.commit()
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        await self.bridge._sync_delivery_signals(self.bot)
        await self.bridge._delete_expired_messages(self.bot)
        self.assertEqual(self.bot.deleted, [])
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bot.edits, [])
        self.assertNotEqual(self.bridge.state.attachment_for_message(10)['receipt_message_id'], 12)
        self.assertIsNotNone(self.bridge.state.attachment_for_message(10)['receipt_message_id'])

    async def test_undeletable_old_problem_card_is_rewritten_and_settled(self):
        item = self.admit()
        state = self.bridge.state
        state._db.execute("UPDATE attachment_queue SET status='delivered'")
        state._db.execute("UPDATE attachment_batches SET summary_message_id=90,summary_text='Дошлю сам',summary_dirty=1")
        self.bot.messages.append(SimpleNamespace(message_id=90, text='Дошлю сам', reply_markup='old buttons'))
        self.bot.delete_message = AsyncMock(side_effect=BadRequest("Message can't be deleted"))
        await self.bridge._update_attachment_summaries(self.bot)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertNotIn('Дошлю сам', self.bot.messages[0].text)
        self.assertIsNone(self.bot.messages[0].reply_markup)
        self.bot.delete_message.assert_awaited_once()
        self.assertEqual(len(self.bot.edits), 1)
        self.assertEqual(len(self.bot.messages), 1)

    async def test_old_unbound_receipt_does_not_need_delete_or_edit_on_migration(self):
        self.admit(10)
        state = self.bridge.state
        state.set_setting('last_delivery_receipt:100', '12')
        state._db.execute("DELETE FROM settings WHERE key='delivery_signal_repair_v2'")
        state._db.commit()
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        self.bot.messages.append(SimpleNamespace(message_id=12, text='👀 → Работа', reply_markup=None))
        self.bot.delete_message = AsyncMock(side_effect=BadRequest("Message can't be deleted"))
        await self.bridge._delete_expired_messages(self.bot)
        await self.bridge._delete_expired_messages(self.bot)
        self.assertEqual(self.bot.messages[0].text, '👀 → Работа')
        self.bot.delete_message.assert_not_awaited()
        self.assertEqual(self.bot.edits, [])
        self.assertEqual(len(self.bot.messages), 1)

    async def test_aged_card_temporary_edit_failure_keeps_delayed_cleanup(self):
        self.admit()
        state = self.bridge.state
        state._db.execute("UPDATE attachment_queue SET status='delivered'")
        state._db.execute("UPDATE attachment_batches SET summary_message_id=90,summary_text='Дошлю сам',summary_dirty=1")
        self.bot.messages.append(SimpleNamespace(message_id=90, text='Дошлю сам', reply_markup='old buttons'))
        self.bot.delete_message = AsyncMock(side_effect=BadRequest("Message can't be deleted"))
        original = self.bot.edit_message_text
        self.bot.edit_message_text = AsyncMock(side_effect=NetworkError('offline'))
        with patch('starling.bot.time.time', return_value=100):
            await self.bridge._update_attachment_summaries(self.bot)
            await self.bridge._update_attachment_summaries(self.bot)
        self.bot.edit_message_text.assert_awaited_once()
        self.assertEqual(state.attachment_batches()[0]['summary_message_id'], 90)
        self.bot.edit_message_text = original
        with patch('starling.bot.time.time', return_value=131):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIsNone(state.attachment_batches()[0]['summary_message_id'])
        self.assertNotIn('Дошлю сам', self.bot.messages[0].text)

    async def test_aged_receipt_permanent_edit_failure_is_terminal(self):
        state = self.bridge.state
        state.set_setting('legacy_signal_cleanup:100:12', '1')
        state.schedule_message_delete(100, 12, 0)
        self.bot.delete_message = AsyncMock(side_effect=BadRequest("Message can't be deleted"))
        self.bot.edit_message_text = AsyncMock(side_effect=Forbidden('no edit rights'))
        await self.bridge._delete_expired_messages(self.bot)
        await self.bridge._delete_expired_messages(self.bot)
        self.bot.delete_message.assert_awaited_once()
        self.bot.edit_message_text.assert_awaited_once()
        self.assertEqual(state.pending_message_deletes(), [])
        self.assertIsNone(state.get_setting('legacy_signal_cleanup:100:12'))
        self.assertEqual(self.bot.messages, [])

    async def test_routed_compaction_and_unrelated_notice_expiry_survive_migration(self):
        state = self.bridge.state
        state.remember_route(12, 's-one')
        state.schedule_message_delete(100, 12, 0)  # Routes also include compaction cards.
        state.schedule_message_delete(100, 13, 0)  # Unrouted unrelated notice.
        state._db.execute("DELETE FROM settings WHERE key='delivery_signal_repair_v2'")
        state._db.commit()
        path = state._path
        state.close()
        self.bridge.state = StateStore(path)
        self.bot.messages.append(SimpleNamespace(message_id=12, text='👀 → Работа', reply_markup=None))
        self.bot.delete_message = AsyncMock(side_effect=BadRequest("Message can't be deleted"))
        await self.bridge._delete_expired_messages(self.bot)
        self.assertEqual(self.bot.edits, [])
        self.assertEqual(self.bot.messages[0].text, '👀 → Работа')
        self.assertEqual([call.kwargs for call in self.bot.delete_message.await_args_list],
                         [dict(chat_id=100, message_id=12), dict(chat_id=100, message_id=13)])
        self.assertEqual(len(self.bot.messages), 1)
