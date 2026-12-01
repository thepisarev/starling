"""Delivery state and its owner-visible projection, without Telegram or tmux."""
import sqlite3
import tempfile
import unittest
from pathlib import Path

from starling.state import StateStore


class DeliveryJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'state.sqlite3'
        self.state = StateStore(self.path)
        self.addCleanup(lambda: self.state.close())

    def enqueue(self, message=1):
        self.state.enqueue_attachment_text('one', 'hello', telegram_message_id=message, now=1)
        return self.state.attachment_for_message(message)

    def test_attempt_is_claimed_once_and_stale_completion_cannot_revive_removed_item(self):
        item = self.enqueue()
        delivery = self.state.prepare_attachment_delivery('one', now=2)
        self.assertTrue(self.state.start_attachment_delivery(delivery['id'], now=2))
        self.assertEqual(self.state.attachment_for_message(1)['status'], 'inserting')
        self.assertFalse(self.state.start_attachment_delivery(delivery['id'], now=2))
        self.state.clear_attachments('one', item_ids=[item['id']])
        self.state.finish_attachment_delivery(delivery['id'], now=3)
        self.assertTrue(self.state.attachment_for_message(1)['removed'])
        self.assertNotEqual(self.state.attachment_for_message(1)['status'], 'delivered')

    def test_known_refusal_waits_and_retries_same_delivery(self):
        self.enqueue()
        delivery = self.state.prepare_attachment_delivery('one', now=2)
        self.state.start_attachment_delivery(delivery['id'], now=2)
        self.state.finish_attachment_delivery(delivery['id'], 'Close this window', blocked=True, now=3)
        self.assertEqual(self.state.attachment_for_message(1)['status'], 'blocked')
        retry = self.state.prepare_attachment_delivery('one', now=7)
        self.assertEqual(retry['id'], delivery['id'])
        self.assertTrue(self.state.start_attachment_delivery(retry['id'], now=7))
        self.state.finish_attachment_delivery(retry['id'], now=8)
        self.assertEqual(self.state.attachment_for_message(1)['status'], 'delivered')
        self.assertIsNone(self.state.prepare_attachment_delivery('one', now=9))

    def test_signals_project_only_the_queue_outcome(self):
        from starling.delivery import delivery_signals
        queued = delivery_signals('pending', 'Session')
        self.assertEqual(queued.reaction, '👀')
        self.assertIsNone(queued.card_text)
        accepted = delivery_signals('delivered', 'Session')
        self.assertEqual(accepted.reaction, '👌')
        self.assertEqual(accepted.receipt_text, '→ Session')
        self.assertIsNone(accepted.card_text)
        for status in ('blocked', 'uncertain', 'failed'):
            signal = delivery_signals(status, 'Session', reason='Close the window')
            self.assertNotEqual(signal.reaction, '👀')
            self.assertIn('Close the window', signal.card_text)
        self.assertNotEqual(delivery_signals('pending', 'Session', removed=True).reaction, '👀')

    def test_old_database_migrates_without_replaying_old_signals(self):
        # These are the pre-journal tables at base b577364, not tables created
        # by the code under test. Other tables are created during migration.
        self.state.close()
        self.path.unlink()
        with sqlite3.connect(self.path) as db:
            db.executescript("""
                CREATE TABLE attachment_batches (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, session_id TEXT NOT NULL,
                    title TEXT NOT NULL, media_group_id TEXT, created_at REAL NOT NULL,
                    updated_at REAL NOT NULL, summary_message_id INTEGER,
                    summary_text TEXT, closed INTEGER NOT NULL DEFAULT 0);
                CREATE TABLE attachment_queue (
                    id INTEGER PRIMARY KEY AUTOINCREMENT, batch_id INTEGER NOT NULL,
                    session_id TEXT NOT NULL, path TEXT NOT NULL, label TEXT NOT NULL,
                    caption TEXT NOT NULL, telegram_message_id INTEGER, media_group_id TEXT,
                    status TEXT NOT NULL DEFAULT 'pending', attempts INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT, created_at REAL NOT NULL, delivered_at REAL,
                    delivery_id TEXT, removed INTEGER NOT NULL DEFAULT 0, queue_order INTEGER);
                CREATE TABLE delivery_reactions (
                    chat_id INTEGER NOT NULL, message_id INTEGER NOT NULL,
                    payload TEXT NOT NULL, PRIMARY KEY(chat_id,message_id));
                INSERT INTO attachment_batches(id,session_id,title,created_at,updated_at)
                    VALUES(1,'one','Session',1,1);
                INSERT INTO attachment_queue(batch_id,session_id,path,label,caption,
                    telegram_message_id,status,created_at) VALUES
                    (1,'one','','Text','old delivered',1,'delivered',1),
                    (1,'one','','Text','still waiting',2,'pending',1),
                    (1,'one','','Text','old untracked',3,'pending',1);
                INSERT INTO delivery_reactions VALUES(42,1,'{}'),(42,2,'{}');
            """)
        self.state = StateStore(self.path)
        adopted = self.state.delivery_signal_rows()
        self.assertEqual([item['telegram_message_id'] for item in adopted], [1, 2])
        row = adopted[1]
        self.assertEqual(row['telegram_message_id'], 2)
        self.assertTrue(row['signal_legacy_quiet'])
        self.assertIsNone(row['receipt_message_id'])
        self.assertEqual(row['signal_signature'], '')
        self.assertEqual(self.state.attachment_for_message(1)['status'], 'delivered')
        self.assertEqual(self.state.attachment_for_message(2)['caption'], 'still waiting')
        self.assertIsNone(self.state._db.execute("SELECT name FROM sqlite_master WHERE name='delivery_reactions'").fetchone())
        self.state.clear_attachments('one', item_ids=[row['id']])
        from starling.delivery import delivery_signals
        row = self.state.delivery_signal_rows()[1]
        self.assertEqual(delivery_signals(row['status'], row['title'], removed=row['removed']).reaction, '')
        item = self.enqueue(4)
        self.state.save_attachment_signal(item['id'], chat_id=42, receipt_message_id=99, signal_signature='queued')
        self.state.close()
        self.state = StateStore(self.path)
        row = self.state.delivery_signal_rows()[-1]
        self.assertEqual((row['chat_id'], row['receipt_message_id'], row['signal_signature']), (42,99,'queued'))
        self.assertFalse(row['signal_legacy_quiet'])

    def test_blocked_partial_clear_rebuilds_only_the_remaining_message(self):
        first = self.enqueue()
        self.enqueue(2)
        delivery = self.state.prepare_attachment_delivery('one', now=2)
        self.state.start_attachment_delivery(delivery['id'], now=2)
        self.state.finish_attachment_delivery(delivery['id'], 'Close the window', blocked=True, now=3)
        self.state.clear_attachments('one', item_ids=[first['id']])
        replacement = self.state.prepare_attachment_delivery('one', now=7)
        self.assertIsNotNone(replacement)
        self.assertNotEqual(replacement['id'], delivery['id'])
        self.assertEqual(replacement['prompt'], 'hello')

    def test_completion_requires_inserting_and_restart_freezes_unknown_outcome(self):
        self.enqueue()
        delivery = self.state.prepare_attachment_delivery('one', now=2)
        self.state.finish_attachment_delivery(delivery['id'], now=3)
        self.assertEqual(self.state.attachment_for_message(1)['status'], 'pending')
        self.state.start_attachment_delivery(delivery['id'], now=4)
        self.state.recover_attachment_insertions()
        self.state.finish_attachment_delivery(delivery['id'], now=5)
        self.assertEqual(self.state.attachment_for_message(1)['status'], 'uncertain')
        self.assertIsNone(self.state.prepare_attachment_delivery('one', now=6))

    def test_transfer_during_insertion_keeps_unknown_outcome_actionable(self):
        self.enqueue()
        delivery = self.state.prepare_attachment_delivery('one', now=2)
        self.state.start_attachment_delivery(delivery['id'], now=2)
        self.state.reassign_attachments('one', 'two')
        self.state.finish_attachment_delivery(delivery['id'], now=3, session_id='one')
        row = self.state.attachment_for_message(1)
        self.assertEqual((row['session_id'], row['status']), ('two', 'uncertain'))
        self.assertEqual(self.state.attachment_queue_blocker('two')['id'], row['id'])

    def test_question_waiting_for_stopped_session_resumes_when_session_recovers(self):
        item = self.state.claim_attachment(1, 'one', '', 'Answer', 'yes', 1,
            file_id=None, kind='text', question_route={'payload': {'event_id': 'question'}})
        self.state.mark_attachment_session_unavailable('one')
        self.assertEqual(self.state.pending_question_receipts(), {'question'})
        self.assertEqual([row['id'] for row in self.state.pending_question_inputs('one')], [item['id']])
        self.state.finish_question_input(item['id'])
        self.assertEqual(self.state.attachment_for_message(1)['status'], 'delivered')

    def test_unavailable_session_changes_status_and_preserves_message(self):
        self.enqueue()
        self.state.mark_attachment_session_unavailable('one')
        item = self.state.attachment_for_message(1)
        self.assertEqual(item['status'], 'blocked')
        self.assertIn('недоступна', item['last_error'])
        self.assertEqual(item['caption'], 'hello')

if __name__ == '__main__':
    unittest.main()
