from __future__ import annotations

import json
import fcntl
import logging
import math
import hashlib
import os
import secrets
import sqlite3
import stat
import time
from contextlib import closing, contextmanager
from dataclasses import asdict
from pathlib import Path

from .display import OrderedReplyMatcher
from .delivery import BLOCKED_CARD_ATTEMPTS, LATE_ACK_SECONDS, QUEUED_REASON, delivery_signals
from .transcript import AssistantFile, AssistantRecord, PendingTools

from .i18n import CATALOGS, tr

# How long a queued command waits for Claude's turn without a visible card.
CLAUDE_WORKING_QUIET_SECONDS = 15 * 60
ATTACHMENT_PROMPT_BYTES = 64 * 1024
# A large photo takes seconds; an album never waits longer for a stuck one.
ALBUM_WAIT_SECONDS = 30.0
# Pre-send refusals that only mean "Claude is mid-turn right now".
CLAUDE_WORKING_REFUSALS = (
    "bridge.control.busy", "bridge.control.pending_reply",
    "bridge.control.state_changed", "bridge.control.tui_busy",
    "bridge.control.waits_for_idle",
)
#: Asking the mod costs one small file, and the pause between two turns may last seconds.
LINK_WAIT_SECONDS = 2.0


def _attachment_prompt(item: dict) -> str:
    """Format a new delivery; already frozen receipts keep their original bytes."""
    if item["kind"] in {"text", "control"}:
        return item["caption"]
    path = tr('file_prompt', path=item['path'])
    return f"{item['caption']}\n{path}" if item["caption"] else path


@contextmanager
def _unstarted_attachment_receipt(state_root: Path, session_id: str, delivery_id: str):
    """Pin the send lock while distinguishing absence from an unknown receipt.

    The SQLite transaction also excludes another bridge's claim; an already
    running starling command owns this same file lock, including on a dispatch retry.
    """
    lock_fd = None
    safe = False
    try:
        if (not session_id.startswith("s-") or len(session_id) <= 2 or any(c not in
                "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-" for c in session_id)
                or len(delivery_id) != 64 or any(c not in "0123456789abcdef" for c in delivery_id)):
            raise ValueError("invalid delivery identity")
        sessions = state_root / "sessions"
        receipt_dir = sessions / "deliveries" / session_id
        # A dangling symlink must never masquerade as an absent receipt.
        for directory in (state_root, sessions, sessions / "deliveries", receipt_dir):
            if directory.is_symlink():
                raise ValueError("symlink receipt directory")
        if sessions.exists():
            lock_fd = os.open(sessions / f".send-{session_id}.lock",
                              os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
            fcntl.flock(lock_fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        receipt_path = receipt_dir / f"{delivery_id}.json"
        try:
            descriptor = os.open(receipt_path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        except FileNotFoundError:
            safe = True
        else:
            with os.fdopen(descriptor) as receipt:
                info = os.fstat(receipt.fileno())
                if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid():
                    raise ValueError("unsafe receipt file")
                value = json.load(receipt)
            safe = (isinstance(value, dict) and value.get("phase") == "prepared"
                    and value.get("accepted") is False)
    except (OSError, ValueError, UnicodeError):
        # Unknown or concurrently owned state is not proof of a safe new paste.
        logging.getLogger(__name__).warning("Attachment payload migration deferred: receipt unavailable")
    try:
        yield safe
    finally:
        if lock_fd is not None:
            os.close(lock_fd)


class StateStore:
    # Which conversation a session has open; the bridge supplies the real one.
    conversation_of = staticmethod(lambda session_id: "")

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._path = path
        self.closed = False
        self._transcript_counts: dict[tuple[str, str, str], dict[str, int]] = {}
        self._transcript_pending: dict[tuple[str, str, str], PendingTools] = {}
        self._db = sqlite3.connect(path)
        self._db.execute("PRAGMA busy_timeout=5000")
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(
            """
            CREATE TABLE IF NOT EXISTS attachment_batches (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                session_id TEXT NOT NULL,
                title TEXT NOT NULL,
                media_group_id TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL,
                summary_message_id INTEGER,
                summary_text TEXT,
                closed INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS attachment_deliveries (
                id TEXT PRIMARY KEY,
                batch_id INTEGER NOT NULL,
                session_id TEXT NOT NULL,
                prompt TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                next_attempt_at REAL NOT NULL DEFAULT 0,
                last_error TEXT,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS attachment_queue (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                batch_id INTEGER NOT NULL,
                session_id TEXT NOT NULL,
                path TEXT NOT NULL,
                label TEXT NOT NULL,
                caption TEXT NOT NULL,
                telegram_message_id INTEGER,
                media_group_id TEXT,
                status TEXT NOT NULL DEFAULT 'pending',
                attempts INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                created_at REAL NOT NULL,
                delivered_at REAL,
                delivery_id TEXT,
                removed INTEGER NOT NULL DEFAULT 0,
                queue_order INTEGER
            );
            CREATE UNIQUE INDEX IF NOT EXISTS attachment_queue_message_idx
                ON attachment_queue(telegram_message_id) WHERE telegram_message_id IS NOT NULL;
            CREATE INDEX IF NOT EXISTS attachment_queue_pending_idx
                ON attachment_queue(session_id,status,removed,id);
            CREATE TABLE IF NOT EXISTS message_deletions (
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                delete_at REAL NOT NULL,
                PRIMARY KEY(chat_id,message_id)
            );
            CREATE TABLE IF NOT EXISTS topic_attempts (
                id INTEGER PRIMARY KEY, chat_id INTEGER NOT NULL,
                name TEXT NOT NULL, started REAL NOT NULL, thread_id INTEGER
            );
            CREATE INDEX IF NOT EXISTS topic_rate_idx ON topic_attempts(chat_id,started);
            CREATE TABLE IF NOT EXISTS session_topics (
                chat_id INTEGER NOT NULL, session_id TEXT NOT NULL,
                thread_id INTEGER, name TEXT NOT NULL, status TEXT NOT NULL,
                created_at REAL NOT NULL, attempt_id INTEGER NOT NULL,
                rename_at REAL, PRIMARY KEY(chat_id,session_id), UNIQUE(chat_id,thread_id)
            );
            CREATE UNIQUE INDEX IF NOT EXISTS session_topic_attempt_idx ON session_topics(attempt_id);
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            DELETE FROM settings WHERE key GLOB 'work_view:*';
            CREATE TABLE IF NOT EXISTS routes (
                telegram_message_id INTEGER PRIMARY KEY,
                session_id TEXT NOT NULL,
                created_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS cursors (
                session_id TEXT PRIMARY KEY,
                claude_session_id TEXT,
                transcript_path TEXT,
                byte_offset INTEGER NOT NULL DEFAULT 0,
                last_status TEXT,
                pending INTEGER NOT NULL DEFAULT 0,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS live_cursors (
                session_id TEXT PRIMARY KEY,
                claude_session_id TEXT,
                transcript_path TEXT NOT NULL,
                byte_offset INTEGER NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS processed_updates (
                update_id INTEGER PRIMARY KEY,
                processed_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS action_tokens (
                token TEXT PRIMARY KEY,
                action TEXT NOT NULL,
                payload TEXT NOT NULL,
                expires_at REAL NOT NULL,
                group_id TEXT
            );
            CREATE TABLE IF NOT EXISTS pending_questions (
                event_id TEXT PRIMARY KEY,
                session_id TEXT,
                payload TEXT NOT NULL,
                updated_at REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS delivery_items (
                id TEXT PRIMARY KEY,
                session_id TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                source_key TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                notice TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL,
                UNIQUE(session_id,source_key)
            );
            CREATE INDEX IF NOT EXISTS delivery_session_order
                ON delivery_items(session_id,sequence);
            CREATE INDEX IF NOT EXISTS delivery_pending_order
                ON delivery_items(session_id,sequence,created_at,id)
                WHERE status NOT IN ('sent','cancelled');
            -- Populate alongside new deliveries. No scan of historical payloads at startup.
            CREATE TABLE IF NOT EXISTS display_reply_sources (
                delivery_id TEXT PRIMARY KEY, session TEXT NOT NULL, generation TEXT NOT NULL,
                origin TEXT NOT NULL, stamp REAL NOT NULL, prompt_end INTEGER,
                consumed INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS display_recovered_turns (
                session TEXT NOT NULL, generation TEXT NOT NULL, turn TEXT NOT NULL,
                delivery_id TEXT NOT NULL, PRIMARY KEY(session,generation,turn)
            );
            CREATE TABLE IF NOT EXISTS display_reply_claims (
                delivery_id TEXT NOT NULL, record_id TEXT NOT NULL,
                PRIMARY KEY(delivery_id,record_id)
            );
            CREATE INDEX IF NOT EXISTS display_source_time
                ON display_reply_sources(session,generation,origin,stamp);
            CREATE INDEX IF NOT EXISTS display_source_prompt
                ON display_reply_sources(session,generation,origin,prompt_end);
            CREATE TABLE IF NOT EXISTS delivery_parts (
                delivery_id TEXT NOT NULL,
                part INTEGER NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY(delivery_id,part)
            );
            CREATE INDEX IF NOT EXISTS message_deletions_due ON message_deletions(delete_at);
            CREATE TABLE IF NOT EXISTS delivery_records (
                session_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                PRIMARY KEY(session_id,record_id)
            );
            CREATE TABLE IF NOT EXISTS stop_reply_claims (
                session_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                delivery_id TEXT NOT NULL,
                PRIMARY KEY(session_id,record_id)
            );
            CREATE TABLE IF NOT EXISTS transcript_watermarks (
                transcript_path TEXT NOT NULL,
                claude_session_id TEXT NOT NULL,
                timestamp REAL NOT NULL DEFAULT 0,
                PRIMARY KEY(transcript_path,claude_session_id)
            );
            CREATE TABLE IF NOT EXISTS watermark_identities (
                transcript_path TEXT NOT NULL,
                claude_session_id TEXT NOT NULL,
                timestamp REAL NOT NULL,
                record_id TEXT NOT NULL,
                PRIMARY KEY(transcript_path,claude_session_id,record_id)
            );
            CREATE TABLE IF NOT EXISTS session_watermarks (
                session_id TEXT PRIMARY KEY,
                timestamp REAL NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS transcript_generations (
                session_id TEXT NOT NULL,
                transcript_path TEXT NOT NULL,
                claude_session_id TEXT NOT NULL,
                byte_offset INTEGER NOT NULL,
                fingerprint TEXT NOT NULL,
                PRIMARY KEY(session_id,transcript_path,claude_session_id)
            );
            CREATE TABLE IF NOT EXISTS transcript_occurrences (
                session_id TEXT NOT NULL,
                transcript_path TEXT NOT NULL,
                claude_session_id TEXT NOT NULL,
                identity TEXT NOT NULL,
                occurrences INTEGER NOT NULL,
                PRIMARY KEY(session_id,transcript_path,claude_session_id,identity)
            );
            CREATE TABLE IF NOT EXISTS transcript_pending_tools (
                session_id TEXT NOT NULL,
                transcript_path TEXT NOT NULL,
                claude_session_id TEXT NOT NULL,
                tool_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY(session_id,transcript_path,claude_session_id,tool_id)
            );
            CREATE TABLE IF NOT EXISTS transcript_deferred_records (
                session_id TEXT NOT NULL,
                transcript_path TEXT NOT NULL,
                claude_session_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                new_offset INTEGER NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY(session_id,transcript_path,claude_session_id,record_id)
            );
            CREATE INDEX IF NOT EXISTS transcript_deferred_ready ON transcript_deferred_records
                (session_id,transcript_path,claude_session_id,new_offset);
            CREATE TABLE IF NOT EXISTS delivered_events (
                event_id TEXT PRIMARY KEY,
                delivered_at REAL NOT NULL
            );
            """
        )
        # Older bridges accepted service timestamps as transcript frontiers.
        # Repair impossible future floors while preserving byte baselines and
        # delivered identities, so already consumed history stays consumed.
        ceiling = time.time() + 120
        with self._db:
            repaired = 0
            for table in ("transcript_watermarks", "session_watermarks"):
                repaired += self._db.execute(
                    f"UPDATE {table} SET timestamp=0 WHERE timestamp>?", (ceiling,)).rowcount
            self._db.execute("DELETE FROM watermark_identities WHERE timestamp>?", (ceiling,))
        if repaired:
            logging.getLogger(__name__).warning("Repaired %s impossible future transcript watermarks", repaired)
        action_columns = {
            str(row[1]) for row in self._db.execute("PRAGMA table_info(action_tokens)")
        }
        if "group_id" not in action_columns:
            self._db.execute("ALTER TABLE action_tokens ADD COLUMN group_id TEXT")
        self._db.execute(
            "CREATE INDEX IF NOT EXISTS action_tokens_group_idx "
            "ON action_tokens(group_id)"
        )
        # Additive migrations preserve pre-queue and earlier queue databases.
        migrations = {
            "session_topics": {"retry_at": "REAL"},
            "topic_attempts": {"retried": "INTEGER NOT NULL DEFAULT 0"},
            "transcript_generations": {
                "incremental": "INTEGER NOT NULL DEFAULT 0", "scan_offset": "INTEGER",
                "partial_start": "INTEGER", "prompt_end": "INTEGER",
            },
            "attachment_queue": {
                "queue_order": "INTEGER", "file_id": "TEXT", "update_id": "INTEGER",
                "original_name": "TEXT NOT NULL DEFAULT ''",
                "question_route": "TEXT", "reply_to_message_id": "INTEGER",
                "kind": "TEXT NOT NULL DEFAULT 'attachment'",
                "inbox_only": "INTEGER NOT NULL DEFAULT 0",
                "download_status": "TEXT NOT NULL DEFAULT 'ready'",
                "download_attempts": "INTEGER NOT NULL DEFAULT 0",
                "voice_retry_started": "REAL",
                "same_error_attempts": "INTEGER NOT NULL DEFAULT 0",
                "next_download_at": "REAL NOT NULL DEFAULT 0", "completed_at": "REAL",
                "signal_chat_id": "INTEGER", "receipt_message_id": "INTEGER",
                "input_in_session_topic": "INTEGER NOT NULL DEFAULT 0",
                # The conversation open when the owner wrote; "" is unknown.
                "conversation": "TEXT NOT NULL DEFAULT ''",
                "signal_signature": "TEXT NOT NULL DEFAULT ''",
                "signal_legacy_quiet": "INTEGER NOT NULL DEFAULT 0",
                "signal_dirty": "INTEGER NOT NULL DEFAULT 1",
                "signal_revision": "INTEGER NOT NULL DEFAULT 0",
                "signal_next_at": "REAL NOT NULL DEFAULT 0",
                "signal_attempts": "INTEGER NOT NULL DEFAULT 0",
                "signal_reaction": "TEXT", "signal_receipt": "TEXT",
                "signal_reaction_terminal": "INTEGER NOT NULL DEFAULT 0",
                "signal_receipt_terminal": "INTEGER NOT NULL DEFAULT 0",
            },
            "attachment_deliveries": {
                "status": "TEXT NOT NULL DEFAULT 'pending'",
                "uncertain_title": "TEXT",
                # Where and when the paste happened. A later reassignment
                # moves session_id; the hook journal stays with this session.
                "sent_session_id": "TEXT",
                "sent_at": "REAL",
            },
            "attachment_batches": {
                "summary_uncertain_ids": "TEXT NOT NULL DEFAULT ''",
                "summary_blocked_head": "INTEGER",
                "summary_dirty": "INTEGER NOT NULL DEFAULT 1",
                "summary_legacy_quiet": "INTEGER NOT NULL DEFAULT 0",
                # ALTER gives all pre-rollout batches the quiet value.
                "summary_stopped_quiet": "INTEGER NOT NULL DEFAULT 1",
                "summary_revision": "INTEGER NOT NULL DEFAULT 0",
                "next_summary_at": "REAL NOT NULL DEFAULT 0",
                "pruned_received": "INTEGER NOT NULL DEFAULT 0",
                "pruned_delivered": "INTEGER NOT NULL DEFAULT 0",
                "pruned_stored": "INTEGER NOT NULL DEFAULT 0",
                "pruned_removed": "INTEGER NOT NULL DEFAULT 0",
            },
        }
        for table, columns in migrations.items():
            existing = {row[1] for row in self._db.execute(f"PRAGMA table_info({table})")}
            for name, declaration in columns.items():
                if name not in existing:
                    self._db.execute(f"ALTER TABLE {table} ADD COLUMN {name} {declaration}")
        # Adopt old routes before settling historical outcomes locally below.
        # Existing stage-1 routes retain their outstanding receipt retries.
        legacy_reactions = bool(self._db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='delivery_reactions'").fetchone())
        owed_signal_ids: list[int] = []  # reactions the old version still owed
        if legacy_reactions:
            for item_id, chat_id in self._db.execute(
                "SELECT q.id,r.chat_id FROM delivery_reactions r "
                "JOIN attachment_queue q ON q.telegram_message_id=r.message_id "
                "WHERE q.signal_chat_id IS NULL").fetchall():
                self._db.execute("UPDATE attachment_queue SET signal_chat_id=?,"
                    "signal_signature='',signal_dirty=1,signal_legacy_quiet=1 WHERE id=?", (chat_id,item_id))
                owed_signal_ids.append(int(item_id))
            self._db.execute("DROP TABLE delivery_reactions")
        self._db.executescript("""
            DROP INDEX IF EXISTS attachment_queue_active_idx;
            DROP INDEX IF EXISTS attachment_queue_waiting_idx;
            UPDATE attachment_queue SET queue_order=id WHERE queue_order IS NULL;
            CREATE INDEX IF NOT EXISTS attachment_queue_active_idx
                ON attachment_queue(session_id,queue_order,id,batch_id)
                WHERE status IN ('pending','blocked','inserting') AND removed=0;
            CREATE INDEX IF NOT EXISTS attachment_queue_waiting_idx
                ON attachment_queue(session_id,queue_order,id)
                WHERE status IN ('pending','blocked','inserting','uncertain') AND removed=0;
            CREATE INDEX IF NOT EXISTS attachment_queue_delivery_idx ON attachment_queue(delivery_id);
            CREATE INDEX IF NOT EXISTS attachment_queue_uncertain_idx
                ON attachment_queue(session_id,delivery_id)
                WHERE status='uncertain' AND removed=0;
            CREATE INDEX IF NOT EXISTS attachment_queue_failed_idx
                ON attachment_queue(session_id,queue_order,id,batch_id)
                WHERE status='failed' AND removed=0;
            CREATE INDEX IF NOT EXISTS attachment_queue_batch_idx ON attachment_queue(batch_id);
            CREATE INDEX IF NOT EXISTS attachment_queue_order_idx ON attachment_queue(queue_order);
            CREATE INDEX IF NOT EXISTS attachment_queue_completed_idx
                ON attachment_queue(COALESCE(completed_at,delivered_at,created_at))
                WHERE status!='pending' OR removed=1;
            CREATE INDEX IF NOT EXISTS attachment_queue_download_idx
                ON attachment_queue(next_download_at,session_id)
                WHERE status='pending' AND removed=0 AND download_status='pending';
            CREATE INDEX IF NOT EXISTS attachment_batches_dirty_idx
                ON attachment_batches(id) WHERE summary_dirty=1;
            CREATE INDEX IF NOT EXISTS attachment_batches_session_idx
                ON attachment_batches(session_id,id);
            CREATE TABLE IF NOT EXISTS attachment_dedupe (
                telegram_message_id INTEGER UNIQUE,
                update_id INTEGER UNIQUE
            );
            INSERT OR IGNORE INTO attachment_dedupe(telegram_message_id,update_id)
                SELECT telegram_message_id,update_id FROM attachment_queue
                WHERE telegram_message_id IS NOT NULL;
        """)
        # Keep pre-rollout silent batches silent. A persistent marker makes this
        # migration independent of Telegram rendering, failures and restarts.
        if self.get_setting("attachment_queue_summary_migration_v1") is None:
            with self._db:
                self._db.execute("UPDATE attachment_batches SET summary_legacy_quiet=1,summary_dirty=0 "
                    "WHERE summary_message_id IS NULL")
                for item in self._attachment_rows("SELECT q.* FROM attachment_queue q LEFT JOIN attachment_deliveries d "
                        "ON d.id=q.delivery_id WHERE q.status='uncertain' AND q.removed=0 AND d.id IS NULL"):
                    delivery_id = secrets.token_hex(32)
                    prompt = item["caption"] if item["kind"] in {"text", "control"} else (
                        f"{item['caption']}\n{item['path']}" if item["caption"] else item["path"])
                    self._db.execute("INSERT INTO attachment_deliveries(id,batch_id,session_id,prompt,created_at,status) "
                        "VALUES(?,?,?,?,?,'uncertain')", (delivery_id, item["batch_id"], item["session_id"], prompt, item["created_at"]))
                    self._db.execute("UPDATE attachment_queue SET delivery_id=? WHERE id=?", (delivery_id, item["id"]))
                self._db.execute("UPDATE attachment_batches SET summary_dirty=1,next_summary_at=0 "
                    "WHERE summary_legacy_quiet=0 AND id IN "
                    "(SELECT batch_id FROM attachment_queue WHERE status='uncertain' AND removed=0)")
                self._db.execute("INSERT INTO settings(key,value) VALUES(?,?)",
                    ("attachment_queue_summary_migration_v1", "done"))
        if legacy_reactions or self.get_setting("delivery_signal_repair_v2") is None:
            with self._db:
                self._db.execute("UPDATE attachment_queue SET signal_legacy_quiet=1 "
                    "WHERE signal_chat_id IS NULL AND receipt_message_id IS NULL")
                owner_chat = self.owner_chat()
                if owner_chat is not None:
                    # Also repair rows from the first stage-1 rollout, which
                    # dropped terminal reaction records during migration.
                    self._db.execute("UPDATE attachment_queue SET signal_chat_id=?,signal_legacy_quiet=1,signal_dirty=1 "
                        "WHERE signal_chat_id IS NULL AND telegram_message_id IS NOT NULL", (owner_chat,))
                # Rollout must not delete or rewrite old receipts either. Drop
                # only legacy receipt cleanup intents; unrelated notices retain
                # their normal expiry jobs.
                self._db.execute("DELETE FROM message_deletions WHERE EXISTS "
                    "(SELECT 1 FROM attachment_queue q WHERE q.signal_chat_id=message_deletions.chat_id "
                    "AND q.receipt_message_id=message_deletions.message_id)")
                for key, value in self._db.execute("SELECT key,value FROM settings WHERE "
                        "key LIKE 'last_delivery_receipt:%' OR key LIKE 'legacy_signal_cleanup:%'").fetchall():
                    if key.startswith("last_delivery_receipt:"):
                        chat_id, receipt_id = int(key.rsplit(":", 1)[1]), int(value)
                    else:
                        _, chat_id, receipt_id = key.split(":")
                    self._db.execute("DELETE FROM message_deletions WHERE chat_id=? AND message_id=?", (chat_id,receipt_id))
                    self._db.execute("DELETE FROM settings WHERE key=?", (key,))
                # Completed history and uncertain rows with an existing card
                # already have their rollout outcome. Only current delivery or
                # an unrepresented decision needs rendering. Do not use terminal
                # refusal flags: a later explicit decision must still signal.
                # A reaction the old version still owed (imported above from
                # delivery_reactions) is not history: it is sent, not muted.
                owed = (" OR q.id IN (" + ",".join(str(i) for i in owed_signal_ids) + ")") if owed_signal_ids else ""
                waiting = ("((q.removed=0 AND (q.status IN ('pending','blocked','inserting','failed') "
                           "OR (q.status='uncertain' AND b.summary_message_id IS NULL)))" + owed + ")")
                for item in self._attachment_rows("SELECT q.*,b.title FROM attachment_queue q "
                        "JOIN attachment_batches b ON b.id=q.batch_id WHERE NOT (" + waiting + ")"):
                    signal = delivery_signals(item["status"], item["title"], item["last_error"] or "",
                                              removed=bool(item["removed"]))
                    self._db.execute("UPDATE attachment_queue SET signal_dirty=0,signal_legacy_quiet=1,"
                        "signal_next_at=0,signal_attempts=0,signal_reaction=?,signal_receipt=?,signal_signature=? WHERE id=?",
                        (signal.reaction, signal.receipt_text,
                         json.dumps([signal.reaction, signal.receipt_text], ensure_ascii=False), item["id"]))
                self._db.execute("UPDATE attachment_batches SET summary_legacy_quiet=1,summary_dirty=0")
                self._db.execute("UPDATE attachment_batches SET summary_legacy_quiet=0,summary_dirty=1,next_summary_at=0 "
                    "WHERE id IN (SELECT q.batch_id FROM attachment_queue q JOIN attachment_batches b ON b.id=q.batch_id WHERE " + waiting + ") "
                    "AND NOT (summary_message_id IS NOT NULL AND id IN "
                    "(SELECT batch_id FROM attachment_queue WHERE status='uncertain' AND removed=0))")
                # Stage-1 databases may already have run the earlier migration.
                for item in self._attachment_rows("SELECT q.* FROM attachment_queue q LEFT JOIN attachment_deliveries d "
                        "ON d.id=q.delivery_id WHERE q.status='uncertain' AND q.removed=0 AND d.id IS NULL"):
                    delivery_id = secrets.token_hex(32)
                    prompt = item["caption"] if item["kind"] in {"text", "control"} else (f"{item['caption']}\n{item['path']}" if item["caption"] else item["path"])
                    self._db.execute("INSERT INTO attachment_deliveries(id,batch_id,session_id,prompt,created_at,status) "
                        "VALUES(?,?,?,?,?,'uncertain')", (delivery_id,item["batch_id"],item["session_id"],prompt,item["created_at"]))
                    self._db.execute("UPDATE attachment_queue SET delivery_id=? WHERE id=?", (delivery_id,item["id"]))
                self._db.execute("INSERT OR REPLACE INTO settings VALUES('delivery_signal_repair_v2','done')")
        self._db.executescript("""
            CREATE INDEX IF NOT EXISTS attachment_signals_due ON attachment_queue(signal_next_at,id)
                WHERE signal_dirty=1 AND signal_chat_id IS NOT NULL;
            CREATE TRIGGER IF NOT EXISTS attachment_signal_changed
            AFTER UPDATE OF status,removed,signal_chat_id,session_id ON attachment_queue
            WHEN OLD.status IS NOT NEW.status OR OLD.removed IS NOT NEW.removed OR OLD.signal_chat_id IS NOT NEW.signal_chat_id OR OLD.session_id IS NOT NEW.session_id
            BEGIN
                UPDATE attachment_queue SET signal_dirty=1,signal_next_at=0,signal_attempts=0,signal_revision=signal_revision+1 WHERE id=NEW.id;
            END;
            CREATE TRIGGER IF NOT EXISTS attachment_signal_title_changed
            AFTER UPDATE OF title ON attachment_batches WHEN OLD.title IS NOT NEW.title
            BEGIN
                UPDATE attachment_queue SET signal_dirty=1,signal_next_at=0,signal_attempts=0,signal_revision=signal_revision+1 WHERE batch_id=NEW.id;
            END;
        """)
        # Migration silence covers only the old state. Any subsequent queue
        # transition (including an attempted delivery) exposes its new outcome
        # atomically, regardless of which writer performed the transition.
        self._db.executescript("""
            CREATE TRIGGER IF NOT EXISTS attachment_queue_wake_legacy_summary
            AFTER UPDATE OF status, download_status, removed, attempts, download_attempts, last_error ON attachment_queue
            WHEN OLD.status IS NOT NEW.status
                OR OLD.download_status IS NOT NEW.download_status
                OR OLD.removed IS NOT NEW.removed
                OR OLD.attempts IS NOT NEW.attempts
                OR OLD.download_attempts IS NOT NEW.download_attempts
                OR (NEW.delivery_id IS NOT NULL AND OLD.last_error IS NOT NEW.last_error)
            BEGIN
                UPDATE attachment_batches
                SET summary_legacy_quiet=0,summary_dirty=1,
                    summary_revision=summary_revision+1,next_summary_at=0
                WHERE id=NEW.batch_id AND summary_legacy_quiet=1;
            END;
        """)
        for table in ("transcript_generations", "transcript_occurrences", "transcript_pending_tools", "transcript_deferred_records"):
            for (stored_path,) in self._db.execute(f"SELECT DISTINCT transcript_path FROM {table}").fetchall():
                resolved = str(Path(stored_path).resolve())
                if stored_path != resolved:
                    self._db.execute(f"UPDATE OR IGNORE {table} SET transcript_path=? WHERE transcript_path=?", (resolved, stored_path))
        self._db.commit()
        path.chmod(0o600)

    def schedule_message_delete(self, chat_id: int, message_id: int, delete_at: float) -> None:
        with self._db:
            self._db.execute("INSERT OR REPLACE INTO message_deletions VALUES(?,?,?)",
                             (chat_id, message_id, delete_at))

    def pending_message_deletes(self, *, now: float | None = None) -> list[dict]:
        current = time.time() if now is None else now
        return [dict(zip(("chat_id", "message_id", "delete_at"), row)) for row in
                self._db.execute("SELECT * FROM message_deletions WHERE delete_at<=? ORDER BY delete_at",
                                 (current,)).fetchall()]

    def forget_message_delete(self, chat_id: int, message_id: int) -> None:
        with self._db:
            self._db.execute("DELETE FROM message_deletions WHERE chat_id=? AND message_id=?",
                             (chat_id, message_id))
            self._db.execute("DELETE FROM settings WHERE key=?", (f"legacy_signal_cleanup:{chat_id}:{message_id}",))

    def delivery_signal_rows(self, *, due_only: bool = False, now: float | None = None,
                             delivery_id: str | None = None) -> list[dict]:
        where = " AND q.signal_dirty=1 AND q.signal_next_at<=?" if due_only else ""
        args = ((time.time() if now is None else now),) if due_only else ()
        if delivery_id is not None:
            where += " AND q.delivery_id=?"
            args += (delivery_id,)
        return self._attachment_rows(
            "SELECT q.*,q.signal_chat_id AS chat_id,b.title FROM attachment_queue q "
            "JOIN attachment_batches b ON b.id=q.batch_id WHERE q.signal_chat_id IS NOT NULL" + where +
            " ORDER BY q.queue_order,q.id", args)

    def delivery_signals_due(self) -> bool:
        return self._db.execute("SELECT 1 FROM attachment_queue WHERE signal_dirty=1 "
            "AND signal_chat_id IS NOT NULL AND signal_next_at<=? LIMIT 1", (time.time(),)).fetchone() is not None

    def attachment_receipt_peer(self, item: dict) -> dict | None:
        """Find the receipt for this paste, or the first still-unfrozen input.

        Unfrozen followers must not bind yet: a size/download/control boundary
        can put them into a later paste. The first receipt remains immediate.
        """
        if item["signal_legacy_quiet"]:
            return None
        scope = "q.delivery_id=?" if item["delivery_id"] else (
            "q.delivery_id IS NULL AND q.status IN ('pending','blocked') AND q.removed=0")
        args = (item["signal_chat_id"], item["session_id"], item["input_in_session_topic"])
        if item["delivery_id"]:
            args += (item["delivery_id"],)
        rows = self._attachment_rows(
            "SELECT q.* FROM attachment_queue q WHERE q.signal_chat_id=? AND q.session_id=? "
            "AND q.input_in_session_topic=? AND q.signal_legacy_quiet=0 AND (q.receipt_message_id IS NOT NULL OR q.signal_receipt_terminal=1 "
            "OR q.signal_attempts>0) AND "
            + scope + " ORDER BY " +
            ("q.receipt_message_id IS NULL,q.signal_receipt_terminal," if item["delivery_id"] else "") +
            "q.queue_order,q.id LIMIT 1", args)
        return rows[0] if rows else None

    def save_shared_attachment_receipt(self, chat_id: int, receipt_id: int, **outcomes) -> None:
        """Persist an edit once for all inputs already bound to that receipt."""
        allowed = {"signal_receipt", "signal_receipt_terminal"}
        if not outcomes or outcomes.keys() - allowed:
            raise ValueError("Unknown receipt field")
        with self._db:
            self._db.execute("UPDATE attachment_queue SET " +
                ",".join(f"{key}=?" for key in outcomes) +
                " WHERE signal_chat_id=? AND receipt_message_id=?",
                (*outcomes.values(), chat_id, receipt_id))

    def save_attachment_signal(self, item_id: int, *, chat_id: int | None = None,
                               receipt_message_id: int | None = None,
                               signal_signature: str | None = None, expected_revision: int | None = None, **outcomes) -> None:
        fields = {key: value for key, value in (
            ("signal_chat_id", chat_id), ("receipt_message_id", receipt_message_id),
            ("signal_signature", signal_signature)) if value is not None}
        allowed = {"signal_dirty", "signal_next_at", "signal_attempts", "signal_reaction", "signal_receipt",
                   "signal_reaction_terminal", "signal_receipt_terminal"}
        if outcomes.keys() - allowed:
            raise ValueError("Unknown signal field")
        fields.update(outcomes)
        if fields:
            with self._db:
                previous = self._db.execute(
                    "SELECT signal_chat_id,receipt_message_id FROM attachment_queue WHERE id=?",
                    (item_id,)).fetchone() if receipt_message_id is not None else None
                if expected_revision is not None:
                    revision = self._db.execute("SELECT signal_revision FROM attachment_queue WHERE id=?", (item_id,)).fetchone()
                    if revision is None:
                        return
                    if revision[0] != expected_revision:
                        fields.update(signal_dirty=1, signal_next_at=0, signal_attempts=0)
                self._db.execute("UPDATE attachment_queue SET " +
                    ",".join(f"{key}=?" for key in fields) + " WHERE id=?", (*fields.values(), item_id))
                if (previous and previous[0] is not None and previous[1] is not None
                        and previous[1] != receipt_message_id and not self._db.execute(
                            "SELECT 1 FROM attachment_queue WHERE signal_chat_id=? AND receipt_message_id=? LIMIT 1",
                            previous).fetchone()):
                    # Rebinding coalesced inputs must not lose the last reference
                    # to an old 👀 receipt. Queue its retirement in the same
                    # transaction, with the existing aged-message edit fallback.
                    self._db.execute(
                        "INSERT OR REPLACE INTO message_deletions(chat_id,message_id,delete_at) VALUES(?,?,?)",
                        (*previous, time.time()))
                    self._db.execute("INSERT OR REPLACE INTO settings(key,value) VALUES(?,?)",
                                     (f"legacy_signal_cleanup:{previous[0]}:{previous[1]}", "1"))

    def recover_attachment_insertions(self) -> None:
        """Called once by the bridge after restart; never guess a paste outcome."""
        reason = tr('state_interrupted')
        with self._db:
            self._db.execute("UPDATE attachment_deliveries SET status='uncertain',last_error=? "
                "WHERE status='pending' AND id IN "
                "(SELECT delivery_id FROM attachment_queue WHERE status='inserting' AND removed=0)", (reason,))
            self._db.execute("UPDATE attachment_queue SET status='uncertain',last_error=? "
                "WHERE status='inserting' AND removed=0", (reason,))
            self._db.execute("UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1 "
                "WHERE id IN (SELECT batch_id FROM attachment_queue WHERE status='uncertain' AND last_error=?)", (reason,))

    def enqueue_delivery(
        self, session_id: str, source_key: str, payload: dict, *, sequence: int = 0
    ) -> str:
        delivery_id = hashlib.sha256(f"{session_id}:{source_key}".encode()).hexdigest()[:32]
        if not sequence:
            row = self._db.execute(
                "SELECT COALESCE(MAX(sequence),0)+1 FROM delivery_items WHERE session_id=?",
                (session_id,),
            ).fetchone()
            sequence = int(row[0])
        # Parts are independent durable rows: acknowledging a small chunk must
        # not rewrite every other chunk (potentially megabytes) into the WAL.
        metadata = dict(payload)
        parts = metadata.pop("parts", None)
        if parts is not None:
            metadata["parts"] = []
        source = metadata.get("source") or {}
        with self._db:
            if source.get("origin") == "display" and source.get("turn_id"):
                turn = (session_id, source["claude_session_id"], source["turn_id"])
                claimed = self._db.execute(
                    "INSERT OR IGNORE INTO display_recovered_turns VALUES(?,?,?,?)",
                    (*turn, delivery_id))
                if not claimed.rowcount:
                    return self._db.execute(
                        "SELECT delivery_id FROM display_recovered_turns WHERE session=? AND generation=? AND turn=?",
                        turn).fetchone()[0]
            inserted = self._db.execute(
                "INSERT OR IGNORE INTO delivery_items "
                "(id,session_id,sequence,source_key,payload,created_at) VALUES(?,?,?,?,?,?)",
                (delivery_id, session_id, sequence, source_key,
                 json.dumps(metadata, ensure_ascii=False), time.time()),
            )
            if (inserted.rowcount and source.get("reply_normalized")
                    and source.get("origin") in {"transcript", "stop", "display"}
                    and source_key.startswith(("record:", "stopped-final:", "hook:", "display:"))):
                self._db.execute(
                    "INSERT INTO display_reply_sources(delivery_id,session,generation,origin,stamp,prompt_end) "
                    "VALUES(?,?,?,?,?,?)",
                    (delivery_id, session_id, source.get("claude_session_id", ""), source["origin"],
                     source.get("timestamp") or time.time(), source.get("prompt_end")))
            if inserted.rowcount and parts:
                self._save_delivery_parts(delivery_id, parts)
        return delivery_id

    def _save_delivery_parts(self, delivery_id: str, parts: list) -> None:
        self._db.executemany(
            "INSERT INTO delivery_parts VALUES(?,?,?) ON CONFLICT(delivery_id,part) "
            "DO UPDATE SET payload=excluded.payload WHERE payload IS NOT excluded.payload",
            ((delivery_id, index, json.dumps(part, ensure_ascii=False))
             for index, part in enumerate(parts)),
        )
        self._db.execute("DELETE FROM delivery_parts WHERE delivery_id=? AND part>=?",
                         (delivery_id, len(parts)))

    def delivery(self, delivery_id: str) -> dict | None:
        cursor = self._db.execute("SELECT * FROM delivery_items WHERE id=?", (delivery_id,))
        row = cursor.fetchone()
        if row is None:
            return None
        result = dict(zip([item[0] for item in cursor.description], row))
        result["payload"] = json.loads(result["payload"])
        parts = self._db.execute("SELECT payload FROM delivery_parts WHERE delivery_id=? ORDER BY part",
                                 (delivery_id,)).fetchall()
        if parts:
            result["payload"]["parts"] = [json.loads(part[0]) for part in parts]
        return result

    def stopped_finals(self) -> dict[str, dict]:
        """Recover only pending admissions, without loading message parts."""
        return {key: json.loads(proof) for key, proof in self._db.execute(
            "SELECT id,json_extract(payload,'$.stopped_final') FROM delivery_items "
            "WHERE status NOT IN ('sent','cancelled') AND json_type(payload,'$.stopped_final')='object'")}

    def has_outgoing_work(self) -> bool:
        return bool(self._db.execute(
            "SELECT EXISTS(SELECT 1 FROM delivery_items WHERE status NOT IN ('sent','cancelled'))"
        ).fetchone()[0])

    def outgoing_sessions(self) -> list[str]:
        return [sid for (sid,) in self._db.execute(
            "SELECT DISTINCT session_id FROM delivery_items "
            "WHERE status NOT IN ('sent','cancelled') ORDER BY session_id"
        )]

    def deliveries(self, session_id: str | None = None, *, pending_only: bool = True) -> list[dict]:
        sql = "SELECT id FROM delivery_items WHERE 1=1"
        args = []
        if session_id is not None:
            sql += " AND session_id=?"
            args.append(session_id)
        if pending_only:
            sql += " AND status NOT IN ('sent','cancelled')"
        sql += " ORDER BY session_id,sequence,created_at,id"
        return [self.delivery(row[0]) for row in self._db.execute(sql, args).fetchall()]

    def unsettled_watermark_sources(self, session: str, path: str, generation: str,
                                    floor: float, now: float) -> list[dict]:
        """Repair only the frontier, including identities tied at its timestamp."""
        with closing(sqlite3.connect(self._path, timeout=5)) as db:
            rows = db.execute("""
                WITH recent AS (
                    SELECT json_extract(payload,'$.source.timestamp') AS stamp,
                           json_extract(payload,'$.source.record_id') AS record
                    FROM delivery_items
                    WHERE session_id=? AND status IN ('sent','cancelled')
                      AND json_extract(payload,'$.source.origin')='transcript'
                      AND json_extract(payload,'$.source.transcript_path')=?
                      AND json_extract(payload,'$.source.claude_session_id')=?
                      AND stamp BETWEEN ? AND ? AND record IS NOT NULL
                    ORDER BY stamp DESC, sequence DESC LIMIT 2048
                )
                SELECT stamp,record FROM recent WHERE stamp=(SELECT MAX(stamp) FROM recent)
                  AND NOT EXISTS (SELECT 1 FROM watermark_identities
                      WHERE transcript_path=? AND claude_session_id=? AND timestamp=stamp AND record_id=record)
            """, (session, path, generation, floor, now + 120, path, generation))
            return [dict(timestamp=stamp, record_id=record, origin="transcript",
                         transcript_path=path, claude_session_id=generation) for stamp, record in rows]

    def stop_records(self, session: str, path: str, generation: str, prompt_end: int | None,
                     offset: int, answer_hash: str, digest: str, record_prefix: str
                     ) -> list[tuple[int, str, str]]:
        """Fetch durable text evidence without loading delivery parts."""
        with closing(sqlite3.connect(self._path, timeout=5)) as db:
            return db.execute("""
                SELECT json_extract(payload,'$.source.start_offset') AS start,
                       json_extract(payload,'$.source.record_id') AS record,
                       json_extract(payload,'$.source.reply_normalized')
                FROM delivery_items WHERE session_id=? AND record IS NOT NULL
                  AND (source_key='record:' || record
                       OR (source_key='stopped-final:' || record AND status!='cancelled'))
                  AND json_extract(payload,'$.source.transcript_path')=?
                  AND json_extract(payload,'$.source.claude_session_id')=?
                  AND CASE WHEN ? != '' THEN substr(record,1,length(?))=?
                           ELSE start>=? AND json_extract(payload,'$.source.prompt_end') IS ? END
                  AND (json_extract(payload,'$.source.row_text_hash')=?
                       OR json_extract(payload,'$.source.reply_digest')=?)
            """, (session, path, generation, record_prefix, record_prefix, record_prefix,
                  offset, prompt_end, answer_hash, digest)).fetchall()

    def owned_reply_records(self, session: str, records: set[str]) -> set[str]:
        """Resolve exact reply ownership, including uncertain sends awaiting a decision."""
        if not records:
            return set()
        with closing(sqlite3.connect(self._path, timeout=5)) as db:
            return {record for (record,) in db.execute("""
                SELECT value FROM json_each(?) WHERE EXISTS (
                    SELECT 1 FROM delivery_items WHERE session_id=? AND (
                        source_key='record:' || value
                        OR (source_key='stopped-final:' || value AND status!='cancelled'))
                ) OR EXISTS (
                    SELECT 1 FROM delivery_items d JOIN display_reply_claims c ON d.id=c.delivery_id
                    WHERE d.session_id=? AND c.record_id=value AND d.status!='cancelled'
                ) OR EXISTS (
                    SELECT 1 FROM stop_reply_claims c JOIN delivery_items d ON d.id=c.delivery_id
                    WHERE c.session_id=? AND c.record_id=value AND d.status!='cancelled'
                )
            """, (json.dumps(list(records)), session, session, session))}

    def delivery_status(self, session: str, source_key: str) -> str | None:
        row = self._db.execute("SELECT status FROM delivery_items WHERE session_id=? AND source_key=?",
                               (session, source_key)).fetchone()
        return row[0] if row else None

    def display_matcher(self, session: str, source: dict) -> OrderedReplyMatcher:
        """Read only the delivery evidence for this stop, in delivery order."""
        rows = self._db.execute(
            "SELECT d.payload FROM display_reply_sources r JOIN delivery_items d ON d.id=r.delivery_id "
            "WHERE r.session=? AND r.generation=? AND r.origin IN ('transcript','stop','display') "
            "AND (r.prompt_end=? OR r.stamp BETWEEN ? AND ?) AND d.status!='cancelled' "
            "ORDER BY d.sequence,d.id",
            (session, source["claude_session_id"], source.get("prompt_end"),
             source["turn_start"], source["turn_stop"]))
        replies = []
        for (payload,) in rows:
            other = json.loads(payload)["source"]
            if other.get("transcript_path") != source["transcript_path"]:
                continue
            if (other["origin"] in {"display", "stop"} and other.get("turn_id")
                    and other["turn_id"] != source.get("turn_id")):
                continue
            replies.append(other["reply_normalized"])
        return OrderedReplyMatcher(replies)

    def owns_reply_text(self, session: str, source: dict, digest: str, *, display_only=False) -> bool:
        """Claim a recovered message once for a later transcript record (including retries)."""
        text = source.get("reply_normalized")
        if not text:
            return False
        if not display_only:
            return self.display_matcher(session, source)(text)
        identity = source.get("record_id")
        if not identity:
            return False
        # On retry an already queued transcript identity owns its own answer.
        # It must not also spend one of the later recovery's text occurrences.
        if self._db.execute(
                "SELECT 1 FROM delivery_items WHERE session_id=? AND source_key IN (?,?) AND status!='cancelled'",
                (session, "record:" + identity, "stopped-final:" + identity)).fetchone():
            return True
        rows = self._db.execute(
            "SELECT r.delivery_id,d.payload,r.consumed,c.record_id FROM display_reply_sources r "
            "JOIN delivery_items d ON d.id=r.delivery_id "
            "LEFT JOIN display_reply_claims c ON c.delivery_id=r.delivery_id AND c.record_id=? "
            "WHERE r.session=? AND r.generation=? AND r.origin='display' AND d.status!='cancelled' "
            "ORDER BY d.sequence",
            (identity, session, source["claude_session_id"]))
        for delivery_id, payload, consumed, claimed in rows:
            other = json.loads(payload)["source"]
            if other.get("transcript_path") != source["transcript_path"]:
                continue
            if claimed == identity:
                return True
            stamp = source.get("timestamp") or time.time()
            same_prompt = other.get("prompt_end") is not None and other["prompt_end"] == source.get("prompt_end")
            if not same_prompt and not other["turn_start"] <= stamp <= other["turn_stop"]:
                continue
            reply = other["reply_normalized"][consumed:]
            if not reply:
                continue
            at = reply.find(text)
            if at < 0 and reply not in text:
                continue
            advance = at + len(text) if at >= 0 else len(reply)
            with self._db:
                updated = self._db.execute(
                    "UPDATE display_reply_sources SET consumed=consumed+? WHERE delivery_id=? AND consumed=?",
                    (advance, delivery_id, consumed))
                if updated.rowcount:
                    self._db.execute("INSERT INTO display_reply_claims VALUES(?,?)", (delivery_id, identity))
                    return True
        return False

    def has_blocking_deliveries(self, session_id: str) -> bool:
        """Pending items that hold the stream. An 'unknown' item already waits
        for the owner's resend decision and must not freeze new output."""
        return self._db.execute(
            "SELECT 1 FROM delivery_items WHERE session_id=? "
            "AND status NOT IN ('sent','cancelled','unknown') LIMIT 1", (session_id,),
        ).fetchone() is not None

    def update_delivery(self, delivery_id: str, *, payload: dict | None = None,
                        status: str | None = None, notice: str | None = None) -> None:
        updates, args, differences = [], [], []
        with self._db:
            if payload is not None:
                if self._db.execute("SELECT 1 FROM delivery_items WHERE id=?", (delivery_id,)).fetchone() is None:
                    return
                metadata = dict(payload)
                parts = metadata.pop("parts", None)
                self._save_delivery_parts(delivery_id, parts or [])
                if parts is not None:
                    metadata["parts"] = []
                payload = metadata
            for key, value in (("payload", payload), ("status", status), ("notice", notice)):
                if value is not None:
                    updates.append(f"{key}=?")
                    differences.append(f"{key} IS NOT ?")
                    args.append(json.dumps(value, ensure_ascii=False) if key == "payload" else value)
            if updates:
                self._db.execute("UPDATE delivery_items SET " + ",".join(updates)
                                 + " WHERE id=? AND (" + " OR ".join(differences) + ")",
                                 (*args, delivery_id, *args))

    def delivery_ack(self, delivery_id: str, part: int, message_id: int, *,
                     displayed_text: str | None = None) -> None:
        row = self._db.execute("SELECT session_id FROM delivery_items WHERE id=?", (delivery_id,)).fetchone()
        if row is None:
            raise ValueError("unknown delivery")
        with self._db:
            stored = self._db.execute("SELECT payload FROM delivery_parts WHERE delivery_id=? AND part=?",
                                      (delivery_id, part)).fetchone()
            if stored is None:
                # Lazily normalize legacy payloads, never scan historical deliveries
                # at startup. The transaction retains crash recovery semantics.
                item = self.delivery(delivery_id)
                payload = item["payload"]
                value = payload["parts"][part]
                self._save_delivery_parts(delivery_id, payload["parts"])
                metadata = dict(payload, parts=[])
                self._db.execute("UPDATE delivery_items SET payload=? WHERE id=?",
                                 (json.dumps(metadata, ensure_ascii=False), delivery_id))
            else:
                value = json.loads(stored[0])
            if displayed_text is not None:
                value["text"] = displayed_text
            value.update(status="sent", message_id=message_id)
            self._db.execute("UPDATE delivery_parts SET payload=? WHERE delivery_id=? AND part=?",
                             (json.dumps(value, ensure_ascii=False), delivery_id, part))
            self._db.execute("INSERT OR REPLACE INTO routes VALUES(?,?,?)",
                             (message_id, row[0], time.time()))

    def complete_delivery(self, delivery_id: str, event_id: str | None = None) -> None:
        with self._db:
            self._db.execute("UPDATE delivery_items SET status='sent' WHERE id=?", (delivery_id,))
            if event_id:
                self._db.execute("INSERT OR IGNORE INTO delivered_events VALUES(?,?)",
                                 (event_id, time.time()))

    def cancel_deliveries(self, *, before: float | None = None,
                          active_ids: set[str] | None = None,
                          allowed_delivery_ids: set[str] | None = None) -> int:
        """Retire unsafe backlog without dispatching it, including unknown sends."""
        allowed = allowed_delivery_ids or set()
        with self._db:
            rows = self._db.execute(
                "SELECT id,session_id,created_at,status FROM delivery_items "
                "WHERE status NOT IN ('sent','cancelled')"
            )
            cancelled = [(key,) for key, sid, created, status in rows
                         if (before is not None and created < before and status == "pending")
                         or (active_ids is not None and sid not in active_ids and key not in allowed)]
            if cancelled:
                self._db.executemany("UPDATE delivery_items SET status='cancelled' WHERE id=?", cancelled)
        return len(cancelled)

    def recover_deliveries(self) -> None:
        # A process may die between dispatch and recording its receipt.
        for item in self.deliveries():
            changed = False
            for part in item["payload"].get("parts", []):
                if part.get("status") == "sending":
                    part["status"] = "unknown"
                    changed = True
            if changed:
                self.update_delivery(item["id"], payload=item["payload"], status="unknown")

    def retry_delivery(self, delivery_id: str) -> str | None:
        item = self.delivery(delivery_id)
        if item is None or item["status"] not in {"unknown", "failed"}:
            return None
        for part in item["payload"].get("parts", []):
            if part.get("status") in {"unknown", "failed"}:
                part["status"] = "pending"
        self.update_delivery(delivery_id, payload=item["payload"], status="pending", notice="")
        return str(item["session_id"])

    def record_seen(self, session_id: str, record_id: str) -> bool:
        return self._db.execute("SELECT 1 FROM delivery_records WHERE session_id=? AND record_id=?",
                                (session_id, record_id)).fetchone() is not None

    def mark_record_seen(self, session_id: str, record_id: str) -> None:
        self._db.execute("INSERT OR IGNORE INTO delivery_records VALUES(?,?)", (session_id, record_id))
        self._db.commit()

    def consume_stop_fallback(self, session: str, event_id: str, remaining: list[dict],
                              records: list[str]) -> bool:
        """Link the transcript identities to the queued Stop before retiring its match."""
        row = self._db.execute(
            "SELECT id FROM delivery_items WHERE session_id=? AND source_key=? AND status!='cancelled'",
            (session, "hook:" + event_id)).fetchone()
        if row is None:
            return False
        with self._db:
            self._db.executemany(
                "INSERT OR IGNORE INTO stop_reply_claims VALUES(?,?,?)",
                ((session, record, row[0]) for record in records))
            self._db.executemany("INSERT OR IGNORE INTO delivery_records VALUES(?,?)",
                                 ((session, record) for record in records))
            self._db.execute("UPDATE settings SET value=? WHERE key=?",
                             (json.dumps(remaining), "stop_fallbacks:" + session))
        return True

    def mark_records_seen(self, session_id: str, record_ids) -> None:
        """Batch bootstrap identities; safe to run in a worker thread."""
        with closing(sqlite3.connect(self._path, timeout=5)) as db, db:
            db.executemany("INSERT OR IGNORE INTO delivery_records VALUES(?,?)",
                           ((session_id, record_id) for record_id in record_ids))

    def filter_unseen_records(self, session_id: str, records) -> tuple:
        """Filter a reconstruction off the event loop with a private connection."""
        unseen = []
        seen = set()
        with closing(sqlite3.connect(self._path, timeout=5)) as db, db:
            for record in records:
                if record.record_id in seen:
                    continue
                seen.add(record.record_id)
                if db.execute("SELECT 1 FROM delivery_records WHERE session_id=? AND record_id=?",
                              (session_id, record.record_id)).fetchone() is None:
                    unseen.append(record)
        return tuple(unseen)

    def transcript_watermark(self, session_id: str, path: str, claude_id: str) -> float:
        """The generation mark is shared by aliases; the session floor survives rotation."""
        path = str(Path(path).resolve()) if path else ""
        row = self._db.execute(
            "SELECT MAX(timestamp) FROM (SELECT timestamp FROM transcript_watermarks "
            "WHERE transcript_path=? AND claude_session_id=? UNION ALL "
            "SELECT timestamp FROM session_watermarks WHERE session_id=?)",
            (path, claude_id, session_id),
        ).fetchone()
        return float(row[0] or 0)

    def has_transcript_watermark(self, path: str, claude_id: str) -> bool:
        return self._db.execute(
            "SELECT 1 FROM transcript_watermarks WHERE transcript_path=? AND claude_session_id=?",
            (str(Path(path).resolve()), claude_id),
        ).fetchone() is not None

    def advance_transcript_watermark(self, session_id: str, path: str, claude_id: str,
                                     timestamp: float, record_id: str = "") -> None:
        if not math.isfinite(timestamp) or timestamp < 0:
            return
        if timestamp > time.time() + 120:
            logging.getLogger(__name__).warning("Ignoring future transcript watermark %s", timestamp)
            return
        path = str(Path(path).resolve()) if path else ""
        with self._db:
            self._db.execute(
                "INSERT INTO transcript_watermarks VALUES(?,?,?) ON CONFLICT(transcript_path,claude_session_id) "
                "DO UPDATE SET timestamp=excluded.timestamp WHERE timestamp<excluded.timestamp", (path, claude_id, timestamp))
            self._db.execute(
                "INSERT INTO session_watermarks VALUES(?,?) ON CONFLICT(session_id) "
                "DO UPDATE SET timestamp=excluded.timestamp WHERE timestamp<excluded.timestamp", (session_id, timestamp))
            floor = self.transcript_watermark(session_id, path, claude_id)
            self._db.execute("DELETE FROM watermark_identities WHERE transcript_path=? "
                             "AND claude_session_id=? AND timestamp<?", (path, claude_id, floor))
            if record_id and timestamp == floor:
                self._db.execute("INSERT OR IGNORE INTO watermark_identities VALUES(?,?,?,?)",
                                 (path, claude_id, timestamp, record_id))
                # Full delivered/skipped identities remain in delivery_records;
                # this frontier cache is deliberately bounded.
                self._db.execute("DELETE FROM watermark_identities WHERE rowid IN ("
                    "SELECT rowid FROM watermark_identities WHERE transcript_path=? AND claude_session_id=? "
                    "ORDER BY rowid DESC LIMIT -1 OFFSET 2048)", (path, claude_id))

    def watermark_identity_seen(self, path: str, claude_id: str, timestamp: float, record_id: str) -> bool:
        return self._db.execute("SELECT 1 FROM watermark_identities WHERE transcript_path=? "
            "AND claude_session_id=? AND timestamp=? AND record_id=?",
            (str(Path(path).resolve()) if path else "", claude_id, timestamp, record_id)).fetchone() is not None

    def transcript_generation(self, session_id: str, path: str, claude_id: str) -> dict | None:
        path = str(Path(path).resolve())
        row = self._db.execute(
            "SELECT byte_offset,fingerprint,incremental,scan_offset,partial_start,prompt_end FROM transcript_generations "
            "WHERE session_id=? AND transcript_path=? AND claude_session_id=?",
            (session_id, path, claude_id),
        ).fetchone()
        return None if row is None else {
            "byte_offset": row[0], "fingerprint": row[1], "incremental": bool(row[2]),
            "scan_offset": row[0] if row[3] is None else row[3], "partial_start": row[4],
            "prompt_end": row[5],
        }

    def transcript_occurrences(self, session_id: str, path: str, claude_id: str) -> dict[str, int]:
        """Load once per process; caller may offload the initial SQLite read.

        The returned cache is read-only to consumers. Incremental scans return
        deltas, avoiding a history-sized copy or serialization on every append.
        """
        key = (session_id, str(Path(path).resolve()), claude_id)
        if key not in self._transcript_counts:
            with closing(sqlite3.connect(self._path, timeout=5)) as db, db:
                self._transcript_counts[key] = dict(db.execute(
                    "SELECT identity,occurrences FROM transcript_occurrences "
                    "WHERE session_id=? AND transcript_path=? AND claude_session_id=?", key,
                ))
        return self._transcript_counts[key]

    def transcript_pending_tools(self, session_id: str, path: str, claude_id: str) -> PendingTools:
        key = (session_id, str(Path(path).resolve()), claude_id)
        if key not in self._transcript_pending:
            with closing(sqlite3.connect(self._path, timeout=5)) as db, db:
                values = {}
                for tool_id, payload in db.execute(
                    "SELECT tool_id,payload FROM transcript_pending_tools "
                    "WHERE session_id=? AND transcript_path=? AND claude_session_id=?", key,
                ):
                    value = json.loads(payload)
                    value[1] = tuple(AssistantFile(**item) for item in value[1])
                    values[tool_id] = tuple(value)
                self._transcript_pending[key] = PendingTools(values)
        return self._transcript_pending[key]

    def ready_transcript_records(self, session_id: str, path: str, claude_id: str,
                                 result, *, reset: bool = False) -> tuple:
        """Release indexed ready rows; preserve parsed output across replacement.

        On rewrite, old withheld text/validated files retain delivery ownership
        and precede the new generation. Only unconfirmed tool origins are reset.
        """
        previous = []
        with closing(sqlite3.connect(self._path, timeout=5)) as db, db:
            query = ("SELECT payload FROM transcript_deferred_records WHERE session_id=? "
                     "AND transcript_path=? AND claude_session_id=?")
            args = (session_id, str(Path(path).resolve()), claude_id)
            if not reset:
                query += " AND new_offset<=?"
                args += (result.new_offset,)
            for (payload,) in db.execute(query, args):
                value = json.loads(payload)
                value["files"] = tuple(AssistantFile(**item) for item in value["files"])
                previous.append(AssistantRecord(**value))
        order = lambda record: (record.start_offset, record.order)
        if reset:
            return tuple(sorted(previous, key=order)) + result.records
        return tuple(sorted(previous + list(result.records), key=order))

    def save_transcript_generation(self, session_id: str, path: str, claude_id: str,
                                   offset: int, fingerprint: str, *,
                                   occurrences: dict[str, int] | None = None,
                                   reset_occurrences: bool = False,
                                   scan_offset: int | None = None, partial_start: int | None = None,
                                   pending_tools: dict | None = None, deferred_records: tuple = (),
                                   prompt_end: int | None = None) -> None:
        """Commit cursor and counter deltas together, using a thread-local DB.

        Passing no counts retains legacy byte-only semantics. Rewrites replace
        counts once; normal appends write only identities in the new suffix.
        """
        key = (session_id, str(Path(path).resolve()), claude_id)
        scan_offset = offset if scan_offset is None else scan_offset
        with closing(sqlite3.connect(self._path, timeout=5)) as db, db:
            if reset_occurrences or occurrences is None:
                for table in ("transcript_occurrences", "transcript_pending_tools", "transcript_deferred_records"):
                    db.execute(f"DELETE FROM {table} WHERE session_id=? "
                               "AND transcript_path=? AND claude_session_id=?", key)
            if occurrences:
                db.executemany("INSERT INTO transcript_occurrences VALUES(?,?,?,?,?) "
                               "ON CONFLICT(session_id,transcript_path,claude_session_id,identity) "
                               "DO UPDATE SET occurrences=excluded.occurrences "
                               "WHERE occurrences IS NOT excluded.occurrences",
                               ((*key, identity, count) for identity, count in occurrences.items()))
            for tool_id, value in (pending_tools or {}).items():
                if value is None:
                    db.execute("DELETE FROM transcript_pending_tools WHERE session_id=? "
                               "AND transcript_path=? AND claude_session_id=? AND tool_id=?", (*key, tool_id))
                else:
                    payload = list(value)
                    payload[1] = [asdict(item) for item in value[1]]
                    db.execute("INSERT OR REPLACE INTO transcript_pending_tools VALUES(?,?,?,?,?)",
                               (*key, tool_id, json.dumps(payload, ensure_ascii=False)))
            if deferred_records:
                db.executemany("INSERT OR REPLACE INTO transcript_deferred_records VALUES(?,?,?,?,?,?)",
                               ((*key, record.record_id, record.new_offset,
                                 json.dumps(asdict(record), ensure_ascii=False)) for record in deferred_records))
            # Released rows have already been handed to durable delivery ownership.
            db.execute("DELETE FROM transcript_deferred_records WHERE session_id=? "
                       "AND transcript_path=? AND claude_session_id=? AND new_offset<=?", (*key, offset))
            if prompt_end is None and not reset_occurrences:
                previous = db.execute("SELECT prompt_end FROM transcript_generations WHERE session_id=? "
                                      "AND transcript_path=? AND claude_session_id=?", key).fetchone()
                prompt_end = previous[0] if previous else None
            db.execute("INSERT INTO transcript_generations "
                       "(session_id,transcript_path,claude_session_id,byte_offset,fingerprint,incremental,scan_offset,partial_start,prompt_end) "
                       "VALUES(?,?,?,?,?,?,?,?,?) "
                       "ON CONFLICT(session_id,transcript_path,claude_session_id) DO UPDATE SET "
                       "byte_offset=excluded.byte_offset,fingerprint=excluded.fingerprint,"
                       "incremental=excluded.incremental,scan_offset=excluded.scan_offset,"
                       "partial_start=excluded.partial_start,prompt_end=excluded.prompt_end "
                       "WHERE byte_offset IS NOT excluded.byte_offset OR fingerprint IS NOT excluded.fingerprint "
                       "OR incremental IS NOT excluded.incremental OR scan_offset IS NOT excluded.scan_offset "
                       "OR partial_start IS NOT excluded.partial_start OR prompt_end IS NOT excluded.prompt_end",
                       (*key, offset, fingerprint, int(occurrences is not None),
                        scan_offset, partial_start, prompt_end))
        if reset_occurrences or occurrences is None:
            self._transcript_counts.pop(key, None)
            self._transcript_pending.pop(key, None)
        # If a generation was not loaded, don't cache only its delta.
        if key in self._transcript_counts:
            self._transcript_counts[key].update(occurrences or {})
        elif reset_occurrences:
            self._transcript_counts[key] = dict(occurrences or {})
        if key in self._transcript_pending:
            self._transcript_pending[key].apply(pending_tools or {})
        elif reset_occurrences:
            self._transcript_pending[key] = PendingTools(pending_tools or {})

    def close(self) -> None:
        self.closed = True
        self._db.close()

    def get_setting(self, key: str) -> str | None:
        row = self._db.execute(
            "SELECT value FROM settings WHERE key = ?", (key,)
        ).fetchone()
        return None if row is None else str(row[0])

    def settings_with_prefix(self, prefix: str) -> list[tuple[str, str]]:
        return [(str(key), str(value)) for key, value in self._db.execute(
            "SELECT key,value FROM settings WHERE substr(key,1,?)=? ORDER BY key",
            (len(prefix), prefix),
        )]

    def set_setting(self, key: str, value: str) -> None:
        self._db.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE value IS NOT excluded.value",
            (key, value),
        )
        self._db.commit()

    def clear_setting(self, key: str) -> None:
        self._db.execute("DELETE FROM settings WHERE key=?", (key,))
        self._db.commit()

    def work_view_enabled(self) -> bool:
        return self.get_setting("work_view_default") == "1"

    def set_work_view(self, enabled: bool) -> None:
        self.set_setting("work_view_default", "1" if enabled else "0")

    def session_keyboard_enabled(self) -> bool:
        return self.get_setting("session_keyboard_enabled") != "0"

    def active_session(self) -> str | None:
        return self.get_setting("active_session")

    def recent_sessions(self) -> list[str]:
        return [
            part
            for part in (self.get_setting("recent_sessions") or "").split(",")
            if part
        ][:3]

    def set_active_session(self, session_id: str) -> None:
        previous = [
            part
            for part in self.recent_sessions()
            if part and part != session_id
        ]
        recent = [session_id, *previous][:3]
        self.set_setting("active_session", session_id)
        self.set_setting("recent_sessions", ",".join(recent))
        # Any new choice supersedes the notice about an automatic switch.
        self._db.execute("DELETE FROM settings WHERE key='auto_switch'")
        self._db.commit()

    def owner_activity(self) -> dict[str, float]:
        """When the owner last sent anything (text, voice, file) to each session."""
        rows = self._db.execute(
            "SELECT session_id, MAX(created_at) FROM attachment_queue GROUP BY session_id"
        ).fetchall()
        return {str(row[0]): float(row[1]) for row in rows if row[1] is not None}

    def clear_active_session(self, session_id: str) -> None:
        if self.active_session() != session_id:
            return
        self._db.execute("DELETE FROM settings WHERE key='active_session'")
        self._db.commit()

    def set_pending_question(
        self, payload: dict[str, object], *, activate: bool = True, input_id: int | None = None
    ) -> None:
        event_id = str(payload.get("event_id") or "")
        if not event_id:
            raise ValueError("pending question requires event_id")
        self._db.execute(
            "INSERT INTO pending_questions VALUES(?,?,?,?) "
            "ON CONFLICT(event_id) DO UPDATE SET "
            "session_id=excluded.session_id,payload=excluded.payload,"
            "updated_at=excluded.updated_at",
            (
                event_id,
                str(payload.get("session_id") or "") or None,
                json.dumps(payload, ensure_ascii=False),
                time.time(),
            ),
        )
        if activate:
            self._db.execute(
                "INSERT INTO settings(key,value) VALUES('active_pending_event',?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE value IS NOT excluded.value",
                (event_id,),
            )
        if input_id is not None:
            self._db.execute(
                "UPDATE attachment_queue SET status='delivered',delivered_at=?,completed_at=? "
                "WHERE id=? AND status IN ('pending','blocked') AND removed=0", (time.time(), time.time(), input_id),
            )
        self._db.commit()

    def pending_question(self, event_id: str | None = None) -> dict[str, object] | None:
        target = event_id or self.get_setting("active_pending_event")
        if not target:
            return None
        row = self._db.execute(
            "SELECT payload FROM pending_questions WHERE event_id=?", (target,)
        ).fetchone()
        if row is None:
            if event_id is None:
                self._db.execute(
                    "DELETE FROM settings WHERE key='active_pending_event'"
                )
                self._db.commit()
            return None
        try:
            payload = json.loads(str(row[0]))
        except json.JSONDecodeError:
            self.clear_pending_question(target)
            return None
        return payload if isinstance(payload, dict) else None

    def clear_pending_question(self, event_id: str | None = None) -> None:
        target = event_id or self.get_setting("active_pending_event")
        if target:
            self._db.execute(
                "DELETE FROM pending_questions WHERE event_id=?", (target,)
            )
        if not event_id or self.get_setting("active_pending_event") == target:
            self._db.execute(
                "DELETE FROM settings WHERE key='active_pending_event'"
            )
        self._db.commit()

    def sweep_expired_questions(self, now: float | None = None) -> list[str]:
        current = time.time() if now is None else now
        expired: list[str] = []
        rows = self._db.execute(
            "SELECT event_id,payload FROM pending_questions"
        ).fetchall()
        for event_id, raw_payload in rows:
            try:
                payload = json.loads(str(raw_payload))
                expires_at = float(payload.get("expires_at") or 0)
            except (json.JSONDecodeError, TypeError, ValueError, AttributeError):
                expires_at = 0
            if expires_at <= current:
                expired.append(str(event_id))
        if not expired:
            return []
        placeholders = ",".join("?" for _ in expired)
        self._db.execute(
            f"DELETE FROM pending_questions WHERE event_id IN ({placeholders})",
            expired,
        )
        active = self.get_setting("active_pending_event")
        if active in expired:
            self._db.execute(
                "DELETE FROM settings WHERE key='active_pending_event'"
            )
        self._db.commit()
        return expired

    def pending_question_count(self) -> int:
        row = self._db.execute("SELECT COUNT(*) FROM pending_questions").fetchone()
        return int(row[0]) if row else 0

    def pending_questions(self) -> list[dict[str, object]]:
        values: list[dict[str, object]] = []
        for (raw,) in self._db.execute(
            "SELECT payload FROM pending_questions ORDER BY updated_at"
        ).fetchall():
            try:
                value = json.loads(str(raw))
            except json.JSONDecodeError:
                continue
            if isinstance(value, dict):
                values.append(value)
        return values

    def set_owner_chat(self, chat_id: int) -> None:
        self.set_setting("owner_chat_id", str(chat_id))

    def owner_chat(self) -> int | None:
        value = self.get_setting("owner_chat_id")
        return int(value) if value else None

    def remember_route(self, message_id: int, session_id: str) -> None:
        self._db.execute(
            "INSERT OR REPLACE INTO routes VALUES(?,?,?)",
            (message_id, session_id, time.time()),
        )
        self._db.execute(
            "DELETE FROM routes WHERE created_at < ?", (time.time() - 30 * 86400,)
        )
        self._db.commit()

    def route_for_message(self, message_id: int) -> str | None:
        row = self._db.execute(
            "SELECT session_id FROM routes WHERE telegram_message_id = ?",
            (message_id,),
        ).fetchone()
        return None if row is None else str(row[0])

    def claim_update(self, update_id: int) -> bool:
        cursor = self._db.execute(
            "INSERT OR IGNORE INTO processed_updates VALUES(?,?)",
            (update_id, time.time()),
        )
        self._db.execute(
            "DELETE FROM processed_updates WHERE processed_at < ?",
            (time.time() - 30 * 86400,),
        )
        self._db.commit()
        return cursor.rowcount == 1

    def update_processed(self, update_id: int) -> bool:
        row = self._db.execute(
            "SELECT 1 FROM processed_updates WHERE update_id=?", (update_id,)
        ).fetchone()
        return row is not None

    def mark_update_processed(self, update_id: int) -> None:
        self.claim_update(update_id)

    def create_action(
        self,
        action: str,
        payload: dict[str, object],
        *,
        ttl: int = 600,
        group_id: str | None = None,
    ) -> str:
        token = secrets.token_urlsafe(9)
        now = time.time()
        self._db.execute("DELETE FROM action_tokens WHERE expires_at < ?", (now,))
        self._db.execute(
            "INSERT INTO action_tokens(token,action,payload,expires_at,group_id) "
            "VALUES(?,?,?,?,?)",
            (
                token,
                action,
                json.dumps(payload, ensure_ascii=False),
                now + ttl,
                group_id,
            ),
        )
        self._db.commit()
        return token

    def status_action(self, action: str, payload: dict[str, object]) -> str:
        """Repeated status views share the same currently actionable button."""
        row = self._db.execute(
            "SELECT token FROM action_tokens WHERE action=? AND payload=? "
            "AND expires_at>? AND group_id IS NULL LIMIT 1",
            (action, json.dumps(payload, ensure_ascii=False), time.time()),
        ).fetchone()
        return row[0] if row else self.create_action(action, payload)

    def consume_action(self, token: str) -> tuple[str, dict[str, object]] | None:
        row = self._db.execute(
            "SELECT action,payload,expires_at,group_id FROM action_tokens WHERE token=?",
            (token,),
        ).fetchone()
        if row is None:
            return None
        if float(row[2]) < time.time():
            # A short-lived button can share a group with longer-lived ones.
            self._db.execute("DELETE FROM action_tokens WHERE token=?", (token,))
            self._db.commit()
            return None
        if row[0] in {
            "attachment_retry", "attachment_reassign", "attachment_clear",
        }:
            # Summary buttons remain usable after an unchanged transient error.
            # Destructive confirmation tokens below are still single-use.
            pass
        elif row[3]:
            self._db.execute("DELETE FROM action_tokens WHERE group_id=?", (row[3],))
        else:
            self._db.execute("DELETE FROM action_tokens WHERE token=?", (token,))
        self._db.commit()
        try:
            payload = json.loads(str(row[1]))
        except json.JSONDecodeError:
            return None
        if not isinstance(payload, dict):
            return None
        return str(row[0]), payload

    def invalidate_action_group(self, group_id: str) -> None:
        if not group_id:
            return
        self._db.execute("DELETE FROM action_tokens WHERE group_id=?", (group_id,))
        self._db.commit()

    def event_delivered(self, event_id: str) -> bool:
        row = self._db.execute(
            "SELECT 1 FROM delivered_events WHERE event_id=?", (event_id,)
        ).fetchone()
        return row is not None

    def mark_event_delivered(self, event_id: str) -> None:
        now = time.time()
        self._db.execute(
            "INSERT OR IGNORE INTO delivered_events VALUES(?,?)", (event_id, now)
        )
        self._db.execute(
            "DELETE FROM delivered_events WHERE delivered_at < ?",
            (now - 30 * 86400,),
        )
        self._db.commit()

    def cursor(self, session_id: str) -> dict[str, object] | None:
        row = self._db.execute(
            "SELECT claude_session_id,transcript_path,byte_offset,last_status,pending "
            "FROM cursors WHERE session_id=?",
            (session_id,),
        ).fetchone()
        if row is None:
            return None
        return {
            "claude_session_id": row[0],
            "transcript_path": row[1],
            "byte_offset": int(row[2]),
            "last_status": row[3],
            "pending": bool(row[4]),
        }

    def cursors(self) -> dict[str, dict[str, object]]:
        rows = self._db.execute(
            "SELECT session_id,claude_session_id,transcript_path,byte_offset,"
            "last_status,pending FROM cursors"
        ).fetchall()
        return {
            str(row[0]): {
                "claude_session_id": row[1],
                "transcript_path": row[2],
                "byte_offset": int(row[3]),
                "last_status": row[4],
                "pending": bool(row[5]),
            }
            for row in rows
        }

    def cursor_updated_at(self, session_id: str) -> float | None:
        row = self._db.execute(
            "SELECT updated_at FROM cursors WHERE session_id=?", (session_id,)
        ).fetchone()
        return None if row is None else float(row[0])

    def save_cursor(
        self,
        session_id: str,
        *,
        claude_session_id: str | None,
        transcript_path: str | None,
        byte_offset: int,
        last_status: str | None,
        pending: bool,
    ) -> None:
        previous = self.cursor(session_id) or {}
        if previous == {"claude_session_id": claude_session_id, "transcript_path": transcript_path,
                        "byte_offset": byte_offset, "last_status": last_status, "pending": pending}:
            return
        if pending and (not previous.get("pending")
                        or previous.get("claude_session_id") != claude_session_id
                        or previous.get("transcript_path") != transcript_path):
            self.set_setting("pending_started_at:" + session_id, str(time.time()))
        self._db.execute(
            """
            INSERT INTO cursors VALUES(?,?,?,?,?,?,?)
            ON CONFLICT(session_id) DO UPDATE SET
              claude_session_id=excluded.claude_session_id,
              transcript_path=excluded.transcript_path,
              byte_offset=excluded.byte_offset,
              last_status=excluded.last_status,
              pending=excluded.pending,
              updated_at=excluded.updated_at
            """,
            (
                session_id,
                claude_session_id,
                transcript_path,
                byte_offset,
                last_status,
                int(pending),
                time.time(),
            ),
        )
        self._db.commit()

    def mark_pending(self, session_id: str) -> None:
        self.set_setting("pending_started_at:" + session_id, str(time.time()))
        cursor = self.cursor(session_id) or {}
        self.save_cursor(
            session_id,
            claude_session_id=cursor.get("claude_session_id"),  # type: ignore[arg-type]
            transcript_path=cursor.get("transcript_path"),  # type: ignore[arg-type]
            byte_offset=int(cursor.get("byte_offset", 0)),
            last_status=cursor.get("last_status"),  # type: ignore[arg-type]
            pending=True,
        )

    def live_cursor(self, session_id: str) -> dict[str, object] | None:
        row = self._db.execute(
            "SELECT claude_session_id,transcript_path,byte_offset "
            "FROM live_cursors WHERE session_id=?", (session_id,)
        ).fetchone()
        if row is None:
            return None
        return {
            "claude_session_id": row[0],
            "transcript_path": row[1],
            "byte_offset": int(row[2]),
        }

    def save_live_cursor(
        self,
        session_id: str,
        *,
        claude_session_id: str | None,
        transcript_path: str,
        byte_offset: int,
    ) -> None:
        if self.live_cursor(session_id) == {"claude_session_id": claude_session_id,
                                            "transcript_path": transcript_path, "byte_offset": byte_offset}:
            return
        self._db.execute(
            "INSERT INTO live_cursors VALUES(?,?,?,?,?) "
            "ON CONFLICT(session_id) DO UPDATE SET "
            "claude_session_id=excluded.claude_session_id," 
            "transcript_path=excluded.transcript_path," 
            "byte_offset=excluded.byte_offset,updated_at=excluded.updated_at",
            (session_id, claude_session_id, transcript_path, byte_offset, time.time()),
        )
        self._db.commit()

    def clear_live_cursor(self, session_id: str) -> None:
        self._db.execute("DELETE FROM live_cursors WHERE session_id=?", (session_id,))
        self._db.commit()


    def _attachment_rows(self, sql: str, args: tuple = ()) -> list[dict]:
        cursor = self._db.execute(sql, args)
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]

    def topics(self, chat_id: int) -> list[dict]:
        return self._attachment_rows("SELECT * FROM session_topics WHERE chat_id=? "
                                     "AND status IN ('open','closing','closed')", (chat_id,))

    def topic(self, chat_id: int, session_id: str) -> dict | None:
        rows = self._attachment_rows("SELECT * FROM session_topics WHERE chat_id=? AND session_id=?",
                                     (chat_id, session_id))
        return rows[0] if rows else None

    def topic_by_thread(self, chat_id: int, thread_id: int) -> dict | None:
        rows = self._attachment_rows("SELECT * FROM session_topics WHERE chat_id=? AND thread_id=? "
                                     "AND status IN ('open','closing','closed')", (chat_id, thread_id))
        return rows[0] if rows else None

    def topic_delivery_pending(self, session_id: str) -> bool:
        if (self.cursor(session_id) or {}).get("pending") or self.has_blocking_deliveries(session_id):
            return True
        return self._db.execute(
            "SELECT 1 FROM attachment_queue WHERE session_id=? AND signal_dirty=1 "
            "AND signal_chat_id IS NOT NULL LIMIT 1", (session_id,)
        ).fetchone() is not None

    def can_begin_topic(self, chat_id: int, session_id: str, now: float) -> bool:
        row = self.topic(chat_id, session_id)
        if row and row["status"] == "pending":
            if row["retry_at"] is not None or now < row["created_at"] + 120:
                return False
        elif row and row["status"] not in {"rejected", "deleted", "ended"}:
            return False
        count = self._db.execute("SELECT count(*) FROM topic_attempts WHERE chat_id=? "
                                 "AND started>?", (chat_id, now - 60)).fetchone()[0]
        return count < 5

    def begin_topic(self, chat_id: int, session_id: str, name: str, now: float) -> int | None:
        """Commit the intent and spend its rate-limit slot before contacting Telegram."""
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            if not self.can_begin_topic(chat_id, session_id, now):
                return None
            row = self.topic(chat_id, session_id)
            if row and row["status"] == "pending":
                attempt = row["attempt_id"]
                self._db.execute("UPDATE session_topics SET retry_at=? WHERE attempt_id=?", (now, attempt))
                # The original attempt is already outside the one-minute rate
                # window. Its journal row may even have expired during downtime.
                self._db.execute("INSERT OR REPLACE INTO topic_attempts(id,chat_id,name,started,retried) "
                                 "VALUES(?,?,?,?,1)", (attempt, chat_id, row["name"], now))
                logging.getLogger(__name__).warning(
                    "Retrying unconfirmed topic creation for %s once; a duplicate topic is possible", session_id
                )
                return attempt
            self._db.execute("DELETE FROM topic_attempts WHERE chat_id=? AND started<=? "
                             "AND thread_id IS NULL AND retried=0 AND id NOT IN "
                             "(SELECT attempt_id FROM session_topics WHERE chat_id=?)",
                             (chat_id, now - 60, chat_id))
            # Active mappings outlive the seven-day attempt journal. SQLite's
            # implicit rowid allocator would reuse their IDs after pruning.
            attempt = self._db.execute(
                "SELECT 1 + MAX(COALESCE((SELECT MAX(id) FROM topic_attempts), 0), "
                "COALESCE((SELECT MAX(attempt_id) FROM session_topics), 0))"
            ).fetchone()[0]
            self._db.execute("INSERT INTO topic_attempts(id,chat_id,name,started) "
                             "VALUES(?,?,?,?)", (attempt, chat_id, name, now))
            self._db.execute("INSERT OR REPLACE INTO session_topics "
                             "(chat_id,session_id,name,status,created_at,attempt_id) "
                             "VALUES(?,?,?,'pending',?,?)", (chat_id, session_id, name, now, attempt))
            return attempt

    def finish_topic(self, attempt: int, thread_id: int) -> int | None:
        with self._db:
            self._db.execute("UPDATE session_topics SET status='open',thread_id=?,retry_at=NULL "
                             "WHERE attempt_id=? AND status='pending'", (thread_id, attempt))
            self._db.execute("UPDATE topic_attempts SET thread_id=? WHERE id=?", (thread_id, attempt))
            row = self._db.execute("SELECT thread_id FROM session_topics WHERE attempt_id=?",
                                   (attempt,)).fetchone()
            return row[0] if row else None

    def recover_topic(self, chat_id: int, thread_id: int, name: str, created: float | None) -> None:
        """Match a trusted creation service message only to an unambiguous intent."""
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            if self._db.execute(
                    "SELECT 1 FROM session_topics WHERE chat_id=? AND thread_id=? UNION ALL "
                    "SELECT 1 FROM topic_attempts WHERE chat_id=? AND thread_id=? LIMIT 1",
                    (chat_id, thread_id, chat_id, thread_id)).fetchone():
                return
            rows = self._db.execute("SELECT attempt_id,created_at FROM session_topics WHERE chat_id=? "
                                    "AND status='pending' AND name=?", (chat_id, name)).fetchall()
            if len(rows) != 1:
                return
            attempt, started = rows[0]
            if created is not None and created < int(started):
                return
            # Another retried creation can still emit a second service message
            # with this name after its canonical thread has been bound.
            if self._db.execute("SELECT 1 FROM topic_attempts WHERE chat_id=? AND name=? "
                                "AND retried=1 AND id!=?", (chat_id, name, attempt)).fetchone():
                return
            self.finish_topic(attempt, thread_id)

    def set_topic_status(self, attempt: int, old: str, new: str) -> bool:
        with self._db:
            return bool(self._db.execute("UPDATE session_topics SET status=? "
                                         "WHERE attempt_id=? AND status=?", (new, attempt, old)).rowcount)

    def schedule_topic_delete(self, attempt: int, delete_after: float) -> bool:
        """closing -> closed with the moment the topic may be deleted."""
        with self._db:
            return bool(self._db.execute("UPDATE session_topics SET status='closed', retry_at=? "
                                         "WHERE attempt_id=? AND status='closing'",
                                         (delete_after, attempt)).rowcount)

    def remove_topic_now(self, chat_id: int, session_id: str) -> bool:
        """The owner asked to clear a finished session's topic without waiting."""
        with self._db:
            return bool(self._db.execute("UPDATE session_topics SET retry_at=? WHERE chat_id=? "
                                         "AND session_id=? AND status='closed'",
                                         (time.time(), chat_id, session_id)).rowcount)

    def rebind_topic(self, attempt: int, session_id: str) -> bool:
        """A resumed session continues the stopped one's conversation in its topic."""
        with self._db:
            self._db.execute("BEGIN IMMEDIATE")
            row = self._db.execute("SELECT chat_id FROM session_topics WHERE attempt_id=? "
                                   "AND status IN ('closing','closed')", (attempt,)).fetchone()
            if row is None or self._db.execute("SELECT 1 FROM settings WHERE key=?",
                                               (f"topic_card:{attempt}",)).fetchone():
                # Its card is out and the topic may already be deleted in Telegram.
                return False
            taken = self._db.execute("SELECT status FROM session_topics WHERE chat_id=? AND session_id=?",
                                     (row[0], session_id)).fetchone()
            if taken is not None and taken[0] not in {"rejected", "ended", "deleted"}:
                return False
            self._db.execute("DELETE FROM session_topics WHERE chat_id=? AND session_id=?", (row[0], session_id))
            return bool(self._db.execute("UPDATE session_topics SET session_id=?, status='open', retry_at=NULL "
                                         "WHERE attempt_id=?", (session_id, attempt)).rowcount)

    def dismissed_topics(self, chat_id: int) -> list[str]:
        return [str(row[0]) for row in self._db.execute(
            "SELECT session_id FROM session_topics WHERE chat_id=? AND status='deleted'", (chat_id,))]

    def end_dismissed_topics(self, chat_id: int, stopped: set[str]) -> None:
        """A topic the owner deleted stays gone only while its session runs."""
        if not stopped:
            return
        with self._db:
            self._db.executemany("UPDATE session_topics SET status='ended' WHERE chat_id=? "
                                 "AND session_id=? AND status='deleted'",
                                 [(chat_id, sid) for sid in stopped])

    def begin_topic_rename(self, attempt: int, now: float) -> bool:
        with self._db:
            return bool(self._db.execute("UPDATE session_topics SET rename_at=? WHERE attempt_id=? "
                                         "AND (rename_at IS NULL OR rename_at<=?)",
                                         (now, attempt, now - 60)).rowcount)

    def save_topic_name(self, attempt: int, name: str) -> None:
        with self._db:
            self._db.execute("UPDATE session_topics SET name=? WHERE attempt_id=?", (name, attempt))

    def session_title(self, session_id: str, title: str | None = None) -> str:
        """One durable naming policy for every ingress and deferred route."""
        key = "session_title:" + session_id
        remembered = self.get_setting(key)
        if title and title != session_id:
            if title != remembered:
                in_transaction = self._db.in_transaction
                self._db.execute("INSERT OR REPLACE INTO settings VALUES(?,?)", (key, title))
                if not in_transaction:
                    self._db.commit()
            return title
        if remembered:
            return remembered
        row = self._db.execute("SELECT title FROM attachment_batches WHERE session_id=? "
            "AND title!=session_id ORDER BY id DESC LIMIT 1", (session_id,)).fetchone()
        return str(row[0]) if row else session_id

    def _enqueue_attachment(
        self, session_id: str, path: str, label: str, caption: str,
        telegram_message_id: int | None, media_group_id: str | None,
        *, title: str | None, current: float, file_id: str | None = None,
        update_id: int | None = None, inbox_only: bool = False,
        kind: str = "attachment", original_name: str = "",
        question_route: dict | None = None, reply_to_message_id: int | None = None,
        input_in_session_topic: bool = False,
    ) -> dict:
        previous = self._attachment_rows(
            "SELECT * FROM attachment_batches WHERE session_id=? ORDER BY id DESC LIMIT 1",
            (session_id,),
        )
        batch = previous[0] if previous else None
        # Text is its own batch and closes the previous one, preserving file/text/file FIFO.
        if kind in {"text", "control"} or reply_to_message_id is not None:
            self._db.execute("UPDATE attachment_batches SET closed=1 WHERE session_id=?", (session_id,))
            batch = None
        if batch and not batch["closed"] and (
            current - batch["updated_at"] < 3.0
            or (media_group_id and media_group_id == batch["media_group_id"])
        ):
            batch_id = int(batch["id"])
            self._db.execute(
                "UPDATE attachment_batches SET updated_at=?,media_group_id=?,summary_legacy_quiet=0,summary_dirty=1,summary_revision=summary_revision+1 WHERE id=?",
                (current, media_group_id, batch_id),
            )
        else:
            cursor = self._db.execute(
                "INSERT INTO attachment_batches(session_id,title,media_group_id,created_at,updated_at,closed,summary_stopped_quiet) "
                "VALUES(?,?,?,?,?,?,0)",
                (session_id, self.session_title(session_id, title), media_group_id, current, current, int(kind in {"text", "control"})),
            )
            batch_id = int(cursor.lastrowid)
        inserted = self._db.execute(
            "INSERT INTO attachment_queue(batch_id,session_id,path,label,caption,"
            "telegram_message_id,media_group_id,created_at,file_id,update_id,inbox_only,kind,download_status,original_name,question_route,reply_to_message_id,input_in_session_topic,conversation) "
            "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (batch_id, session_id, str(path), label, caption, telegram_message_id,
             media_group_id, current, file_id, update_id, int(inbox_only), kind,
             "pending" if file_id else "ready", original_name or label,
             json.dumps(question_route, ensure_ascii=False) if question_route is not None else None, reply_to_message_id, int(input_in_session_topic),
             self.conversation_of(session_id)),
        )
        self._db.execute(
            "UPDATE attachment_queue SET queue_order=(SELECT COALESCE(MAX(queue_order),0)+1 "
            "FROM attachment_queue) WHERE id=?", (inserted.lastrowid,),
        )
        if telegram_message_id is not None or update_id is not None:
            self._db.execute(
                "INSERT OR IGNORE INTO attachment_dedupe(telegram_message_id,update_id) VALUES(?,?)",
                (telegram_message_id, update_id),
            )
        return self._attachment_rows("SELECT * FROM attachment_queue WHERE id=?", (inserted.lastrowid,))[0]

    def enqueue_attachment(
        self, session_id: str, path: str, label: str, caption: str,
        telegram_message_id: int | None = None, media_group_id: str | None = None,
        *, title: str | None = None, now: float | None = None,
    ) -> int:
        current = time.time() if now is None else now
        if telegram_message_id is not None:
            existing = self.attachment_for_message(telegram_message_id)
            if existing is not None:
                return int(existing["batch_id"])
        with self._db:
            row = self._enqueue_attachment(session_id, path, label, caption,
                telegram_message_id, media_group_id, title=title, current=current)
        return int(row["batch_id"])

    def claim_attachment(
        self, update_id: int | None, session_id: str, path: str, label: str, caption: str,
        telegram_message_id: int | None = None, media_group_id: str | None = None,
        *, file_id: str | None, inbox_only: bool = False, title: str | None = None,
        original_name: str = "", kind: str = "attachment",
        question_route: dict | None = None, reply_to_message_id: int | None = None,
        input_in_session_topic: bool = False,
        now: float | None = None,
    ) -> dict | None:
        """Persist the intent and claim in one FULL-synchronous SQLite transaction."""
        current = time.time() if now is None else now
        with self._db:
            if self._db.execute(
                "SELECT 1 FROM attachment_dedupe WHERE telegram_message_id=? OR update_id=?",
                (telegram_message_id, update_id),
            ).fetchone():
                return None
            if update_id is not None:
                claimed = self._db.execute(
                    "INSERT OR IGNORE INTO processed_updates VALUES(?,?)", (update_id, current),
                )
                if not claimed.rowcount:
                    return None
            return self._enqueue_attachment(
                session_id, path, label, caption, telegram_message_id, media_group_id,
                title=title, current=current, file_id=file_id, update_id=update_id,
                inbox_only=inbox_only, original_name=original_name, kind=kind, question_route=question_route,
                reply_to_message_id=reply_to_message_id, input_in_session_topic=input_in_session_topic,
            )

    def enqueue_attachment_text(
        self, session_id: str, text: str, *, telegram_message_id: int | None = None,
        update_id: int | None = None, now: float | None = None, title: str | None = None,
    ) -> int:
        current = time.time() if now is None else now
        with self._db:
            if telegram_message_id is not None:
                existing = self.attachment_for_message(telegram_message_id)
                if existing:
                    return int(existing["batch_id"])
            row = self._enqueue_attachment(session_id, "", tr('state_text'), text,
                telegram_message_id, None, title=title, current=current,
                update_id=update_id, kind="text")
        return int(row["batch_id"])

    def resolve_attachment_replies(self) -> set[str]:
        targets = set()
        with self._db:
            rows = self._attachment_rows(
                "SELECT id,batch_id,reply_to_message_id FROM attachment_queue "
                "WHERE session_id='' AND reply_to_message_id IS NOT NULL AND status IN ('pending','blocked') AND removed=0")
            for row in rows:
                target = self.route_for_message(row["reply_to_message_id"])
                if target is None:
                    original = self.attachment_for_message(row["reply_to_message_id"])
                    target = str(original["session_id"]) if original and original["session_id"] else None
                if target is None:
                    continue
                self._db.execute("UPDATE attachment_queue SET session_id=?,reply_to_message_id=NULL,inbox_only=0 WHERE id=?",
                                 (target, row["id"]))
                self._db.execute("UPDATE attachment_batches SET session_id=?,title=?,summary_dirty=1 WHERE id=?",
                                 (target, self.session_title(target), row["batch_id"]))
                targets.add(target)
        return targets

    def release_question_input(self, item_id: int) -> None:
        # A closed question never turns a bare answer into a new prompt. Keep
        # the original binding for inspection or an explicit /queue transfer.
        self.fail_question_input(item_id, tr('question_closed_saved'))

    def pending_question_receipts(self) -> set[str]:
        return {str(json.loads(row[0]).get("payload", {}).get("event_id") or "")
                for row in self._db.execute("SELECT question_route FROM attachment_queue "
                    "WHERE status IN ('pending','blocked') AND removed=0 AND question_route IS NOT NULL")}

    def pending_question_inputs(self, session_id: str) -> list[dict]:
        return self._attachment_rows(
            "SELECT * FROM attachment_queue WHERE session_id=? AND status IN ('pending','blocked') "
            "AND removed=0 AND question_route IS NOT NULL ORDER BY queue_order,id", (session_id,),
        )

    def fail_question_input(self, item_id: int, error: str) -> None:
        with self._db:
            self._db.execute("UPDATE attachment_queue SET status='failed',last_error=? WHERE id=? AND status IN ('pending','blocked') AND removed=0", (error, item_id))
            self._db.execute(
                "UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1,"
                "next_summary_at=0 WHERE id=(SELECT batch_id FROM attachment_queue WHERE id=?)", (item_id,))

    def defer_question_input(self, item_id: int, until: float) -> None:
        with self._db:
            self._db.execute("UPDATE attachment_queue SET next_download_at=?,attempts=attempts+1 WHERE id=?", (until, item_id))

    def finish_question_input(self, item_id: int) -> None:
        with self._db:
            self._db.execute(
                "UPDATE attachment_queue SET status='delivered',delivered_at=?,completed_at=? "
                "WHERE id=? AND status IN ('pending','blocked') AND removed=0", (time.time(), time.time(), item_id),
            )
            self._db.execute(
                "UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1 "
                "WHERE id=(SELECT batch_id FROM attachment_queue WHERE id=?)", (item_id,),
            )

    def has_pending_attachments(self, session_id: str) -> bool:
        return self._db.execute(
            "SELECT 1 FROM attachment_queue WHERE session_id=? AND status IN ('pending','blocked','inserting') "
            "AND removed=0 LIMIT 1", (session_id,),
        ).fetchone() is not None

    def attachment_delivery_pending(self, session_id: str, delivery_id: str) -> bool:
        """Revalidate ownership after I/O without hydrating attachment history."""
        return self._db.execute(
            "SELECT 1 FROM attachment_queue INDEXED BY attachment_queue_active_idx "
            "WHERE session_id=? AND delivery_id=? AND status IN ('pending','blocked','inserting') AND removed=0 LIMIT 1",
            (session_id, delivery_id),
        ).fetchone() is not None

    def queued_attachment_sessions(self, *, startup: bool = False) -> list[str]:
        """Scan every interrupted send once, then only those still awaiting evidence."""
        return [row[0] for row in self._db.execute(
            "SELECT DISTINCT q.session_id FROM attachment_queue q JOIN attachment_deliveries d "
            "ON d.id=q.delivery_id WHERE q.status='uncertain' AND q.removed=0 AND d.status='uncertain' "
            "AND (? OR d.sent_at>=? OR substr(COALESCE(d.last_error,''),1,?)=?)",
            (startup, time.time() - LATE_ACK_SECONDS, len(QUEUED_REASON), QUEUED_REASON))]

    def pending_attachment_sessions(self) -> list[str]:
        return [row[0] for row in self._db.execute(
            "SELECT DISTINCT session_id FROM attachment_queue INDEXED BY attachment_queue_active_idx "
            "WHERE status IN ('pending','blocked','inserting') AND removed=0")]

    def attachment_queue_head(self, session_id: str) -> dict | None:
        rows = self._attachment_rows(
            "SELECT * FROM attachment_queue WHERE session_id=? AND status IN ('pending','blocked','inserting','uncertain') "
            "AND removed=0 ORDER BY queue_order,id LIMIT 1", (session_id,))
        return rows[0] if rows else None

    def conversation_items(self, session_id: str, conversation: str) -> list[dict]:
        return self._attachment_rows(
            "SELECT id,kind,label,caption FROM attachment_queue WHERE session_id=? AND conversation=? "
            "AND status IN ('pending','blocked') AND removed=0 ORDER BY queue_order,id", (session_id, conversation))

    def redirect_conversation(self, session_id: str, item_ids: list[int], conversation: str) -> None:
        """The owner sends exactly these to exactly this conversation."""
        with self._db:
            self._db.executemany(
                "UPDATE attachment_queue SET conversation=? WHERE session_id=? AND id=? "
                "AND status IN ('pending','blocked') AND removed=0",
                [(conversation, session_id, item_id) for item_id in item_ids])

    def attachment_queue_blocker(self, session_id: str) -> dict | None:
        head = self.attachment_queue_head(session_id)
        return head if head and head["status"] == "uncertain" else None

    def release_attachment_retry(self, session_id: str, item_id: int) -> bool:
        """Advance only the proven retry of the same FIFO head."""
        head = self.attachment_queue_head(session_id)
        if (not head or head["id"] != item_id or head["status"] not in {"pending", "blocked"}
                or not head["last_error"] or head["download_status"] != "ready"
                or head["inbox_only"] or head["question_route"] is not None):
            return False
        if not head["delivery_id"]:
            return True
        with self._db:
            return bool(self._db.execute(
                "UPDATE attachment_deliveries SET next_attempt_at=0 "
                "WHERE id=? AND session_id=? AND status='pending'",
                (head["delivery_id"], session_id),
            ).rowcount)

    def mark_attachment_session_unavailable(self, session_id: str, error: str | None = None) -> None:
        error = error or tr('session_unavailable_saved')
        with self._db:
            # The generic queue trigger wakes legacy summaries on real
            # changes. A periodic liveness check must preserve their silence.
            quiet = self._db.execute(
                "SELECT id,summary_dirty,summary_revision,next_summary_at FROM attachment_batches "
                "WHERE summary_legacy_quiet=1 AND id IN "
                "(SELECT batch_id FROM attachment_queue WHERE session_id=? AND removed=0 "
                "AND status IN ('pending','blocked') AND COALESCE(last_error,'')!=?)",
                (session_id, error),
            ).fetchall()
            self._db.execute("UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1 "
                "WHERE summary_legacy_quiet=0 AND id IN (SELECT batch_id FROM attachment_queue WHERE session_id=? AND status IN ('pending','blocked','inserting') "
                "AND removed=0 AND COALESCE(last_error,'')!=?)", (session_id, error))
            head = self.attachment_queue_head(session_id)
            self._db.execute("UPDATE attachment_queue SET status='blocked',last_error=?,same_error_attempts=0 WHERE session_id=? "
                "AND status IN ('pending','blocked') AND removed=0 AND COALESCE(last_error,'')!=?", (error, session_id, error))
            if (head and head["status"] in {"pending", "blocked"}
                    and (head["last_error"] != error or head["same_error_attempts"] < BLOCKED_CARD_ATTEMPTS)):
                self._db.execute("UPDATE attachment_queue SET same_error_attempts=same_error_attempts+1 WHERE id=?", (head["id"],))
                if head["last_error"] == error and head["same_error_attempts"] == BLOCKED_CARD_ATTEMPTS - 1:
                    self._db.execute("UPDATE attachment_batches SET summary_dirty=1,"
                                     "summary_revision=summary_revision+1,next_summary_at=0 "
                                     "WHERE id=? AND summary_legacy_quiet=0 "
                                     "AND (summary_stopped_quiet=0 OR summary_message_id IS NOT NULL)",
                                     (head["batch_id"],))
            self._db.executemany(
                "UPDATE attachment_batches SET summary_legacy_quiet=1,summary_dirty=?,"
                "summary_revision=?,next_summary_at=? WHERE id=? AND summary_legacy_quiet=0",
                [(dirty, revision, deadline, batch_id) for batch_id, dirty, revision, deadline in quiet],
            )

    def attachment_next_wake(self, session_id: str, now: float | None = None) -> float | None:
        """Earliest download or FIFO delivery deadline, using pending-only indexes."""
        current = time.time() if now is None else now
        deadlines = []
        answer = self._db.execute(
            "SELECT next_download_at FROM attachment_queue WHERE session_id=? "
            "AND status IN ('pending','blocked','inserting') AND removed=0 AND question_route IS NOT NULL "
            "AND download_status='ready' ORDER BY queue_order,id LIMIT 1", (session_id,),
        ).fetchone()
        if answer is not None:
            deadlines.append(max(current, float(answer[0])))
        download = self._db.execute(
            "SELECT MIN(next_download_at) FROM attachment_queue WHERE session_id=? "
            "AND status IN ('pending','blocked','inserting') AND removed=0 AND download_status='pending'", (session_id,),
        ).fetchone()[0]
        if download is not None:
            deadlines.append(max(current, float(download)))
        item = self.attachment_queue_head(session_id)
        if item and item["status"] in {"pending", "blocked"} and item["download_status"] == "ready" and not item["inbox_only"] and item["question_route"] is None:
            if item["delivery_id"]:
                row = self._db.execute("SELECT next_attempt_at,status FROM attachment_deliveries WHERE id=?",
                                       (item["delivery_id"],)).fetchone()
                # Only a delivery prepare_attachment_delivery would return has a deadline.
                if row and row[1] == "pending":
                    deadlines.append(max(current, float(row[0])))
            else:
                row = self._db.execute("SELECT media_group_id,updated_at,created_at FROM attachment_batches WHERE id=?",
                                       (item["batch_id"],)).fetchone()
                due = min(row[1] + 0.3, row[2] + 1.0) if row[0] and item["kind"] != "text" else current
                if row[0] and current < row[2] + ALBUM_WAIT_SECONDS and self._db.execute(
                        "SELECT 1 FROM attachment_queue WHERE batch_id=? AND media_group_id=? AND removed=0 "
                        "AND download_status='pending' AND status IN ('pending','blocked') LIMIT 1",
                        (item["batch_id"], item["media_group_id"])).fetchone():
                    due = max(due, current + 0.3)
                deadlines.append(max(current, due))
        elif item and item["status"] == "uncertain" and item["delivery_id"]:
            # A late hook can resolve even a lone interrupted insertion.
            sent = self._db.execute(
                "SELECT COALESCE(sent_at,created_at),last_error FROM attachment_deliveries "
                "WHERE id=? AND status='uncertain'", (item["delivery_id"],)).fetchone()
            # The pass that sees the window over turns it into a card itself.
            if sent and (str(sent[1] or "").startswith(QUEUED_REASON) or sent[0] + LATE_ACK_SECONDS >= current):
                deadlines.append(current + 5.0)
        return min(deadlines) if deadlines else None

    def set_uncertain_reason(self, delivery_id: str, reason: str) -> None:
        """Restore a durable queue hint or expire it into an owner decision."""
        with self._db:
            self._db.execute("UPDATE attachment_deliveries SET last_error=? WHERE id=? AND status='uncertain'",
                             (reason, delivery_id))
            self._db.execute("UPDATE attachment_queue SET last_error=?,signal_dirty=1,signal_next_at=0,"
                             "signal_attempts=0,signal_revision=signal_revision+1 "
                             "WHERE delivery_id=? AND status='uncertain'", (reason, delivery_id))
            self._db.execute("UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1,"
                             "next_summary_at=0 WHERE id IN (SELECT batch_id FROM attachment_queue WHERE delivery_id=?)",
                             (delivery_id,))

    def pending_attachment_downloads(
        self, session_id: str | None = None, *, now: float | None = None, force: bool = False,
    ) -> list[dict]:
        current = time.time() if now is None else now
        return self._attachment_rows(
            "SELECT * FROM attachment_queue WHERE status IN ('pending','blocked') AND removed=0 "
            "AND download_status='pending' AND (? IS NULL OR session_id=?) "
            "AND (? OR next_download_at<=?) ORDER BY queue_order,id",
            (session_id, session_id, force, current),
        )

    def start_attachment_download(self, item_id: int, *, now: float | None = None) -> None:
        current = time.time() if now is None else now
        with self._db:
            self._db.execute(
                "UPDATE attachment_queue SET download_attempts=download_attempts+1,next_download_at=?,"
                "voice_retry_started=CASE WHEN kind='text' AND file_id IS NOT NULL "
                "THEN COALESCE(voice_retry_started,?) END WHERE id=?",
                (current + 0.5, current, item_id),
            )

    def finish_attachment_download(
        self, item_id: int, error: str | None = None, *, now: float | None = None,
        retry_after: float = 0, permanent: bool = False, caption: str | None = None,
        transcript_path: str | None = None,
    ) -> None:
        current = time.time() if now is None else now
        with self._db:
            row = self._attachment_rows("SELECT * FROM attachment_queue WHERE id=?", (item_id,))[0]
            if row["removed"] or row["status"] not in {"pending", "blocked"}:
                return
            if error is None:
                self._db.execute(
                    "UPDATE attachment_queue SET caption=COALESCE(?,caption),path=COALESCE(?,path),voice_retry_started=NULL,"
                    "download_status='ready',last_error=NULL,same_error_attempts=0,"
                    "status=CASE WHEN inbox_only=1 AND question_route IS NULL THEN 'stored' ELSE 'pending' END,"
                    "completed_at=CASE WHEN inbox_only=1 AND question_route IS NULL THEN ? ELSE completed_at END WHERE id=?",
                    (caption, transcript_path, current, item_id),
                )
            elif permanent:
                self._db.execute(
                    "UPDATE attachment_queue SET status='failed',voice_retry_started=NULL,last_error=? WHERE id=? AND status IN ('pending','blocked') AND removed=0",
                    (error, item_id),
                )
            else:
                delay = min(60.0, 0.5 * 2 ** min(max(row["download_attempts"] - 1, 0), 7))
                self._db.execute(
                    "UPDATE attachment_queue SET status=?,last_error=?,next_download_at=?,"
                    "same_error_attempts=CASE WHEN last_error=? THEN same_error_attempts+1 ELSE 1 END "
                    "WHERE id=? AND status IN ('pending','blocked') AND removed=0",
                    ("blocked" if row["download_attempts"] >= 8 else "pending", error, current + max(delay, retry_after), error, item_id),
                )
            self._db.execute("UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1 WHERE id=?", (row["batch_id"],))

    def repair_attachment_path(self, item_id: int, path: str) -> None:
        with self._db:
            self._db.execute("UPDATE attachment_queue SET path=? WHERE id=? AND download_status='pending'",
                             (path, item_id))

    def attachment_for_message(self, message_id: int) -> dict | None:
        rows = self._attachment_rows("SELECT * FROM attachment_queue WHERE telegram_message_id=?", (message_id,))
        return rows[0] if rows else None

    def attachment_items(
        self, batch_id: int | None = None, session_id: str | None = None,
    ) -> list[dict]:
        clauses, args = [], []
        if batch_id is not None:
            clauses.append("batch_id=?")
            args.append(batch_id)
        if session_id is not None:
            clauses.append("session_id=?")
            args.append(session_id)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        return self._attachment_rows("SELECT * FROM attachment_queue" + where + " ORDER BY queue_order,id", tuple(args))

    def attachment_summary_items(self) -> list[dict]:
        """Only live FIFO heads and problems can affect a summary."""
        return self._attachment_rows(
            "SELECT * FROM attachment_queue INDEXED BY attachment_queue_waiting_idx "
            "WHERE status IN ('pending','blocked','inserting','uncertain') AND removed=0 "
            "UNION ALL SELECT * FROM attachment_queue INDEXED BY attachment_queue_failed_idx "
            "WHERE status='failed' AND removed=0 AND delivery_id IS NOT NULL "
            "ORDER BY queue_order,id",
        )

    def attachment_batches(self, pending_only: bool = False, *, dirty_only: bool = False) -> list[dict]:
        clauses = []
        if pending_only:
            clauses.append("b.id IN (SELECT batch_id FROM attachment_queue WHERE status IN ('pending','blocked','inserting') AND removed=0 "
                           "UNION SELECT batch_id FROM attachment_queue WHERE status IN ('failed','uncertain') AND removed=0)")
        if dirty_only:
            clauses.append("b.summary_dirty=1")
        where = "WHERE " + " AND ".join(clauses) if clauses else ""
        return self._attachment_rows(
            "SELECT b.*,COUNT(q.id)+b.pruned_received AS received,"
            "SUM(CASE WHEN q.status='delivered' THEN 1 ELSE 0 END)+b.pruned_delivered AS delivered,"
            "SUM(CASE WHEN q.status='stored' THEN 1 ELSE 0 END)+b.pruned_stored AS stored,"
            "SUM(CASE WHEN q.status IN ('pending','blocked','inserting') AND q.removed=0 THEN 1 ELSE 0 END) AS pending,"
            "SUM(CASE WHEN q.status IN ('pending','blocked','inserting') AND q.download_status='pending' AND q.removed=0 THEN 1 ELSE 0 END) AS downloading,"
            "SUM(CASE WHEN q.status='failed' AND q.removed=0 THEN 1 ELSE 0 END) AS failed,"
            "SUM(CASE WHEN q.status='uncertain' AND q.removed=0 THEN 1 ELSE 0 END) AS uncertain,"
            "MIN(q.kind) AS kind,"
            "SUM(q.removed)+b.pruned_removed AS removed "
            "FROM attachment_batches b JOIN attachment_queue q ON q.batch_id=b.id "
            + where + " GROUP BY b.id ORDER BY b.id"
        )

    def save_attachment_summary(
        self, batch_id: int, message_id: int | None, text: str | None, *, now: float | None = None,
        revision: int | None = None, uncertain_ids: str = "",
    ) -> None:
        current = time.time() if now is None else now
        with self._db:
            self._db.execute(
                "UPDATE attachment_batches SET summary_message_id=?,summary_text=?,summary_uncertain_ids=?,"
                "summary_dirty=CASE WHEN ? IS NULL OR summary_revision=? THEN 0 ELSE 1 END,"
                "next_summary_at=? WHERE id=?",
                (message_id, text, uncertain_ids, revision, revision, current + 2, batch_id),
            )

    def defer_attachment_summary(self, batch_id: int, until: float) -> None:
        with self._db:
            self._db.execute(
                "UPDATE attachment_batches SET summary_dirty=1,next_summary_at=MAX(next_summary_at,?) WHERE id=?",
                (until, batch_id),
            )

    def claim_attachment_blocked_notice(self, batch_id: int, item_id: int | None) -> bool:
        """Reserve a new retry card before an HTTP response can be lost."""
        with self._db:
            return bool(self._db.execute(
                "UPDATE attachment_batches SET summary_blocked_head=? WHERE id=? AND summary_blocked_head IS NOT ?",
                (item_id, batch_id, item_id),
            ).rowcount)

    def prune_attachment_history(self, *, now: float | None = None, retention_days: int = 7) -> None:
        current = time.time() if now is None else now
        with self._db:
            self._db.execute("DELETE FROM topic_attempts WHERE started<?", (current - 7 * 86400,))
            # Fold old payload rows into small counters, even if one file in
            # their batch is still waiting. Keep immutable delivery prompts while
            # any surviving queue row references their id.
            cutoff = current - retention_days * 86400
            expired = self._attachment_rows(
                "SELECT batch_id,COUNT(*) AS received,"
                "SUM(CASE WHEN status='delivered' THEN 1 ELSE 0 END) AS delivered,"
                "SUM(CASE WHEN status='stored' THEN 1 ELSE 0 END) AS stored,SUM(removed) AS removed "
                "FROM attachment_queue WHERE (status NOT IN ('pending','blocked','inserting','failed','uncertain') OR removed=1) "
                "AND COALESCE(completed_at,delivered_at,created_at)<? GROUP BY batch_id", (cutoff,),
            )
            self._db.executemany(
                "UPDATE attachment_batches SET pruned_received=pruned_received+?,"
                "pruned_delivered=pruned_delivered+?,pruned_stored=pruned_stored+?,"
                "pruned_removed=pruned_removed+? WHERE id=?",
                [(row["received"], row["delivered"], row["stored"], row["removed"], row["batch_id"])
                 for row in expired],
            )
            self._db.execute(
                "DELETE FROM attachment_queue WHERE (status NOT IN ('pending','blocked','inserting','failed','uncertain') OR removed=1) "
                "AND COALESCE(completed_at,delivered_at,created_at)<?", (cutoff,),
            )
            self._db.execute("DELETE FROM attachment_deliveries WHERE id NOT IN "
                             "(SELECT delivery_id FROM attachment_queue WHERE delivery_id IS NOT NULL)")
            self._db.execute("DELETE FROM attachment_batches WHERE id NOT IN (SELECT batch_id FROM attachment_queue)")

    def migrate_pending_attachment_prompts(self, state_root: Path, *, delivery_id: str | None = None) -> int:
        """Replace never-started legacy file chunks once, preserving old receipts.

        Run at startup and recheck a chunk before dispatch. A new id is
        necessary because the old id permanently identifies its original bytes.
        Unknown receipts and every started/terminal queue row remain untouched.
        """
        migrated = 0
        deliveries = self._attachment_rows(
            "SELECT d.* FROM attachment_deliveries d WHERE d.status='pending' "
            "AND EXISTS (SELECT 1 FROM attachment_queue q WHERE q.delivery_id=d.id "
            "AND q.kind NOT IN ('text','control') AND q.removed=0)" +
            (" AND d.id=?" if delivery_id is not None else ""),
            (delivery_id,) if delivery_id is not None else ())
        for candidate in deliveries:
            with _unstarted_attachment_receipt(state_root, candidate["session_id"], candidate["id"]) as safe:
                if not safe:
                    continue
                # Keep the send lock until SQLite commits. Another bridge can
                # claim only before this transaction (then we skip inserting)
                # or after it (then the superseded old id cannot be claimed).
                with self._db:
                    self._db.execute("BEGIN IMMEDIATE")
                    current = self._attachment_rows(
                        "SELECT * FROM attachment_deliveries WHERE id=? AND status='pending'",
                        (candidate["id"],))
                    if not current:
                        continue
                    delivery = current[0]
                    rows = self._attachment_rows(
                        "SELECT * FROM attachment_queue WHERE delivery_id=? ORDER BY queue_order,id",
                        (delivery["id"],))
                    if not rows or any(row["status"] not in {"pending", "blocked"} or row["removed"] for row in rows):
                        continue
                    prompt = "\n\n".join(_attachment_prompt(row) for row in rows)
                    legacy = "\n\n".join(row["caption"] if row["kind"] in {"text", "control"} else (
                        f"{row['caption']}\n{row['path']}" if row["caption"] else row["path"]) for row in rows)
                    # Unknown bytes may belong to a partial historical attempt.
                    if prompt == delivery["prompt"] or legacy != delivery["prompt"]:
                        continue
                    new_id = secrets.token_hex(32)
                    self._db.execute(
                        "INSERT INTO attachment_deliveries(id,batch_id,session_id,prompt,created_at,uncertain_title) "
                        "VALUES(?,?,?,?,?,?)", (new_id, delivery["batch_id"], delivery["session_id"],
                                               prompt, time.time(), delivery["uncertain_title"]))
                    self._db.execute("UPDATE attachment_deliveries SET status='superseded' WHERE id=?",
                                     (delivery["id"],))
                    self._db.execute(
                        "UPDATE attachment_queue SET delivery_id=?,status='pending',attempts=0,last_error=NULL "
                        "WHERE delivery_id=?", (new_id, delivery["id"]))
                    migrated += 1
        return migrated

    def prepare_attachment_delivery(
        self, session_id: str, *, now: float | None = None, force: bool = False,
    ) -> dict | None:
        """Freeze the oldest chunk before I/O. A retry always uses its exact bytes/id.

        One paste carries everything ready, across batches: the time to clear a
        queue must not grow with the number of messages in it.
        """
        current = time.time() if now is None else now
        items = self._attachment_rows(
            "SELECT q.*,CASE WHEN q.kind!='text' AND b.media_group_id IS NOT NULL "
            "THEN MIN(b.updated_at+0.3,b.created_at+1.0) ELSE 0 END AS ready_at "
            "FROM attachment_queue q JOIN attachment_batches b ON b.id=q.batch_id WHERE q.session_id=? "
            "AND q.status IN ('pending','blocked','inserting','uncertain') AND q.removed=0 "
            "ORDER BY q.queue_order,q.id LIMIT 50", (session_id,),
        )
        if not items:
            return None
        first = items[0]
        if first["status"] not in {"pending", "blocked"} or first["download_status"] != "ready" or first["inbox_only"] or first["question_route"] is not None:
            return None
        if first["delivery_id"]:
            delivery = self._attachment_rows(
                "SELECT * FROM attachment_deliveries WHERE id=?", (first["delivery_id"],),
            )[0]
            delivery["kind"], delivery["conversation"] = first["kind"], first["conversation"]
            return delivery if delivery["status"] == "pending" and (force or delivery["next_attempt_at"] <= current) else None
        batch = self._attachment_rows(
            "SELECT * FROM attachment_batches WHERE id=?", (first["batch_id"],),
        )[0]
        if not force and current < first["ready_at"]:
            return None
        # An album is one message: a part still being downloaded holds the rest.
        waiting_albums = set() if force else {
            item["media_group_id"] for item in items
            if item["media_group_id"] and item["download_status"] == "pending"
            and current < item["created_at"] + ALBUM_WAIT_SECONDS}
        if first["media_group_id"] in waiting_albums:
            return None
        chosen, parts, size = [], [], 0
        for item in items:
            if chosen and (first["kind"] == "control" or item["kind"] == "control"
                           or item["media_group_id"] in waiting_albums):
                break
            if (item["status"] not in {"pending", "blocked"} or item["delivery_id"] or item["download_status"] != "ready" or item["inbox_only"] or item["question_route"] is not None
                    or (not force and current < item["ready_at"])
                    or item["conversation"] != first["conversation"]):
                break
            part = _attachment_prompt(item)
            addition = len(part.encode("utf-8")) + (2 if parts else 0)
            if not parts and addition > ATTACHMENT_PROMPT_BYTES:
                with self._db:
                    self._db.execute(
                        "UPDATE attachment_queue SET status='failed',last_error=? WHERE id=? AND status IN ('pending','blocked') AND removed=0",
                        (tr('file_prompt_limit'), item["id"]),
                    )
                    self._db.execute(
                        "UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1 WHERE id=?",
                        (item["batch_id"],),
                    )
                return self.prepare_attachment_delivery(session_id, now=current, force=force)
            if parts and size + addition > ATTACHMENT_PROMPT_BYTES:
                break
            chosen.append(item["id"])
            parts.append(part)
            size += addition
        delivery_id = secrets.token_hex(32)
        with self._db:
            self._db.execute(
                "INSERT INTO attachment_deliveries(id,batch_id,session_id,prompt,created_at,uncertain_title) VALUES(?,?,?,?,?,?)",
                (delivery_id, first["batch_id"], session_id, "\n\n".join(parts), current, batch["title"]),
            )
            self._db.executemany(
                "UPDATE attachment_queue SET delivery_id=?,"
                "signal_next_at=CASE WHEN signal_dirty=1 THEN signal_next_at ELSE 0 END,signal_dirty=1 "
                "WHERE id=? AND delivery_id IS NULL "
                "AND status IN ('pending','blocked') AND removed=0",
                [(delivery_id, item_id) for item_id in chosen],
            )
        delivery = self._attachment_rows("SELECT * FROM attachment_deliveries WHERE id=?", (delivery_id,))[0]
        delivery["kind"], delivery["conversation"] = first["kind"], first["conversation"]
        return delivery

    def defer_control_delivery(self, delivery_id: str, error: str, delay: float = 2, *, blocked: bool = False) -> None:
        """A proven pre-send refusal shares the safe delivery retry policy."""
        self.finish_attachment_delivery(delivery_id, error, blocked=blocked, retry_delay=delay)

    def start_attachment_delivery(self, delivery_id: str, *, now: float | None = None) -> bool:
        current = time.time() if now is None else now
        with self._db:
            claimed = self._db.execute(
                "UPDATE attachment_queue SET status='inserting',attempts=attempts+1 "
                "WHERE delivery_id=? AND status IN ('pending','blocked') AND removed=0 "
                "AND EXISTS (SELECT 1 FROM attachment_deliveries WHERE id=? AND status='pending') "
                "AND NOT EXISTS (SELECT 1 FROM attachment_queue WHERE delivery_id=? AND status='inserting')",
                (delivery_id, delivery_id, delivery_id),
            )
            if not claimed.rowcount:
                return False
            self._db.execute(
                "UPDATE attachment_deliveries SET attempts=attempts+1,next_attempt_at=?,last_error=NULL,"
                "uncertain_title=(SELECT title FROM attachment_batches WHERE id=batch_id),"
                "sent_session_id=session_id,sent_at=? "
                "WHERE id=? AND status='pending'", (current + 0.5, current, delivery_id),
            )
            return True

    def finish_attachment_delivery(
        self, delivery_id: str, error: str | None = None, *, now: float | None = None,
        session_id: str | None = None, uncertain: bool = False, permanent: bool = False,
        blocked: bool = False, retry_delay: float = 0.5,
    ) -> None:
        current = time.time() if now is None else now
        with self._db:
            delivery = self._db.execute(
                "SELECT status,attempts,created_at FROM attachment_deliveries WHERE id=?", (delivery_id,),
            ).fetchone()
            if delivery is None or delivery[0] != "pending":
                return
            # The old transport's explicit refusal is safe to retry with the
            # same immutable delivery id. Unknown insertion never is.
            inserting = self._db.execute("SELECT 1 FROM attachment_queue WHERE delivery_id=? AND status='inserting' LIMIT 1", (delivery_id,)).fetchone()
            attempts = int(delivery[1]) + int(bool(error) and not inserting)
            # Capture the actual wait reason before infrastructure failures are
            # escalated to a visible blocked card after repeated attempts.
            owner_wait = blocked or any(marker in (error or "").casefold() for marker in (
                "восстановление ввода сессии ещё не завершено",
                tr("session_input_recovering").casefold(),
                "session changed during",
                "сессия изменилась во время проверки",
            ))
            # Claude working is the normal wait for a queued command, not a
            # failure: it is retried soon after the turn ends, without a card.
            # A wait longer than CLAUDE_WORKING_QUIET_SECONDS gets the card with
            # its reason (retries go on): a stuck "busy" must not hide forever.
            turn_wait = not owner_wait and any(
                CATALOGS[language][key].casefold() in (error or "").casefold()
                for language in CATALOGS for key in CLAUDE_WORKING_REFUSALS
            )
            quiet_turn_wait = turn_wait and current - float(delivery[2] or current) < CLAUDE_WORKING_QUIET_SECONDS
            blocked = blocked or (bool(error) and attempts >= 8 and not quiet_turn_wait)
            outcome = ("uncertain" if uncertain else "failed" if permanent else
                       "delivered" if error is None else "blocked" if blocked else "pending")
            card_changed = self._db.execute("SELECT 1 FROM attachment_queue WHERE delivery_id=? "
                "AND (status NOT IN ('inserting',?) OR COALESCE(last_error,'')!=COALESCE(?,'')) LIMIT 1",
                (delivery_id, outcome, error)).fetchone() is not None
            owner = " AND session_id=?" if session_id is not None and outcome == "delivered" else ""
            expected = "status='inserting'" if outcome == "delivered" else "status IN ('pending','blocked','inserting')"
            changed = self._db.execute(
                "UPDATE attachment_queue SET status=?,last_error=?,attempts=MAX(attempts,?),"
                "same_error_attempts=CASE WHEN ? IS NULL THEN 0 WHEN last_error=? THEN same_error_attempts+1 ELSE 1 END,"
                "delivered_at=CASE WHEN ?='delivered' THEN ? ELSE delivered_at END,"
                "completed_at=CASE WHEN ? IN ('delivered','failed') THEN ? ELSE completed_at END "
                "WHERE delivery_id=? AND " + expected + " AND removed=0" + owner,
                (outcome, error, attempts, error, error, outcome, current, outcome, current, delivery_id) +
                ((session_id,) if owner else ()),
            )
            if not changed.rowcount:
                return
            terminal = outcome in {"uncertain", "failed", "delivered"}
            link_wait = any(CATALOGS[language]["bridge.control.waits_for_idle"] == error for language in CATALOGS)
            delay = min(LINK_WAIT_SECONDS if link_wait else 3.0 if owner_wait else 10.0 if turn_wait else 60.0, retry_delay * 2 ** min(max(attempts - 1, 0), 7))
            self._db.execute(
                "UPDATE attachment_deliveries SET status=?,last_error=?,next_attempt_at=?,attempts=? "
                "WHERE id=? AND status='pending'",
                (outcome if terminal else "pending", error, current + delay, attempts, delivery_id),
            )
            if card_changed or outcome != "pending":
                self._db.execute(
                    "UPDATE attachment_batches SET summary_dirty=1,summary_revision=summary_revision+1,next_summary_at=0 "
                    "WHERE id IN (SELECT batch_id FROM attachment_queue WHERE delivery_id=?)", (delivery_id,),
                )

    def attachment_delivery_position(self, delivery_id: str) -> tuple[int, str]:
        """Queue position and first file label of a delivery, for its buttons."""
        row = self._db.execute(
            "SELECT MIN(queue_order), MIN(label) FROM attachment_queue "
            "WHERE delivery_id=? AND removed=0", (delivery_id,)).fetchone()
        return (int(row[0]) if row and row[0] is not None else 0), str((row and row[1]) or "")

    def uncertain_attachment_deliveries(self, batch_id: int) -> list[dict]:
        return self._attachment_rows(
            "SELECT d.* FROM attachment_deliveries d WHERE d.status='uncertain' "
            "AND d.id IN (SELECT delivery_id FROM attachment_queue WHERE batch_id=? "
            "AND status='uncertain' AND removed=0) "
            # A send Claude Code queued is not a decision: "resend" would duplicate it.
            "AND substr(COALESCE(d.last_error,''),1,?)<>? ORDER BY d.created_at,d.id",
            (batch_id, len(QUEUED_REASON), QUEUED_REASON),
        )

    def attachment_recipient(self, delivery_id: str) -> str:
        row = self._db.execute("SELECT session_id FROM attachment_deliveries WHERE id=?",
                               (delivery_id,)).fetchone()
        return row[0] if row else ""

    def uncertain_session_deliveries(self, session_id: str) -> list[dict]:
        return self._attachment_rows(
            "SELECT d.* FROM attachment_deliveries d WHERE d.session_id=? AND d.status='uncertain' "
            "AND EXISTS (SELECT 1 FROM attachment_queue q WHERE q.delivery_id=d.id "
            "AND q.status='uncertain' AND q.removed=0) ORDER BY d.created_at,d.id", (session_id,),
        )

    def is_control_delivery(self, delivery_id: str) -> bool:
        """The queue row says what a delivery is; its text may look like anything."""
        return self._db.execute(
            "SELECT 1 FROM attachment_queue WHERE delivery_id=? AND kind='control' LIMIT 1", (delivery_id,),
        ).fetchone() is not None

    def let_messages_pass(self, delivery_id: str) -> None:
        """A command that waits for the end of a turn goes behind the messages after it."""
        with self._db:
            self._db.execute(
                "UPDATE attachment_queue SET queue_order=(SELECT MAX(o.queue_order)+1 FROM attachment_queue o) "
                "WHERE delivery_id=? AND kind='control' AND status IN ('pending','blocked') AND removed=0 "
                "AND EXISTS (SELECT 1 FROM attachment_queue later WHERE later.session_id=attachment_queue.session_id "
                "AND later.kind!='control' AND later.status IN ('pending','blocked') AND later.removed=0 "
                "AND (later.queue_order,later.id)>(attachment_queue.queue_order,attachment_queue.id))",
                (delivery_id,),
            )

    def resolve_uncertain_attachment(self, delivery_id: str, choice: str, *, proven: bool = False) -> str | None:
        """Resolve one frozen receipt atomically; every stale card is a no-op.

        A queued text is never sent again on a button press, only on proof that
        it did not enter.
        """
        if choice not in {"resend", "delivered", "remove"}:
            return None
        with self._db:
            if choice == "resend" and not proven and self._db.execute(
                "SELECT 1 FROM attachment_deliveries WHERE id=? AND substr(last_error,1,?)=?",
                (delivery_id, len(QUEUED_REASON), QUEUED_REASON),
            ).fetchone():
                return None
            claimed = self._db.execute(
                "UPDATE attachment_deliveries SET status=? WHERE id=? AND status='uncertain' "
                "AND EXISTS (SELECT 1 FROM attachment_queue WHERE delivery_id=? "
                "AND status='uncertain' AND removed=0)",
                ({"resend": "superseded", "delivered": "delivered", "remove": "removed"}[choice],
                 delivery_id, delivery_id),
            )
            if not claimed.rowcount:
                return None
            delivery = self._attachment_rows(
                "SELECT * FROM attachment_deliveries WHERE id=?", (delivery_id,),
            )[0]
            current = time.time()
            if choice == "resend":
                new_id = secrets.token_hex(32)
                prompt = "\n\n".join(_attachment_prompt(row) for row in self._attachment_rows(
                        "SELECT * FROM attachment_queue WHERE delivery_id=? AND status='uncertain' "
                        "AND removed=0 ORDER BY queue_order,id", (delivery_id,)))
                self._db.execute(
                    "INSERT INTO attachment_deliveries(id,batch_id,session_id,prompt,created_at,uncertain_title) "
                    "SELECT ?,b.id,d.session_id,?,?,b.title FROM attachment_deliveries d "
                    "JOIN attachment_batches b ON b.id=(SELECT batch_id FROM attachment_queue WHERE delivery_id=d.id "
                    "AND removed=0 ORDER BY queue_order,id LIMIT 1) WHERE d.id=?",
                    (new_id, prompt, current, delivery_id),
                )
                self._db.execute(
                    "UPDATE attachment_queue SET delivery_id=?,status='pending',attempts=0,last_error=NULL "
                    "WHERE delivery_id=? AND status='uncertain' AND removed=0", (new_id, delivery_id),
                )
            elif choice == "delivered":
                self._db.execute(
                    "UPDATE attachment_queue SET status='delivered',delivered_at=?,completed_at=?,last_error=NULL "
                    "WHERE delivery_id=? AND status='uncertain' AND removed=0", (current, current, delivery_id),
                )
            else:
                self._db.execute(
                    "UPDATE attachment_queue SET removed=1,completed_at=? "
                    "WHERE delivery_id=? AND status='uncertain' AND removed=0", (current, delivery_id),
                )
            # A delivery may span batches; every one of them shows the outcome.
            affected = new_id if choice == "resend" else delivery_id
            self._db.execute(
                "UPDATE attachment_batches SET summary_legacy_quiet=0,summary_dirty=1,summary_revision=summary_revision+1,"
                "next_summary_at=0 WHERE id=? OR id IN "
                "(SELECT batch_id FROM attachment_queue WHERE delivery_id=?)",
                (delivery["batch_id"], affected),
            )
            return str(delivery["session_id"])

    def retry_attachments(self, session_id: str, *, failed_ids: tuple[int, ...] | None = ()) -> None:
        """None denotes a legacy session-wide button. An empty snapshot revives nothing."""
        with self._db:
            if failed_ids is None:
                failed_ids = tuple(row[0] for row in self._db.execute(
                    "SELECT id FROM attachment_queue WHERE session_id=? AND status='failed' AND removed=0",
                    (session_id,)))
            self._db.executemany(
                "UPDATE attachment_queue SET status='pending',delivery_id=NULL,last_error=NULL,"
                "same_error_attempts=0,download_attempts=0,voice_retry_started=NULL,completed_at=NULL "
                "WHERE session_id=? AND id=? AND status='failed' AND removed=0 "
                "AND (delivery_id IS NULL OR delivery_id IN (SELECT id FROM attachment_deliveries WHERE status='failed'))",
                [(session_id, item_id) for item_id in failed_ids],
            )
            self._db.execute("UPDATE attachment_deliveries SET next_attempt_at=0 WHERE session_id=? AND status='pending'", (session_id,))
            self._db.execute("UPDATE attachment_queue SET next_download_at=0,status='pending' "
                             "WHERE session_id=? AND status IN ('pending','blocked') AND removed=0", (session_id,))
            self._db.execute("UPDATE attachment_batches SET summary_legacy_quiet=0,summary_dirty=1,summary_revision=summary_revision+1 "
                             "WHERE session_id=?", (session_id,))

    def close_attachment_batches(self, session_id: str) -> None:
        with self._db:
            self._db.execute("UPDATE attachment_batches SET closed=1 WHERE session_id=?", (session_id,))

    def clear_attachments(self, session_id: str, *, item_ids: list[int]) -> None:
        """Dequeue displayed IDs; never resend removed text in an old chunk."""
        with self._db:
            self._db.executemany(
                "UPDATE attachment_queue SET removed=1,completed_at=? WHERE session_id=? "
                "AND status IN ('pending','blocked','inserting','failed','uncertain') AND id=?",
                [(time.time(), session_id, item_id) for item_id in item_ids],
            )
            affected = self._attachment_rows(
                "SELECT d.* FROM attachment_deliveries d WHERE d.session_id=? "
                "AND d.status='pending' AND EXISTS "
                "(SELECT 1 FROM attachment_queue WHERE delivery_id=d.id AND removed=1)", (session_id,))
            for delivery in affected:
                rows = self._attachment_rows("SELECT status FROM attachment_queue WHERE delivery_id=?", (delivery["id"],))
                # blocked is a known pre-insertion refusal. An interrupted
                # insertion cannot be rebuilt even if part of it was removed.
                safe = all(row["status"] in {"pending", "blocked"} for row in rows)
                if safe:
                    self._db.execute("UPDATE attachment_deliveries SET status='superseded' WHERE id=? AND status='pending'",
                                     (delivery["id"],))
                    self._db.execute("UPDATE attachment_queue SET delivery_id=NULL,status='pending',last_error=NULL "
                        "WHERE delivery_id=? AND status IN ('pending','blocked') AND removed=0", (delivery["id"],))
                else:
                    self._db.execute("UPDATE attachment_deliveries SET status='uncertain' WHERE id=? AND status='pending'",
                                     (delivery["id"],))
                    self._db.execute("UPDATE attachment_queue SET status='uncertain' WHERE delivery_id=? "
                        "AND status IN ('pending','blocked','inserting') AND removed=0", (delivery["id"],))
            self._db.execute(
                "UPDATE attachment_deliveries SET status='removed' WHERE session_id=? AND status='uncertain' "
                "AND NOT EXISTS (SELECT 1 FROM attachment_queue WHERE delivery_id=attachment_deliveries.id "
                "AND removed=0)", (session_id,),
            )
            self._db.execute(
                "UPDATE attachment_batches SET closed=1,summary_dirty=1,summary_revision=summary_revision+1 WHERE session_id=?", (session_id,),
            )

    def reassign_attachments(self, old: str, new: str, *, title: str | None = None,
                             follow: bool = False) -> int:
        # Append the moved queue after the new recipient's existing queue. Numeric
        # insertion IDs alone could interleave a frozen old chunk with target rows.
        # follow: the same conversation resumed in `new`. Waiting rows continue
        # there; settled failures stay with the stopped session (the owner's
        # explicit forward, follow=False, retries them).
        moved = "('pending','blocked','inserting','uncertain')" if follow else "('pending','blocked','inserting','failed','uncertain')"
        with self._db:
            reason = tr('recipient_changed')
            self._db.execute("UPDATE attachment_deliveries SET status='uncertain',last_error=? "
                "WHERE status='pending' AND id IN (SELECT delivery_id FROM attachment_queue "
                "WHERE session_id=? AND status='inserting' AND kind!='control' AND removed=0)", (reason, old))
            self._db.execute("UPDATE attachment_queue SET status='uncertain',last_error=? "
                "WHERE session_id=? AND status='inserting' AND kind!='control' AND removed=0", (reason, old))
            retained_controls = self._db.execute(
                "SELECT COUNT(*) FROM attachment_queue WHERE session_id=? AND kind='control' "
                "AND status IN ('pending','blocked','inserting','failed','uncertain') AND removed=0", (old,),
            ).fetchone()[0]
            rows = self._attachment_rows(
                f"SELECT * FROM attachment_queue WHERE session_id=? AND status IN {moved} "
                "AND kind!='control' AND removed=0 ORDER BY queue_order,id", (old,),
            )
            maximum = self._db.execute("SELECT COALESCE(MAX(queue_order),0) FROM attachment_queue").fetchone()[0]
            # A resume changes only the process, never the owner's intended
            # destination (question, inbox, or prompt). Only an explicit
            # forward can convert a held answer or file into a new prompt.
            redirect = "" if follow else "conversation='',inbox_only=0,question_route=NULL,reply_to_message_id=NULL,"
            for position, row in enumerate(rows, 1):
                self._db.execute(
                    f"UPDATE attachment_queue SET session_id=?,queue_order=?,{redirect}"
                    "delivery_id=CASE WHEN status='failed' THEN NULL ELSE delivery_id END,"
                    "status=CASE WHEN status IN ('failed','blocked') THEN 'pending' ELSE status END,"
                    "last_error=CASE WHEN status='blocked' THEN NULL ELSE last_error END,"
                    "next_download_at=0 WHERE id=?",
                    (new, maximum + position, row["id"]),
                )
            batch_ids = list(dict.fromkeys(row["batch_id"] for row in rows))
            for batch_id in batch_ids:
                batch = self._attachment_rows("SELECT * FROM attachment_batches WHERE id=?", (batch_id,))[0]
                new_title = self.session_title(new, title)
                already_delivered = self._db.execute(
                    "SELECT COUNT(*) FROM attachment_queue WHERE batch_id=? AND status='delivered'", (batch_id,),
                ).fetchone()[0] + batch["pruned_delivered"]
                if already_delivered:
                    new_title += tr('previous_recipient', count=already_delivered, title=batch['title'])
                self._db.execute(
                    "UPDATE attachment_batches SET session_id=?,title=?,closed=1,summary_text=NULL,summary_legacy_quiet=0,summary_dirty=1,summary_revision=summary_revision+1 WHERE id=?",
                    (new, new_title, batch_id),
                )
            self._db.execute(
                "UPDATE attachment_deliveries SET session_id=?,next_attempt_at=0 WHERE session_id=? AND id IN "
                "(SELECT delivery_id FROM attachment_queue WHERE session_id=? "
                "AND status IN ('pending','blocked','inserting','failed','uncertain') AND removed=0)", (new, old, new),
            )
            return int(retained_controls)
