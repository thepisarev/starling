"""Frozen verbatim StateStore methods from de8487932dff0129cdfd7d92a06088ffb922c6fc.

Original state.py SHA256: 9e168a6959de7fc412aecb62f3c3a479a8e2f385966a919a7789197a69c4167d
Only imports and methods needed to create historical migration databases are kept.
These methods must not be rewritten using the current schema.
"""
from __future__ import annotations

import json

import hashlib

import secrets

import sqlite3

import time

from contextlib import closing

from dataclasses import asdict

from pathlib import Path


class StateStore:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._path = path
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
            CREATE TABLE IF NOT EXISTS delivery_reactions (
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                payload TEXT NOT NULL,
                PRIMARY KEY(chat_id,message_id)
            );
            CREATE TABLE IF NOT EXISTS settings (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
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
            CREATE TABLE IF NOT EXISTS delivery_records (
                session_id TEXT NOT NULL,
                record_id TEXT NOT NULL,
                PRIMARY KEY(session_id,record_id)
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
            "transcript_generations": {
                "incremental": "INTEGER NOT NULL DEFAULT 0", "scan_offset": "INTEGER",
                "partial_start": "INTEGER",
            },
            "attachment_queue": {
                "queue_order": "INTEGER", "file_id": "TEXT", "update_id": "INTEGER",
                "original_name": "TEXT NOT NULL DEFAULT ''",
                "kind": "TEXT NOT NULL DEFAULT 'attachment'",
                "inbox_only": "INTEGER NOT NULL DEFAULT 0",
                "download_status": "TEXT NOT NULL DEFAULT 'ready'",
                "download_attempts": "INTEGER NOT NULL DEFAULT 0",
                "next_download_at": "REAL NOT NULL DEFAULT 0", "completed_at": "REAL",
            },
            "attachment_batches": {
                "summary_dirty": "INTEGER NOT NULL DEFAULT 1",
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
        self._db.executescript("""
            UPDATE attachment_queue SET queue_order=id WHERE queue_order IS NULL;
            CREATE INDEX IF NOT EXISTS attachment_queue_active_idx
                ON attachment_queue(session_id,queue_order,id,batch_id)
                WHERE status='pending' AND removed=0;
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
        self._db.commit()
        path.chmod(0o600)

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
        self._db.execute(
            "INSERT OR IGNORE INTO delivery_items "
            "(id,session_id,sequence,source_key,payload,created_at) VALUES(?,?,?,?,?,?)",
            (delivery_id, session_id, sequence, source_key,
             json.dumps(payload, ensure_ascii=False), time.time()),
        )
        self._db.commit()
        return delivery_id

    def close(self) -> None:
        self._db.close()

    def set_setting(self, key: str, value: str) -> None:
        self._db.execute(
            "INSERT INTO settings(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )
        self._db.commit()

    def set_owner_chat(self, chat_id: int) -> None:
        self.set_setting("owner_chat_id", str(chat_id))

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

    def save_live_cursor(
        self,
        session_id: str,
        *,
        claude_session_id: str | None,
        transcript_path: str,
        byte_offset: int,
    ) -> None:
        self._db.execute(
            "INSERT INTO live_cursors VALUES(?,?,?,?,?) "
            "ON CONFLICT(session_id) DO UPDATE SET "
            "claude_session_id=excluded.claude_session_id," 
            "transcript_path=excluded.transcript_path," 
            "byte_offset=excluded.byte_offset,updated_at=excluded.updated_at",
            (session_id, claude_session_id, transcript_path, byte_offset, time.time()),
        )
        self._db.commit()

