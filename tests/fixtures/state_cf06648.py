"""Frozen verbatim StateStore methods from cf06648a4ad9a66e81b5b5b3639b7101072a2494.

Original state.py SHA256: 8d666e8b44b510d612a3fbbb3a45b59d4db2f84c3d460882aa16873374785e89
Only imports and methods needed to create historical migration databases are kept.
These methods must not be rewritten using the current schema.
"""
from __future__ import annotations

import json

import secrets

import sqlite3

import time

from pathlib import Path


class StateStore:
    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._db = sqlite3.connect(path)
        self._db.execute("PRAGMA busy_timeout=5000")
        self._db.execute("PRAGMA journal_mode=WAL")
        self._db.execute("PRAGMA synchronous=FULL")
        self._db.executescript(
            """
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
        self._db.commit()
        path.chmod(0o600)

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

