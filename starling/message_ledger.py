"""Bounded, text-free message observations in the bridge's existing SQLite DB."""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict, dataclass
import asyncio
import json
import logging
import sqlite3
import threading
from functools import wraps
from pathlib import Path
import math
import time
from typing import Any, Callable
from uuid import uuid4

from telegram.request import HTTPXRequest

from .lost_messages import KnownMessage, MessageGap, UncertainSend, detect_gaps

logger = logging.getLogger(__name__)


# Telegram creates a message while handling the request; an unanswered
# request is settled long before this. Two minutes covers retries and clocks.
UNBOUNDED_SETTLE_SECONDS = 120.0

# These calls generate a service message even though they don't return a
# Message. close/reopen/edit return only True, leaving its exact ID unknown.
TOPIC_SERVICE_METHODS = {
    "forum_topic_created": "createForumTopic",
    "forum_topic_edited": "editForumTopic",
    "forum_topic_closed": "closeForumTopic",
    "forum_topic_reopened": "reopenForumTopic",
}
TOPIC_MESSAGE_METHODS = frozenset(TOPIC_SERVICE_METHODS.values())


@dataclass
class SendAttempt:
    key: str
    lower_id: int
    count: int
    finished_at: float | None = None
    upper_id: int | None = None
    unbounded: bool = False


def serialized(method):
    @wraps(method)
    def wrapped(self, *args, **kwargs):
        with self._lock:
            return method(self, *args, **kwargs)
    return wrapped


class MessageLedger:
    def __init__(self, state, owner_id: int, *, clock: Callable[[], float] = time.time) -> None:
        self._lock = threading.RLock()
        path = state._db.execute('PRAGMA database_list').fetchone()[2]
        self._owns_db = bool(path)
        self.db = sqlite3.connect(path, check_same_thread=False) if path else state._db
        self.db.execute('PRAGMA busy_timeout=10')
        self.db.execute('PRAGMA synchronous=FULL')
        # A separate SQLite recovery journal is written ONLY after a failed
        # main-DB transaction. Another StateStore writer cannot lock it. It
        # contains IDs/times, never message text or Telegram credentials.
        self._recovery_path = Path(path + '.message-recovery.sqlite3') if path else None
        self._recovery = None
        self._has_recovery = False
        self._active_operations = 0
        self._pending_messages = []
        self._pending_notices = []
        self._hard_failure_floor = 0
        self._history = None
        self._cached_gaps = None
        self._next_grace = float('inf')
        self._excluded_attempt = None
        self._since_prune = 0
        self._closed = False
        self.owner_id = owner_id
        self.clock = clock
        self.retain_count = 5000
        self.reliable = True
        self.max_unrecorded_id = 0
        self.attempts: dict[str, SendAttempt] = {}
        self.db.executescript('''
            CREATE TABLE IF NOT EXISTS observed_messages (
                chat_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                observed_at REAL NOT NULL,
                message_time REAL NOT NULL,
                incoming_at REAL,
                PRIMARY KEY(chat_id,message_id)
            );
            CREATE TABLE IF NOT EXISTS lost_message_notices (
                chat_id INTEGER NOT NULL,
                first_id INTEGER NOT NULL,
                last_id INTEGER NOT NULL,
                announced_at REAL NOT NULL,
                PRIMARY KEY(chat_id,first_id,last_id)
            );
            CREATE TABLE IF NOT EXISTS message_observation_state (
                chat_id INTEGER PRIMARY KEY,
                floor INTEGER NOT NULL DEFAULT 0,
                last_notice_at REAL
            );
            CREATE TABLE IF NOT EXISTS uncertain_message_sends (
                attempt_id TEXT PRIMARY KEY,
                chat_id INTEGER NOT NULL,
                lower_id INTEGER NOT NULL,
                count INTEGER NOT NULL,
                finished_at REAL,
                upper_id INTEGER,
                unbounded INTEGER NOT NULL DEFAULT 0
            );
        ''')
        if 'incoming_at' not in {row[1] for row in self.db.execute('PRAGMA table_info(observed_messages)')}:
            self.db.execute('ALTER TABLE observed_messages ADD COLUMN incoming_at REAL')
        if 'unbounded' not in {row[1] for row in self.db.execute('PRAGMA table_info(uncertain_message_sends)')}:
            self.db.execute('ALTER TABLE uncertain_message_sends ADD COLUMN unbounded INTEGER NOT NULL DEFAULT 0')
            # Existing windows cannot tell timeout from malformed receipt.
            self.db.execute('UPDATE uncertain_message_sends SET unbounded=1,upper_id=NULL')
        recovery = self._read_recovery()
        with self.db:
            self.db.execute('INSERT OR IGNORE INTO message_observation_state(chat_id) VALUES (?)', (owner_id,))
            # Old holes are not inferred on restart. In-flight sends from a
            # crashed process retain an open-ended uncertainty window.
            if recovery is None:
                self.db.execute('''UPDATE message_observation_state SET floor=max(floor,
                    coalesce((SELECT max(message_id) FROM observed_messages WHERE chat_id=?),0))
                    WHERE chat_id=?''', (owner_id, owner_id))
            self.db.execute('''UPDATE uncertain_message_sends SET finished_at=?,unbounded=1,upper_id=NULL
                WHERE chat_id=? AND finished_at IS NULL''', (clock(), owner_id))
            self._prune()
        self.last_notice_at = self.db.execute(
            'SELECT last_notice_at FROM message_observation_state WHERE chat_id=?', (owner_id,)).fetchone()[0]
        self.attempts = {row[0]: SendAttempt(*row) for row in self.db.execute('''
            SELECT attempt_id,lower_id,count,finished_at,upper_id,unbounded FROM uncertain_message_sends
            WHERE chat_id=?''', (owner_id,))}
        self.max_seen_id = self.db.execute('SELECT coalesce(max(message_id),0) FROM observed_messages WHERE chat_id=?',
                                          (owner_id,)).fetchone()[0]
        settled = False
        for attempt in self.attempts.values():
            if attempt.unbounded and attempt.finished_at is not None:
                first = self.db.execute('''SELECT min(message_id) FROM observed_messages
                    WHERE chat_id=? AND incoming_at IS NOT NULL AND message_time>?''',
                    (owner_id, attempt.finished_at + UNBOUNDED_SETTLE_SECONDS)).fetchone()[0]
                if first is not None:
                    attempt.upper_id, attempt.unbounded, settled = first - 1, False, True

        if recovery is not None:
            self.reliable = False
            self.max_unrecorded_id = recovery['max_unrecorded_id']
            self.max_seen_id = max(self.max_seen_id, recovery['max_seen_id'])
            self._hard_failure_floor = recovery['hard_failure_floor']
            self._pending_messages = [KnownMessage(**row) for row in recovery['messages']]
            self._pending_notices = recovery['notices']
            self.last_notice_at = recovery['last_notice_at']
            self.attempts = {row['key']: SendAttempt(**row) for row in recovery['attempts']}
            for attempt in self.attempts.values():
                if attempt.finished_at is None:
                    attempt.finished_at = clock()
                    attempt.unbounded = True
            self._commit()
        elif settled:
            self._commit()

    def _recovery_db(self):
        if self._recovery is None:
            self._recovery = sqlite3.connect(str(self._recovery_path) if self._recovery_path else ':memory:',
                                             check_same_thread=False)
            self._recovery.execute('PRAGMA synchronous=FULL')
            self._recovery.execute('CREATE TABLE IF NOT EXISTS recovery (owner INTEGER PRIMARY KEY,payload TEXT NOT NULL)')
        return self._recovery

    def _read_recovery(self):
        if self._recovery_path is None or not self._recovery_path.exists():
            return None
        row = self._recovery_db().execute('SELECT payload FROM recovery WHERE owner=?', (self.owner_id,)).fetchone()
        self._has_recovery = row is not None
        return json.loads(row[0]) if row else None

    def _persist_recovery(self):
        payload = dict(max_unrecorded_id=self.max_unrecorded_id, max_seen_id=self.max_seen_id,
            hard_failure_floor=self._hard_failure_floor, last_notice_at=self.last_notice_at,
            messages=[asdict(row) for row in self._pending_messages], notices=self._pending_notices,
            attempts=[asdict(a) for a in self.attempts.values()])
        db = self._recovery_db()
        with db:
            db.execute('INSERT OR REPLACE INTO recovery VALUES (?,?)', (self.owner_id, json.dumps(payload)))
        self._has_recovery = True

    async def run(self, method, *args, **kwargs):
        # Each operation owns the connection lock, including cancellation: a
        # cancelled caller waits for its durable write before shutdown closes DB.
        self._active_operations += 1
        task = asyncio.create_task(asyncio.to_thread(method, *args, **kwargs))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            await task
            raise
        finally:
            self._active_operations -= 1

    async def start_send(self, endpoint, data):
        task = asyncio.create_task(self.run(self.begin_send, endpoint, data))
        try:
            return await asyncio.shield(task)
        except asyncio.CancelledError:
            # No transport has started yet. A cancelled durable reservation
            # is a definite non-send, not an immortal in-flight uncertainty.
            attempt = await task
            await self.run(self.finish_send, attempt, rejected=True)
            raise

    @serialized
    def close(self):
        if self._closed:
            return
        if not self.reliable:
            self._commit()
        if self._recovery is not None:
            self._recovery.close()
        if self._owns_db:
            self.db.close()
        self._closed = True

    @contextmanager
    def _storage(self):
        with self.db:
            yield

    def _failed(self, exc: Exception) -> None:
        self.reliable = False
        self._history = None
        self._cached_gaps = None
        logger.error('Message observation unavailable: %s', type(exc).__name__)

    def _compact_attempts(self) -> None:
        completed = {}
        for attempt in tuple(self.attempts.values()):
            if attempt.finished_at is None:
                continue  # An in-flight callback still owns this identity.
            bounds = (attempt.lower_id, attempt.upper_id, attempt.unbounded, attempt.key.rpartition(":")[0])
            previous = completed.get(bounds)
            if previous is None:
                completed[bounds] = attempt
            else:
                previous.count += attempt.count
                previous.finished_at = max(previous.finished_at, attempt.finished_at)
                del self.attempts[attempt.key]
        windows = sorted(completed.values(), key=lambda a: a.finished_at)
        if len(windows) > self.retain_count:
            # Collapse only the oldest completed windows. Widening an envelope
            # can suppress a real loss, but cannot turn a bot send into a loss.
            merge = windows[:len(windows) - self.retain_count + 1]
            first = merge[0]
            first.lower_id = min(a.lower_id for a in merge)
            first.upper_id = None if any(a.upper_id is None for a in merge) else max(a.upper_id for a in merge)
            first.unbounded = any(a.unbounded for a in merge)
            first.count = sum(a.count for a in merge)
            first.finished_at = max(a.finished_at for a in merge)
            for attempt in merge[1:]:
                del self.attempts[attempt.key]

    def _flush_attempts(self) -> None:
        self._compact_attempts()
        current = {a.key: (a.lower_id, a.count, a.finished_at, a.upper_id, a.unbounded) for a in self.attempts.values()}
        stored = {row[0]: tuple(row[1:]) for row in self.db.execute('''
            SELECT attempt_id,lower_id,count,finished_at,upper_id,unbounded FROM uncertain_message_sends
            WHERE chat_id=?''', (self.owner_id,))}
        self.db.executemany('DELETE FROM uncertain_message_sends WHERE attempt_id=? AND chat_id=?',
                            [(key, self.owner_id) for key in stored.keys() - current.keys()])
        self.db.executemany('INSERT OR REPLACE INTO uncertain_message_sends VALUES (?,?,?,?,?,?,?)',
            [(key, self.owner_id, *values) for key, values in current.items() if stored.get(key) != values])

    def _prune(self) -> None:
        row = self.db.execute('''SELECT message_id FROM observed_messages
            WHERE chat_id=? ORDER BY message_id DESC LIMIT 1 OFFSET ?''',
            (self.owner_id, self.retain_count)).fetchone()
        if row is not None:
            cutoff = row[0]
            self.db.execute('UPDATE message_observation_state SET floor=max(floor,?) WHERE chat_id=?',
                            (cutoff, self.owner_id))
            self.db.execute('DELETE FROM observed_messages WHERE chat_id=? AND message_id<=?',
                            (self.owner_id, cutoff))
        floor = self.db.execute('SELECT floor FROM message_observation_state WHERE chat_id=?',
                                (self.owner_id,)).fetchone()[0]
        self.db.execute('DELETE FROM lost_message_notices WHERE chat_id=? AND last_id<=?', (self.owner_id, floor))
        self.db.execute('DELETE FROM uncertain_message_sends WHERE chat_id=? AND upper_id<=?', (self.owner_id, floor))
        self.attempts = {key: a for key, a in self.attempts.items()
                         if a.upper_id is None or a.upper_id > floor}

    @staticmethod
    def _positive_id(value: Any) -> int | None:
        if isinstance(value, bool) or not isinstance(value, (str, int)):
            return None
        try:
            number = int(value)
        except ValueError:
            return None
        return number if 0 < number < 2**63 else None

    def _message(self, value: Any, now: float, *, chat_id: Any = None, incoming: bool = False) -> KnownMessage | None:
        if hasattr(value, 'to_dict'):
            value = value.to_dict()
        elif not isinstance(value, dict) and hasattr(value, 'message_id'):
            value = {'message_id': value.message_id}
        if not isinstance(value, dict):
            return None
        chat = value.get('chat')
        if isinstance(chat, dict):
            if chat.get('type') not in {'private', 'group'}:
                return None
            chat_id = chat.get('id')
        if not self._shared_chat(chat_id):
            return None
        incoming = incoming and isinstance(chat, dict) and chat.get('type') == 'private' and chat_id == self.owner_id
        message_id = self._positive_id(value.get('message_id'))
        if message_id is None:
            return None
        date = value.get('date')
        time_known = (isinstance(date, (int, float)) and not isinstance(date, bool)
                      and 0 < date <= now + 86400)
        stamp = float(date) if time_known else now
        return KnownMessage(message_id, now, stamp, incoming, time_known)

    @staticmethod
    def _shared_chat(chat_id):
        # Bot API basic-group IDs are negative, supergroup/channel IDs use
        # the -1000000000000 offset. Explicit result chat.type wins above.
        if isinstance(chat_id, bool):
            return False
        try:
            chat_id = int(chat_id)
        except (TypeError, ValueError):
            return False
        return 0 < chat_id < 2**63 or -1000000000000 < chat_id < 0

    def _save(self, messages: list[KnownMessage]) -> None:
        if not messages:
            return
        self.max_seen_id = max(self.max_seen_id, *(row.message_id for row in messages))
        self._pending_messages.extend(messages)
        self._history = None
        self._cached_gaps = None
        for row in messages:
            if row.incoming and row.time_known:
                for attempt in self.attempts.values():
                    if attempt.finished_at is None:
                        continue
                    if attempt.unbounded:
                        # A send whose outcome is unknown still happened then:
                        # its message, if any, exists within minutes. Left
                        # open-ended, seven such records hid seven of the
                        # owner's lost messages on 18.11.
                        if row.message_time > attempt.finished_at + UNBOUNDED_SETTLE_SECONDS:
                            attempt.upper_id, attempt.unbounded = row.message_id - 1, False
                    elif row.message_time > math.ceil(attempt.finished_at):
                        bound = row.message_id - 1
                        attempt.upper_id = bound if attempt.upper_id is None else min(attempt.upper_id, bound)

    def _commit(self):
        messages = self._pending_messages
        try:
            with self._storage():
                self.db.executemany('''INSERT INTO observed_messages
                    (chat_id,message_id,observed_at,message_time,incoming_at) VALUES (?,?,?,?,?)
                    ON CONFLICT(chat_id,message_id) DO UPDATE SET
                    incoming_at=excluded.incoming_at
                    WHERE observed_messages.incoming_at IS NULL AND excluded.incoming_at IS NOT NULL''',
                    [(self.owner_id, row.message_id, row.observed_at, row.message_time,
                      row.observed_at if row.incoming else None) for row in messages])
                if messages:
                    self.db.execute('''UPDATE message_observation_state SET floor=?
                        WHERE chat_id=? AND floor=0''', (min(row.message_id for row in messages), self.owner_id))
                if self._hard_failure_floor:
                    self.db.execute('UPDATE message_observation_state SET floor=max(floor,?) WHERE chat_id=?',
                                    (self._hard_failure_floor, self.owner_id))
                for first, last, stamp in self._pending_notices:
                    self.db.execute('INSERT OR IGNORE INTO lost_message_notices VALUES (?,?,?,?)',
                                    (self.owner_id, first, last, stamp))
                if self._pending_notices:
                    self.db.execute('UPDATE message_observation_state SET last_notice_at=? WHERE chat_id=?',
                                    (self.last_notice_at, self.owner_id))
                self._flush_attempts()
                self._since_prune += len(messages)
                if self._since_prune >= min(128, self.retain_count):
                    self._prune()
                    self._since_prune = 0
            if self._has_recovery:
                with self._recovery:
                    self._recovery.execute('DELETE FROM recovery WHERE owner=?', (self.owner_id,))
                self._has_recovery = False
            self._pending_messages = []
            self._pending_notices = []
            self.reliable = True
            self.max_unrecorded_id = 0
            self._hard_failure_floor = 0
        except Exception as exc:
            self.max_unrecorded_id = max([self.max_unrecorded_id] + [row.message_id for row in messages])
            if getattr(exc, 'sqlite_errorcode', None) not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED):
                self._hard_failure_floor = max(self._hard_failure_floor, self.max_unrecorded_id)
            self._failed(exc)
            # If BOTH stores fail, propagate: polling must not acknowledge a
            # batch whose observation is durable nowhere.
            self._persist_recovery()

    @serialized
    def observe_update(self, updates: Any) -> None:
        now = self.clock()
        batch = updates if isinstance(updates, (list, tuple)) else [updates]
        messages = []
        service_ids = set()
        for update in batch:
            if not isinstance(update, dict):
                continue
            for key, value in update.items():
                if key == 'callback_query' and isinstance(value, dict):
                    value = value.get('message')
                sender = value.get('from') if isinstance(value, dict) else None
                incoming = (key == 'message' and isinstance(sender, dict)
                            and sender.get('id') == self.owner_id and sender.get('is_bot') is False
                            and not TOPIC_SERVICE_METHODS.keys() & value.keys())
                message = self._message(value, now, incoming=incoming)
                if message is not None:
                    messages.append(message)
                    if (key == "message" and isinstance(sender, dict) and sender.get("is_bot") is True
                            and isinstance(value.get("chat"), dict) and value["chat"].get("id") == self.owner_id
                            and message.message_id not in service_ids):
                        for field in TOPIC_SERVICE_METHODS.keys() & value.keys():
                            service_ids.add(message.message_id)
                            self._settle_topic_service(TOPIC_SERVICE_METHODS[field], value, message)
        self._save(messages)
        if messages or not self.reliable:
            self._commit()

    def _settle_topic_service(self, method, value, message):
        # An edit/close/reopen returns only True. Once its actual service
        # message arrives, that reservation must not mask another missing ID.
        prefix = f"{method}:{value.get('message_thread_id')}:"
        candidates = [a for a in self.attempts.values() if a.key.startswith(prefix)
                      and a.lower_id < message.message_id and (a.upper_id is None or message.message_id <= a.upper_id)]
        if not candidates or self.db.execute("SELECT 1 FROM observed_messages WHERE chat_id=? AND message_id=?",
                                             (self.owner_id, message.message_id)).fetchone():
            return
        attempt = min(candidates, key=lambda a: a.lower_id)
        if attempt.count == 1:
            del self.attempts[attempt.key]
        else:
            attempt.count -= 1
        self._cached_gaps = None

    def send_count(self, endpoint: str, data: dict) -> int:
        if not self._shared_chat(data.get('chat_id')):
            return 0
        if endpoint in TOPIC_MESSAGE_METHODS:
            return 1
        if not endpoint.startswith(('send', 'copy', 'forward')) or endpoint in {'sendChatAction', 'sendMessageDraft'}:
            return 0
        key = 'media' if endpoint == 'sendMediaGroup' else 'message_ids' if endpoint in {'copyMessages', 'forwardMessages'} else None
        if key:
            values = data.get(key)
            # Telegram's batch limits: a malformed/opaque argument must not
            # undercount messages that may already have been accepted.
            return len(values) if isinstance(values, (list, tuple)) and values else (10 if key == 'media' else 100)
        return 1

    @serialized
    def begin_send(self, endpoint: str, data: dict) -> SendAttempt | None:
        count = self.send_count(endpoint, data)
        if not count:
            return None
        key = uuid4().hex
        if endpoint in TOPIC_MESSAGE_METHODS and data.get("message_thread_id") and data.get("chat_id") == self.owner_id:
            key = f"{endpoint}:{data['message_thread_id']}:{key}"
        attempt = SendAttempt(key, self.max_seen_id, count)
        self.attempts[attempt.key] = attempt
        self._cached_gaps = None
        self._commit()
        return attempt

    def _receipt_message(self, endpoint, value, chat_id):
        if endpoint == "createForumTopic":
            # Non-General topic IDs equal the ID of their creation service
            # message (https://core.telegram.org/api/forum).
            thread_id = (value.get("message_thread_id") if isinstance(value, dict)
                         else getattr(value, "message_thread_id", None))
            value = {"message_id": thread_id}
        return self._message(value, self.clock(), chat_id=chat_id)

    @serialized
    def finish_send(self, attempt: SendAttempt | None, *, result: Any = None, rejected: bool = False,
                    endpoint: str = '', data: dict | None = None, unbounded: bool = False) -> None:
        if attempt is None:
            return
        if not rejected:
            batch = result if isinstance(result, (list, tuple)) else [result]
            messages = [message for value in batch
                        if (message := self._receipt_message(endpoint, value, (data or {}).get('chat_id'))) is not None]
            self._save(messages)
            # Successful batch APIs may legitimately skip uncopyable items.
            # A parsed list is complete only when every returned item is valid.
            received = len({message.message_id for message in messages})
            # A parsed message from an independent namespace is proof that
            # this call consumed no shared IDs, not an unknown shared send.
            independent = bool(batch) and all(isinstance(value, dict) and
                isinstance(value.get('chat'), dict) and value['chat'].get('type') in {'channel', 'supergroup'}
                for value in batch)
            if endpoint in {'copyMessages', 'forwardMessages'}:
                complete = isinstance(result, (list, tuple)) and received == len(batch)
            elif endpoint == 'sendMediaGroup':
                complete = received == len(batch) == attempt.count
            else:
                complete = received == len(batch) == 1
            complete = complete or independent
        else:
            complete = True
        if complete:
            self.attempts.pop(attempt.key, None)
        else:
            attempt.finished_at = self.clock()
            attempt.unbounded = unbounded
            attempt.count = max(1, attempt.count - received)
        self._cached_gaps = None
        self._commit()

    @serialized
    def observe_result(self, endpoint: str, data: dict, result: Any) -> None:
        if not self.send_count(endpoint, data):
            return
        batch = result if isinstance(result, (list, tuple)) else [result]
        self._save([message for value in batch
                    if (message := self._receipt_message(endpoint, value, data.get('chat_id'))) is not None])
        self._commit()

    @serialized
    def recover(self):
        if not self.reliable:
            self._commit()

    @serialized
    def pending(self, *, now: float | None = None) -> list[MessageGap]:
        if not self.reliable:
            return []
        now = self.clock() if now is None else now
        try:
            if self._history is None:
                floor = self.db.execute('SELECT floor FROM message_observation_state WHERE chat_id=?',
                                        (self.owner_id,)).fetchone()[0]
                known = [KnownMessage(mid, incoming_at if incoming_at is not None else seen, stamp, incoming_at is not None)
                         for mid, seen, stamp, incoming_at in self.db.execute('''SELECT message_id,observed_at,message_time,incoming_at
                         FROM observed_messages WHERE chat_id=? ORDER BY message_id''', (self.owner_id,))]
                announced = self.db.execute('SELECT first_id,last_id FROM lost_message_notices WHERE chat_id=?',
                                            (self.owner_id,)).fetchall()
                self._history = floor, known, announced
            if self._cached_gaps is None or now >= self._next_grace:
                floor, known, announced = self._history
                self._cached_gaps = detect_gaps(known, floor=floor, now=now, announced=announced,
                    uncertain=[UncertainSend(a.lower_id, a.upper_id, a.count) for a in self.attempts.values()
                               if a.key != self._excluded_attempt])
                self._next_grace = min((row.observed_at + 5 for row in known
                    if row.incoming and row.message_id > floor and row.observed_at + 5 > now), default=float('inf'))
            return list(self._cached_gaps)
        except Exception as exc:
            self._failed(exc)
            self._persist_recovery()
            return []

    def check_guard(self, attempt, guard):
        # No wait or DB access on the event loop. A concurrent/pending writer
        # defers this notice to the next tick. run() marks operations BEFORE
        # submitting them, so a queued worker cannot mutate the snapshot
        # between this final guard and entry into the transport callback.
        if self._active_operations or not self._lock.acquire(blocking=False):
            return False
        if self._history is None:
            self._lock.release()
            return False
        # Exclude the just-created notification reservation from its own gap.
        self._excluded_attempt = attempt.key if attempt else None
        self._cached_gaps = None
        try:
            return guard()
        finally:
            self._excluded_attempt = None
            self._cached_gaps = None
            self._lock.release()

    def next_notice(self, *, now: float | None = None) -> MessageGap | None:
        now = self.clock() if now is None else now
        if self.last_notice_at is not None and now - self.last_notice_at < 30:
            return None
        gaps = self.pending(now=now)
        return gaps[0] if gaps else None

    @serialized
    def mark_announced(self, gap: MessageGap) -> None:
        now = self.clock()
        self.last_notice_at = now
        self._pending_notices.append((gap.first_id, gap.last_id, now))
        self._history = None
        self._cached_gaps = None
        self._commit()
        if not self.reliable:
            raise sqlite3.DatabaseError('Notice marker saved in recovery journal')


class ObservedUpdatesRequest(HTTPXRequest):
    """Observe the entire successful polling batch before PTB admits any item."""
    def __init__(self, ledger: MessageLedger) -> None:
        super().__init__()
        self.ledger = ledger

    async def post(self, *args, **kwargs):
        result = await super().post(*args, **kwargs)
        await self.ledger.run(self.ledger.observe_update, result)
        return result
