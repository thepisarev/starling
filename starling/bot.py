from __future__ import annotations

import asyncio
import errno
import hashlib
import html
import io
import json
import logging
import math
import mimetypes
import os
import re
import shutil
import sqlite3
import subprocess
import time
import uuid
import weakref
from asyncio import sleep as _outgoing_sleep
from collections import defaultdict
from contextlib import AsyncExitStack
from dataclasses import replace
from datetime import datetime, timezone, timedelta
from pathlib import Path
from time import time as _outgoing_now
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Literal

from .auto_mode import decline_auto_setup

from telegram import (
    BotCommand,
    BotCommandScopeChat,
    InlineKeyboardButton,
    InlineKeyboardMarkup,
    KeyboardButton,
    ReplyKeyboardMarkup,
    ReplyKeyboardRemove,
    Update,
)
from telegram.error import BadRequest, Conflict, Forbidden, InvalidToken, NetworkError, RetryAfter, TelegramError, TimedOut
from telegram.constants import ParseMode
from telegram.ext import (
    Application,
    ApplicationBuilder,
    ApplicationHandlerStop,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    MessageReactionHandler,
    TypeHandler,
    filters,
)

from .i18n import bot_language, tr
from .config import Config
from .intake import AdmissionJournal, AdmissionQueue
from .delivery import BLOCKED_CARD_ATTEMPTS, LATE_ACK_SECONDS, QUEUED_REASON, delivery_signals
from .work_events import read_events as read_work_events
from .display_monitor import DisplayMonitor, MISSING_TURNS, parser_self_check
from .display import DISPLAY_GRACE, discard_old_activity, normalize_reply, expire_activity, stopped_display, text_digest
from .work_cards import WorkActivity
from .outbound import ActivityFrameSkipped, OutboundLimiter
from .lost_messages import loss_notice
from .message_ledger import MessageLedger, ObservedUpdatesRequest
from .context_status import (
    context_band,
    context_percentage,
    captured_at,
    effort_level,
    format_context,
    load_snapshot,
    model_name,
)
from .events import (
    EVENT_ID_RE,
    approval_key,
    decision_lock,
    permission_deadline,
    load_event,
    permission_summary,
    redact,
    retry_instruction,
    write_approval,
    write_decision,
)
from .history import UUID_RE, conversation_page, encoded_project_dir, list_history
try:
    from .hook_drift import project_family, check_hook_drift
except ModuleNotFoundError as error:
    if error.name != __package__ + ".hook_drift":
        raise
    project_family = None
from .fast_send import FastSender, Unproven
from .live_state import LiveState
from .link import COMPACT_SECONDS, CONTROL_SECONDS, LinkLost
from .starling import StarlingClient, StarlingControlNotSent, StarlingControlRejected, StarlingError, StarlingNotSent, StarlingSpawnError, claude_is_free
from .topics import TopicManager, is_topic_rejection
from .state import ATTACHMENT_PROMPT_BYTES, StateStore
from .transcript import (
    AssistantFile,
    AssistantRecord,
    AssistantRecordsRead,
    FINGERPRINT_WINDOW,
    RECOVERY_WINDOW,
    BASELINE_IDENTITY_WINDOW,
    bounded_tail_start,
    recent_recovery_start,
    transcript_recovery_window,
    TranscriptRead,
    outbox_sequence,
    transcript_fingerprint,
    transcript_fingerprint_matches,
    legacy_transcript_fingerprint,
    latest_user_prompt_end,
    turn_started_after,
    read_assistant_records,
    read_assistant_text,
    _record_time,
    sendable_event,
)
from .voice import AUDIO_TYPES, GroqWhisper, TemporaryTranscriptionError, TranscriptionError, needs_split

logger = logging.getLogger(__name__)
MAX_TELEGRAM_TEXT = 3800
CONTROL_RECHECK_SECONDS = 5.0
DUPLICATE_NOTICE_SECONDS = 60.0
# Pace background messages for one private chat, with headroom for owner commands.
OUTGOING_INTERVAL = 1.0
OUTGOING_MINUTE_LIMIT = 50
OUTGOING_MINUTE = 60.0
# Sustained traffic at half the minute cap over ten minutes would be 250 sends.
# Allow that, but stop a replay like the 16 October outage (~850 old messages).
OUTGOING_FLOOD_LIMIT = 300
OUTGOING_FLOOD_WINDOW = 600.0
# Catch a replay running near the minute cap within the first three minutes.
OUTGOING_SUSTAINED_LIMIT = 120
OUTGOING_SUSTAINED_WINDOW = 180.0
VOICE_PROCESSING_TIMEOUT = 120.0
VOICE_DOWNLOAD_TIMEOUT = 900.0
# A voice message keeps its place in the queue while transcription is retried
# after a temporary failure; after this long it fails with a card instead.
VOICE_RETRY_WINDOW = 180.0
# Bottom keyboard: the recipient is "▶", every other live session "○".
SESSION_KEY_ACTIVE = "▶ "
SESSION_KEY_OTHER = "○ "
MODEL_RE = re.compile(r"^[A-Za-z0-9._:-]{1,100}$")
MODEL_SWITCH_TARGET_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/+ -]{0,99}$")
ANSI_SGR_RE = re.compile(r"\x1b\[[0-9;]*m")
EFFORT_LEVELS = ("low", "medium", "high", "xhigh", "max")
MODEL_SHORTCUTS = ("auto", "opus", "fable", "sonnet")
MODEL_CONFIRMATION_PENDING = "__model_confirmation_pending__"
SCREEN_CAPTURE_LINES = 60
SCREEN_MAX_CHARS = 3500  # <pre> and escaping must fit Telegram's 4096
SCREEN_BUTTON_TTL = 1800
SCREEN_REDRAW_DELAY = 0.4  # a key's redraw is often slower than 50 ms

TUI_KEY_LABELS = {
    "Enter": "Enter",
    "Escape": "Esc",
    "Up": "↑",
    "Down": "↓",
    "Tab": "Tab",
    **{str(number): str(number) for number in range(1, 10)},
}



_RICH_META = {"type", "url", "size", "is_rtl", "language", "id", "width", "height",
              "custom_emoji_id", "user_id", "email_address", "phone_number", "anchor"}


def _rich_inline(node: Any) -> str:
    """One line of RichText: runs are joined as written, never one per line."""
    if isinstance(node, str):
        return node
    if isinstance(node, list):
        return "".join(_rich_inline(item) for item in node)
    if isinstance(node, dict):
        for key in ("text", "texts", "markdown", "content", "caption", "plain_text"):
            if key in node:
                return _rich_inline(node[key])
        return "".join(_rich_inline(value) for key, value in node.items()
                       if key not in _RICH_META and isinstance(value, (str, list, dict)))
    return ""


def _flatten_rich(node: Any, out: list[str] | None = None) -> str:
    """Собрать текст из блочной структуры rich_message.

    Блок (абзац, заголовок, пункт списка) даёт одну строку; внутри блока
    куски RichText — жирное, ссылки, код — склеиваются как написаны. До 18.11
    каждый кусок шёл отдельной строкой, и жирное слово рвало абзац.
    Неизвестные виды блоков разбираются по тем же правилам.
    """
    top = out is None
    if out is None:
        out = []
    if isinstance(node, str):
        out.append(node)
    elif isinstance(node, list):
        for item in node:
            _flatten_rich(item, out)
    elif isinstance(node, dict):
        if "blocks" in node:
            _flatten_rich(node["blocks"], out)
        elif "items" in node and isinstance(node["items"], list):
            ordered = "ordered" in str(node.get("type", "")) or node.get("ordered") is True
            for number, item in enumerate(node["items"], 1):
                marker = f"{number}. " if ordered else "• "
                if isinstance(item, dict) and "blocks" in item:
                    nested: list[str] = []
                    _flatten_rich(item["blocks"], nested)
                    lines = [line for line in nested if line.strip()]
                    if lines:
                        out.append(marker + lines[0])
                        out.extend("  " + line for line in lines[1:])
                else:
                    out.append(marker + _rich_inline(item))
        else:
            out.append(_rich_inline(node))
    return "\n".join(part.strip() for part in out if part.strip()) if top else ""


def attachment_idle_backoff(idle: int) -> float:
    """Pause after the idle-th empty pass: none for three, then 1, 2, 4 ... 30 s."""
    return 0.0 if idle <= 3 else min(30.0, 2.0 ** min(idle - 4, 5))


BRIDGE_NAME = os.environ.get("STARLING_DISPLAY_NAME", "Starling")
FILE_NAMESPACE = os.environ.get("STARLING_FILE_NAMESPACE", "starling")
HELP_NOTE = os.environ.get("STARLING_HELP_NOTE_EN" if bot_language() == "en" else "STARLING_HELP_NOTE", "")
TRUST_NOTE = os.environ.get("STARLING_TRUST_NOTE_EN" if bot_language() == "en" else "STARLING_TRUST_NOTE", "")


class DeliveryPaused(TelegramError):
    """A background send was deferred without dispatch."""


OutgoingMode = Literal["paced", "immediate", "try"]


def _interactive_hook(event: dict[str, Any]) -> bool:
    name = str(event.get("hook_event_name") or "")
    return name in {"PermissionRequest", "PermissionDenied", "Elicitation"} or (
        name == "PreToolUse" and event.get("tool_name") == "AskUserQuestion"
    )


class Bridge(LiveState):
    def __init__(self, config: Config) -> None:
        self.config = config
        config.data_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        config.inbox_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        (config.outbox_dir / "pending").mkdir(parents=True, exist_ok=True, mode=0o700)
        (config.outbox_dir / "files").mkdir(parents=True, exist_ok=True, mode=0o700)
        config.events_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        config.decisions_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        config.questions_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.display_monitor = DisplayMonitor()
        self.state = StateStore(config.state_db)
        self.topics = TopicManager(
            self.state, reserve=lambda bot, **kw: self._reserve_outgoing(bot, **kw),
            record_message=self._record_session_message, farewell=self._topic_farewell,
        )
        self.topic_registry_poll = None
        self.topic_stop_deadlines: dict[str, float] = {}
        self.startup_topics = {row["session_id"] for row in self.state.topics(self.state.owner_chat())
                               if row["status"] in {"open", "closing"}}
        if self.state.get_setting("delivery_warning_at"):
            # Only the old minute-based policy wrote this key. Retire its pause
            # on upgrade, keeping the timestamps for pacing.
            self.state.set_setting("delivery_paused", "0")
            self.state.set_setting("delivery_warning_at", "")
        self.starling_state_root = Path(os.environ.get("KZC_STATE_DIR") or "~/.local/state/kzc").expanduser()
        self.state.conversation_of = self._current_conversation
        self.state.migrate_pending_attachment_prompts(self.starling_state_root)
        self.message_ledger = MessageLedger(self.state, config.allowed_user_id)
        self.outbound = OutboundLimiter(message_ledger=self.message_ledger)
        self.lost_message_task: asyncio.Task[None] | None = None
        self.lost_message_lock = asyncio.Lock()
        self.lost_message_retry_at = 0.0
        self.state.recover_attachment_insertions()
        self.started_at = time.time()
        self.work_cards = WorkActivity(self, lambda text: _redact_secrets(text, self.config.telegram_bot_token))
        self.work_discard_before = self.started_at
        self.state.set_setting("display_discard_before", str(self.started_at))
        discard_old_activity(config.data_dir / "activity", self.started_at)
        self.state.recover_deliveries()
        # Pending and partially acknowledged deliveries retain durable ownership.
        # Only eligibility/generation/watermark checks may retire them.
        self.registry_available = False
        self.active_transcript_claims: set[str] = set()
        self.duplicate_sessions: set[str] = set()
        self.unowned_duplicates: dict[tuple[str, ...], float] = {}
        self.duplicate_notice_retry_at = 0.0
        self.stopped_final_deliveries = self.state.stopped_finals()
        self.unverified_finals = set(self.stopped_final_deliveries)
        self.outbox_cutovers: dict[str, float] = {}
        self.live_owners: dict[str, dict[str, Any]] | None = None
        self.confirmed_owner_ids: set[str] = set(self.state.cursors()) | set(self.state.outgoing_sessions())
        self.suspect_owner_ids: set[str] | None = None
        self.registry_suspended = False
        self.observed_transcripts: dict[str, tuple[str, str]] = {}
        self.pass_sends: defaultdict[str, int] = defaultdict(int)
        self.outgoing_lock = asyncio.Lock()
        self.direct_deliveries: set[str] = set()
        self.recovery_limits: dict[str, tuple[int, float, float]] = {}
        self.recovered_records: defaultdict[str, set[str]] = defaultdict(set)
        self.delivery_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self.session_retry_after: dict[str, float] = {}
        self.session_failures: defaultdict[str, int] = defaultdict(int)
        self.receipt_reader = FastSender(
            self.starling_state_root,
            Path(os.environ.get("KZC_HOOK") or "~/.local/libexec/kzc-hook").expanduser())
        self.starling = StarlingClient(config.starling_bin, fast=None if os.environ.get("STARLING_FAST_SEND") == "0"
                             else self.receipt_reader)
        if self.starling.fast is not None:
            self.starling.fast.claude_projects = config.claude_projects_dir.expanduser()
        self.whisper = GroqWhisper(
            config.groq_api_key, config.groq_base_url, config.groq_model
        ) if config.groq_api_key else None
        self.attachment_summary_lock = asyncio.Lock()
        self.attachment_tasks: dict[str, asyncio.Task[None]] = {}
        self.attachment_timers: dict[str, asyncio.TimerHandle] = {}
        self.attachment_wakes: dict[str, asyncio.Event] = {}
        self.control_rechecks: dict[str, float] = {}
        self.attachment_send_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self.rich_send_client: Any = None
        self.attachment_summary_task: asyncio.Task[None] | None = None
        self.attachment_download_slots = asyncio.Semaphore(3)
        # Recognition is slow: it must never hold the slot a file update awaits.
        self.attachment_voice_slots = asyncio.Semaphore(3)
        self.attachment_download_locks: weakref.WeakValueDictionary[int, asyncio.Lock] = weakref.WeakValueDictionary()
        self.attachment_keyboards: dict[tuple[str, bool, bool], tuple[float, InlineKeyboardMarkup]] = {}
        self.attachment_prune_at = 0.0
        self.activity_prune_at = 0.0
        self.attachment_stopping = False
        self.session_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self.watch_task: asyncio.Task[None] | None = None
        self.control_recovery_task: asyncio.Task[None] | None = None
        self.send_recovery_task: asyncio.Task[None] | None = None
        self.last_heartbeat = 0.0
        self.hook_watcher: asyncio.Task[None] | None = None
        self.hook_progress = 0.0
        self.file_drains: dict[str, asyncio.Task[None]] = {}
        self.pending_acks: dict[tuple[str, int], tuple[int, str | None]] = {}
        self.event_failures: defaultdict[str, int] = defaultdict(int)
        self.event_retry_after: dict[str, float] = {}
        self.active_sessions_cache: list[dict[str, Any]] = []
        self.active_sessions_refreshed_at = 0.0
        self.typing_sent_at: dict[tuple[int, int | None], float] = {}
        self.session_stopped_at: dict[str, float] = {}
        self.tui_gate_seen: dict[str, tuple[str, float]] = {}
        self.tui_gate_generations: dict[str, str] = {}
        self.tui_gate_hashes: dict[str, str] = {}
        self.tui_gate_checked_at: dict[str, float] = {}
        self.tui_gate_activity: dict[str, str] = {}
        self.tui_gate_requested: set[str] = set()
        self.tui_gate_registry_waiting: dict[str, str | None] = {}
        self.tui_gate_retry_at: dict[str, float] = {}
        self.waiting_gaps: set[str] = set()
        self.waiting_actions_running: set[str] = set()
        self.waiting_catalog_path = config.data_dir / "waiting-catalog.jsonl"
        self.waiting_catalog_rows: dict[str, str] = {}
        self.waiting_catalog_lines = 0
        self._load_waiting_catalog()
        self.attachment_idle_passes: dict[str, int] = {}
        self.attachment_recovery_seen: dict[str, tuple] = {}
        self.attachment_tui_class: dict[str, str] = {}
        self.held_media_group: str | None = None
        self.registry_snapshot: list[dict[str, Any]] | None = None
        self.registry_signature: tuple | None = None
        self.registry_polled_at = 0.0
        self.registry_refresh_task: asyncio.Task[list[dict[str, Any]]] | None = None
        self.watcher_signatures: dict[str, tuple] = {}
        self.hook_drift_next_check = 0.0
        self.session_keyboard_lock = asyncio.Lock()
        self.session_keyboard_retry_at = 0.0
        self.receipt_lock = asyncio.Lock()
        self.receipt_tasks: set[asyncio.Task[None]] = set()
        self.question_input_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self.control_tasks: set[asyncio.Task[None]] = set()
        self.transcript_stats: dict[tuple[str, str, str], tuple] = {}
        self.baseline_heartbeat: dict[str, float] = {}
        self.owner_transcript_paths: dict[str, tuple[str, str, str]] = {}
        self.transcript_root_snapshot: tuple[str, Path] | None = None
        self.message_delete_lock = asyncio.Lock()
        self.compact_message_locks: defaultdict[str, asyncio.Lock] = defaultdict(asyncio.Lock)
        self.session_replay_at: dict[str, float] = {}

    def _set_live_owners(self, sessions: list[dict[str, Any]], *, fresh_poll: bool = False) -> list[dict[str, Any]]:
        if not fresh_poll and sessions is getattr(self, "ownership_snapshot", None):
            return list(self.active_sessions_cache)
        self.ownership_snapshot = sessions
        if not fresh_poll and self.registry_suspended:
            supplied_ids = {str(row.get("id")) for row in sessions if row.get("active") is not False}
            if supplied_ids and supplied_ids >= self.confirmed_owner_ids:
                self.registry_suspended = False
                self.suspect_owner_ids = None
            else:
                return []
        # starling --active is authoritative; also reject explicitly stopped rows.
        candidates = [row for row in sessions if row.get("id")
                      and row.get("active") is not False
                      and row.get("serviceState", "active") == "active"
                      and (row.get("active") is True or (row.get("claude") or {}).get("status")
                           not in {"stopped", "inactive", "failed"})]
        by_path: dict[str, list[dict[str, Any]]] = defaultdict(list)
        path_snapshot: dict[str, tuple[str, str, str]] = {}
        root = self.config.claude_projects_dir.expanduser()
        self.transcript_root_snapshot = (str(root), root.resolve())
        owners: dict[str, dict[str, Any]] = {}
        for row in candidates:
            path = str((row.get("claude") or {}).get("transcript") or "")
            if path:
                canonical = str(Path(path).resolve())
                by_path[canonical].append(row)
                path_snapshot[str(row["id"])] = (path, str((row.get("claude") or {}).get("sessionId") or ""), canonical)
            else:
                owners[str(row["id"])] = row
        self.owner_transcript_paths = path_snapshot
        self.active_transcript_claims = set(by_path)
        duplicates: set[str] = set()
        unowned: dict[tuple[str, ...], float] = {}
        for rows in by_path.values():
            if len(rows) > 1:
                # Ambiguous active aliases: never guess by selected chat or order.
                # The hook journal is proof: a copy nobody ever asked anything
                # cannot be the session this conversation is held in.
                group = tuple(sorted(str(row["id"]) for row in rows))
                rows = [row for row in rows if self._conversation_was_asked(row)]
                if len(rows) != 1:
                    duplicates.update(group)
                    unowned[group] = self.unowned_duplicates.get(group, time.monotonic())
                    continue
                duplicates.update(set(group) - {str(rows[0]["id"])})
            owners[str(rows[0]["id"])] = rows[0]
        self.duplicate_sessions = duplicates
        self.unowned_duplicates = unowned
        ids = set(owners)
        # Capture liveness even when muted or before the first topic sync.
        self.startup_topics.difference_update(ids)
        if fresh_poll:
            shrinking = bool(self.confirmed_owner_ids - ids)
            if shrinking and self.suspect_owner_ids != ids:
                self.suspect_owner_ids = ids
                self.registry_suspended = True
            else:
                self.suspect_owner_ids = None
                self.registry_suspended = False
                self.confirmed_owner_ids = ids
        elif not self.confirmed_owner_ids and ids:
            self.confirmed_owner_ids = ids
        if self.registry_suspended:
            self.registry_available = True
            self.live_owners = {}
            self.active_sessions_cache = []
            return []
        for sid in set(self.observed_transcripts) - set(owners):
            self.state.set_setting(f"last_inactive:{sid}", str(time.time()))
            self.observed_transcripts.pop(sid, None)
            self.outbox_cutovers[sid] = time.time()
            self.recovery_limits.pop(sid, None)
            self.recovered_records.pop(sid, None)
        self.registry_available = True
        self.live_owners = owners
        self.active_sessions_cache = list(owners.values())
        for session_id, info in owners.items():
            self.state.session_title(session_id, info.get("title"))
        # A stale stopped cursor must not regain pending delivery if an active
        # record owns the file, even when active aliases make ownership ambiguous.
        cleared = 0
        for sid, cursor in self.state.cursors().items():
            path = str(cursor.get("transcript_path") or "")
            if (sid not in owners and cursor.get("pending") and path
                    and str(Path(path).resolve()) in self.active_transcript_claims):
                self._clear_stopped_pending(sid, cursor)
                cleared += 1
        if cleared:
            logger.info("Cleared %d stopped pending cursors claimed by active sessions", cleared)
        allowed = set(self.direct_deliveries)
        for delivery_id in list(self.stopped_final_deliveries):
            item = self.state.delivery(delivery_id)
            if item and self._stopped_final_owned(item) and item["status"] not in {"sent", "cancelled"}:
                allowed.add(delivery_id)
            else:
                if item and item["status"] not in {"sent", "cancelled"}:
                    self.state.update_delivery(delivery_id, status="cancelled")
                self.stopped_final_deliveries.pop(delivery_id, None)
                self.unverified_finals.discard(delivery_id)
        cancelled = self.state.cancel_deliveries(active_ids=set(owners), allowed_delivery_ids=allowed)
        if cancelled:
            logger.info("Cancelled %d outgoing deliveries for inactive/non-owner sessions", cancelled)
        return self.active_sessions_cache

    def _conversation_was_asked(self, info: dict[str, Any]) -> bool:
        """Did Claude accept a prompt of this conversation in this very session?"""
        session_id = str(info.get("id") or "")
        claude_id = str((info.get("claude") or {}).get("sessionId") or "")
        if not claude_id or not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id):
            return False
        path = self.starling_state_root / "sessions" / "deliveries" / session_id / "prompts.jsonl"
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            return False
        for line in reversed(lines):
            try:
                row = json.loads(line)
            except ValueError:
                continue  # the hook may be writing the last row right now
            if isinstance(row, dict) and row.get("claude_session_id") == claude_id:
                return True
        return False

    async def _report_unowned_duplicates(self, bot: Any) -> None:
        """Say once that replies stopped because two used sessions share a conversation."""
        try:
            reported = {tuple(group) for group in json.loads(self.state.get_setting("duplicate_notice") or "[]")}
        except (TypeError, ValueError):
            reported = set()
        current = reported & set(self.unowned_duplicates)
        chat_id = self.state.owner_chat()
        if chat_id is not None and not self.muted() and time.monotonic() >= self.duplicate_notice_retry_at:
            for group, since in self.unowned_duplicates.items():
                if group in current or time.monotonic() - since < DUPLICATE_NOTICE_SECONDS:
                    continue
                title = self.state.get_setting(f"title:{group[0]}") or group[0]
                try:
                    await self._session_send(bot, group[0], bot.send_message, chat_id=chat_id, text=tr(
                        "bridge.duplicate.notice", title=title, sessions="\n".join(group)))
                except TelegramError:
                    self.duplicate_notice_retry_at = time.monotonic() + 60
                    logger.warning("Duplicate conversation notice failed", exc_info=True)
                    break
                current.add(group)
        if current != reported:
            self.state.set_setting("duplicate_notice", json.dumps(sorted(current)))

    @staticmethod
    def _path_signature(path: Path, *, content: bool = False) -> tuple:
        try:
            stat = path.stat()
            signature = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns)
            return signature + (stat.st_ctime_ns,) if content else signature
        except OSError:
            return ()

    def _registry_signature(self) -> tuple:
        # starling owns these fixed HOME paths. A directory mtime alone misses
        # in-place Claude status/title updates, so include every immediate file.
        # Process/service death without a filesystem change is caught by the
        # mandatory full poll. Do not derive ownership inside the bridge.
        home = Path.home()
        roots = (home / ".local/state/kzc/sessions",
                 home / ".local/state/kzc/tmux", home / ".claude/sessions",
                 home / ".claude/projects")
        values = []
        for root in roots:
            values.append((str(root), self._path_signature(root)))
            try:
                values.extend((str(path), self._path_signature(path))
                              for path in sorted(root.iterdir()))
            except OSError:
                pass
        return tuple(values)

    async def _poll_live_owners(self, *, hook_events: bool = False) -> list[dict[str, Any]]:
        signature = self._registry_signature()
        if (self.registry_snapshot is not None and not hook_events
                and not self.registry_suspended and not getattr(self, "registry_failures", 0)
                and not any(turn.idle_poll is not None for turn in self.work_cards.turns.values())
                and signature == self.registry_signature
                and time.monotonic() - self.registry_polled_at < 60):
            # Preserve raw ambiguous aliases; the UI cache only contains owners.
            return self.registry_snapshot
        return await self._refresh_live_owners()

    async def _refresh_live_owners(self) -> list[dict[str, Any]]:
        signature = self._registry_signature()
        try:
            sessions = await self.starling.list_sessions(active_only=True)
        except Exception:
            # A slow or failed poll is not proof that sessions ended. Dropping
            # the owners forces full re-baselines of every live transcript on
            # the next poll, which loads the host and slows starling further.
            self.registry_failures = getattr(self, "registry_failures", 0) + 1
            if self.registry_failures < 3 and self.live_owners:
                logger.warning("Session registry poll failed (%d); keeping known owners",
                               self.registry_failures)
                return list(self.active_sessions_cache)
            self.suspect_owner_ids = None
            self.registry_suspended = True
            self.registry_available = False
            self.live_owners = {}
            self.active_sessions_cache = []
            logger.warning("Session registry unavailable; background delivery suspended", exc_info=True)
            return []
        self.registry_failures = 0
        self.registry_signature = signature
        self.registry_polled_at = time.monotonic()
        self.registry_snapshot = sessions
        await self._forget_confirmed_stops(sessions)
        self._set_live_owners(sessions, fresh_poll=True)
        return sessions  # Preserve ambiguous active claims for every watcher phase.

    async def _forget_confirmed_stops(self, sessions: list[dict[str, Any]]) -> None:
        """A session starling reports stopped is not a suspicious registry shrink.

        08.12: the shrink guard waited for two identical polls. With sessions
        starting and stopping between polls it stayed suspended for hours and
        took typing, drafts and background delivery with it.
        """
        listed = {str(row.get("id")) for row in sessions if row.get("id") and row.get("active") is not False}
        missing = self.confirmed_owner_ids - listed
        if not missing or len(missing) > 20:
            return
        gone = set()
        for sid in missing:
            try:
                info = await self.starling.inspect(sid)
            except StarlingError as exc:
                if "not found" in str(exc).lower():
                    gone.add(sid)
                continue
            except (OSError, ValueError, AttributeError):
                continue
            if info.get("active") is False:
                gone.add(sid)
        if gone:
            self.confirmed_owner_ids = self.confirmed_owner_ids - gone

    async def _eligible_session(self, session_id: str, transcript: str | None = None) -> bool:
        if self.live_owners is None:
            await self._refresh_live_owners()
        row = (self.live_owners or {}).get(session_id)
        if row is None:
            return False
        if transcript is not None:
            current = str((row.get("claude") or {}).get("transcript") or "")
            if current == transcript:
                return bool(current)
            return bool(current) and Path(current).resolve() == Path(transcript).resolve()
        return True

    async def _reserve_outgoing(
        self, bot: Any, *, session_id: str = "", mode: OutgoingMode = "paced",
        can_send: Callable[[], bool] | None = None,
    ) -> bool:
        """Pace ordinary sends in arrival order, counting attempts with unknown outcomes."""
        if mode == "paced":
            async with self.outgoing_lock:
                return await self._take_outgoing_slot(bot, session_id, mode, can_send)
        if mode == "try" and self.outgoing_lock.locked():
            return False
        # Immediate sends must be able to overtake a sleeping reservation.
        return await self._take_outgoing_slot(bot, session_id, mode, can_send)

    async def _take_outgoing_slot(
        self, bot: Any, session_id: str, mode: OutgoingMode,
        can_send: Callable[[], bool] | None,
    ) -> bool:
        while True:
            if self.state.get_setting("delivery_paused") == "1":
                return False
            if session_id and mode != "immediate" and self.pass_sends.get(session_id, 0) >= 8:
                # The durable delivery stays pending for the next watcher pass.
                return False
            now = _outgoing_now()
            # Re-read after each wait: a priority send can consume a slot meanwhile.
            stamps = json.loads(self.state.get_setting("outgoing_times") or "[]")
            recent = [stamp for stamp in stamps if now - OUTGOING_FLOOD_WINDOW < stamp <= now]
            ready_at = recent[-1] + OUTGOING_INTERVAL if recent else now
            if len(recent) >= OUTGOING_MINUTE_LIMIT:
                ready_at = max(ready_at, recent[-OUTGOING_MINUTE_LIMIT] + OUTGOING_MINUTE)
            if mode == "immediate" or ready_at <= now:
                break
            if mode == "try":
                return False
            self.refresh_heartbeat(force=True)
            await _outgoing_sleep(ready_at - now)
        if can_send is not None and not can_send():
            return False
        flood_reason = ""
        if len(recent) >= OUTGOING_FLOOD_LIMIT:
            flood_reason = tr("flood_ten", count=OUTGOING_FLOOD_LIMIT)
        elif (len(recent) >= OUTGOING_SUSTAINED_LIMIT
                and recent[-OUTGOING_SUSTAINED_LIMIT] > now - OUTGOING_SUSTAINED_WINDOW):
            flood_reason = tr("flood_three", count=OUTGOING_SUSTAINED_LIMIT)
        self.state.set_setting("outgoing_times", json.dumps([*recent, now]))
        if flood_reason:
            self.state.set_setting("delivery_paused", "1")
            try:
                await bot.send_message(chat_id=self.state.owner_chat(), text=(
                    tr("flood_paused", reason=flood_reason)))
            except TelegramError:
                logger.warning("Delivery pause warning outcome unknown", exc_info=True)
            return False
        if session_id and mode != "immediate":
            self.pass_sends[session_id] += 1
        return True

    async def _send_background_message(
        self, bot: Any, *, _session_id: str = "", _mode: OutgoingMode = "paced", **kwargs: Any,
    ) -> Any:
        if not await self._reserve_outgoing(bot, session_id=_session_id, mode=_mode):
            raise DeliveryPaused("Background delivery deferred")
        return await self._session_send(bot, _session_id, bot.send_message, **kwargs)

    def _record_session_message(self, session_id, sent, *, thread_id=None):
        message_id = sent.get("message_id") if isinstance(sent, dict) else getattr(sent, "message_id", None)
        result_thread = getattr(sent, "message_thread_id", None)
        if type(result_thread) is int:
            thread_id = result_thread
        if session_id and MessageLedger._positive_id(message_id) is not None:
            self.work_cards.record_bot_message(session_id, thread_id=thread_id)
        return sent

    async def _session_send(self, bot, session_id, send, *, chat_id, heading="", text_limit=4096,
                            general=False, journaled=False, **kwargs):
        """Address a fresh message. Edits/deletes already address a chat-wide message ID."""
        async def send_to(**payload):
            sent = await send(chat_id=chat_id, **payload)
            return self._record_session_message(
                session_id, sent, thread_id=payload.get("message_thread_id"),
            )

        if not session_id or not self.topics.enabled or general:
            return await send_to(**kwargs)
        title = self._session_title(session_id)
        row = self.state.topic(chat_id, session_id)
        live = session_id in (self.live_owners or {})
        if not live and not self.registry_available and (not row or row["status"] != "open"):
            # Startup receipt recovery may run before the first registry poll.
            # Require positive liveness before creating or reopening a topic.
            try:
                live = (await self.starling.inspect(session_id)).get("active") is True
            except (StarlingError, OSError, ValueError, AttributeError):
                live = False
        if not live:
            thread = row["thread_id"] if row and row["status"] in {"open", "closing", "closed"} else None
        else:
            if (not row or row["status"] in {"rejected", "ended"}) and await self._adopt_topic(chat_id, session_id):
                row = self.state.topic(chat_id, session_id)
            if row and row["status"] in {"closed", "closing"}:
                await self.topics.sync(bot, chat_id, session_id, active=True, title=title)
            if (row and row["status"] in {"open", "closing", "closed", "pending"}) or self._topic_wanted(session_id, row):
                thread = await self.topics.thread_for(bot, chat_id, session_id, title)
            else:
                # Service sessions the owner never talked to stay in General.
                thread = None
        field = "caption" if "caption" in kwargs else "text" if "text" in kwargs else None
        if thread is not None:
            threaded = dict(kwargs)
            if heading and field:
                threaded[field] = threaded[field].removeprefix(heading)
            try:
                return await send_to(message_thread_id=thread, **threaded)
            except (BadRequest, Forbidden) as exc:
                if not is_topic_rejection(exc):
                    raise
                self.topics.send_failed(chat_id, thread, exc)
        # A reply to a topic message can implicitly target its original thread.
        kwargs.pop("reply_to_message_id", None)
        kwargs.pop("allow_sending_without_reply", None)
        if field and not (heading and kwargs[field].startswith(heading)):
            label = redact(title[:128])
            formatted = html.escape(label) if kwargs.get("parse_mode") == "HTML" else label
            fallback = tr("session_claude_heading", title=formatted, message=kwargs[field])
            limit = 1024 if field == "caption" else text_limit
            if len(fallback) <= limit:
                kwargs[field] = fallback
            elif "draft_id" not in kwargs:
                # Keep a full caption or formatted body intact. A separate
                # label is best-effort; the original delivery owns the receipt.
                try:
                    if await self._reserve_outgoing(bot, session_id=session_id):
                        sent = await bot.send_message(chat_id=chat_id, text=tr("session_claude_heading",
                                                      title=label, message="").rstrip())
                        self._record_session_message(session_id, sent)
                except TelegramError:
                    logger.warning("Could not send the session label for an oversized fallback")

        sent = await send_to(**kwargs)
        # The journal stores route and part receipt atomically in delivery_ack.
        # A separate SQLite write here can turn success into a network retry.
        if journaled:
            return sent
        # General-stream fallback replies still need an unambiguous recipient.
        message_id = getattr(sent, "message_id", None)
        if type(message_id) is int:
            self.state.remember_route(message_id, session_id)
        return sent

    def _topic_wanted(self, session_id: str, row: dict | None) -> bool:
        """08.12: a topic only for a conversation the owner takes part in."""
        if row and row["status"] == "deleted":
            # The owner deleted the topic: keep this run of the session in General.
            return False
        # A session the owner opened in a terminal window is one they work in,
        # even if they never write to it from Telegram (08.12: "parser" in
        # matrixbox had no topic). Timer and service sessions are never attached.
        return (session_id == self.state.active_session()
                or self.state.get_setting(f"topic_wanted:{session_id}") == "1"
                or (self.starling_state_root / "attach-owner" / session_id).exists())

    def _resume_payload(self, session_id: str, info: dict[str, Any]) -> dict[str, str] | None:
        claude = info.get("claude") or {}
        resume_uuid = str(claude.get("sessionId") or "") if isinstance(claude, dict) else ""
        resume_uuid = resume_uuid or (self.state.get_setting(f"claude_uuid:{session_id}") or "")
        source = str(info.get("workdir") or info.get("source") or "")
        if not (UUID_RE.fullmatch(resume_uuid) and source):
            return None
        return {"project": str(info.get("project") or Path(source).name), "path": source, "uuid": resume_uuid}

    @staticmethod
    def _ended_summary(title: str, info: dict[str, Any], transcript: Path | None) -> str:
        """Runs in a worker thread: no database access here."""
        duration = ""
        try:
            started = datetime.fromisoformat(str(info.get("created") or "")).timestamp()
            minutes = max(1, int((time.time() - started) // 60))
            duration = (tr("duration_minutes", count=minutes) if minutes < 60 else
                        tr("duration_hours", count=minutes // 60) if minutes < 48 * 60 else
                        tr("duration_days", count=minutes // 1440))
        except (TypeError, ValueError, OverflowError):
            pass
        lines = [tr("topic_ended_card", title=title, duration=duration)]
        if transcript is not None:
            entries = conversation_page(transcript, page=0, page_size=20).entries
            asked = next((e.text for e in reversed(entries) if e.role == "user"), "")
            answer = next((e.text for e in reversed(entries) if e.role != "user"), "")

            def line(text: str) -> str:
                text = " ".join(text.split())
                return text if len(text) <= 180 else text[:179].rstrip() + "…"
            if asked:
                lines.append(tr("topic_ended_asked", text=line(asked)))
            if answer:
                lines.append(tr("topic_ended_result", text=line(answer)))
        return redact("\n".join(lines))

    async def _topic_farewell(self, bot: Any, chat_id: int, session_id: str, row: dict | None, *,
                              interrupted: bool, claim: Any = None) -> None:
        """The trace a finished topic leaves: a notice in it or a card in General."""
        try:
            info = await self.starling.inspect(session_id)
        except (StarlingError, OSError, ValueError):
            info = {}
        group_id = f"ended:{session_id}:{uuid.uuid4().hex}"
        buttons: list[InlineKeyboardButton] = []
        resume = self._resume_payload(session_id, info) if info else None
        if resume is not None:
            token = self.state.create_action("resume", resume, group_id=group_id)
            buttons.append(InlineKeyboardButton(tr("topic_continue"), callback_data=f"action:{token}"))
        if interrupted:
            token = self.state.create_action("topic_dismiss", {"session_id": session_id}, group_id=group_id)
            buttons.append(InlineKeyboardButton(tr("topic_dismiss"), callback_data=f"action:{token}"))
            thread_id = row["thread_id"] if row else None
            sent = await bot.send_message(chat_id=chat_id, message_thread_id=thread_id,
                                          text=tr("topic_interrupted_notice"),
                                          reply_markup=InlineKeyboardMarkup([buttons]))
            self._record_session_message(session_id, sent, thread_id=thread_id)
            return
        token = self.state.create_action("history", {"session_id": session_id, "page": 0, "full": False},
                                         group_id=group_id)
        buttons.append(InlineKeyboardButton(tr("topic_history"), callback_data=f"action:{token}"))
        title = (row or {}).get("name") or self._session_title(session_id)
        transcript = self._transcript_for_info(info) if info else None
        text = await asyncio.to_thread(self._ended_summary, str(title), info, transcript)
        if claim is not None:
            claim()
        sent = await bot.send_message(chat_id=chat_id, text=text,
                                      reply_markup=InlineKeyboardMarkup([buttons]))
        self._record_session_message(session_id, sent)
        message_id = getattr(sent, "message_id", None)
        if type(message_id) is int:
            self.state.remember_route(message_id, session_id)
        self.state.clear_setting(f"topic_wanted:{session_id}")

    def _source(self, session_id: str, timestamp: float = 0.0, *,
                transcript: str = "", claude_id: str = "") -> dict:
        row = (self.live_owners or {}).get(session_id, {}).get("claude") or {}
        cursor = self.state.live_cursor(session_id) or self.state.cursor(session_id) or {}
        path = transcript or str(row.get("transcript") or cursor.get("transcript_path") or "")
        return {"transcript_path": str(Path(path).resolve()) if path else "",
                "claude_session_id": claude_id or str(row.get("sessionId") or cursor.get("claude_session_id") or ""),
                "timestamp": timestamp}

    def _source_allowed(self, session_id: str, source: dict) -> bool:
        path = source.get("transcript_path") or ""
        claude_id = source.get("claude_session_id") or ""
        if source.get("origin") == "display" and (
            self.state.get_setting("display_recovery") != "on"
            or source.get("turn_stop", 0) <= float(self.state.get_setting("display_discard_before"))
        ):
            return False
        current = self._source(session_id)
        if path and current["transcript_path"] and path != current["transcript_path"]:
            return False
        # Admission transfers ownership to the durable queue on this path.
        # A new Claude UUID or baseline cannot revoke an unacknowledged item.
        if source.get("admitted"):
            return True
        if claude_id and current["claude_session_id"] and claude_id != current["claude_session_id"]:
            return False
        return self._source_timestamp_allowed(session_id, source)

    def _source_timestamp_allowed(self, session_id: str, source: dict) -> bool:
        """Validate freshness before transferring a parsed record to the queue."""
        path = source.get("transcript_path") or ""
        claude_id = source.get("claude_session_id") or ""
        stamp = source.get("timestamp") or 0
        if not isinstance(stamp, (int, float)) or not math.isfinite(stamp):
            return False
        if source.get("origin") == "transcript" and stamp > time.time() + 120:
            logger.warning("Ignoring future transcript timestamp %s for %s", stamp, session_id)
            return False
        if not stamp and not source.get("timestamp_required"):
            if source.get("origin") != "transcript":
                return True
            # A bounded legacy baseline cannot know identities from an omitted
            # untimed prefix. Only timestamped or already admitted rows can
            # prove freshness in that generation; appended copies cannot.
            unknown_prefix = self.state.get_setting(
                self._baseline_key(session_id, path, claude_id) + ":unknown_prefix")
            return bool(source.get("new_bytes", False) and unknown_prefix != "1")
        closed = float(self.state.get_setting(self._baseline_key(session_id, path, claude_id) + ":closed_time") or 0)
        if closed and stamp <= closed:
            return False
        floor = self.state.transcript_watermark(session_id, path, claude_id)
        identity = str(source.get("record_id") or "")
        return stamp > floor or (stamp == floor and bool(identity)
            and not self.state.watermark_identity_seen(path, claude_id, stamp, identity)
            and not self.state.record_seen(session_id, identity))

    @staticmethod
    def _baseline_key(session_id: str, path: str, claude_id: str) -> str:
        return "transcript_baseline:" + hashlib.sha256(
            json.dumps([session_id, str(Path(path).resolve()), claude_id]).encode()).hexdigest()

    def _record_source(self, session_id: str, record: AssistantRecord, path: str, claude_id: str) -> dict:
        claude_id = record.claude_session_id or claude_id
        source = self._source(session_id, record.created_at, transcript=path, claude_id=claude_id)
        baseline = int(self.state.get_setting(self._baseline_key(session_id, path, claude_id)) or 0)
        source.update(origin="transcript", record_id=record.record_id,
                      timestamp_required=record.timestamp_present,
                      new_bytes=record.start_offset >= baseline,
                      settled_timestamp=record.created_at,
                      row_text_hash=record.row_text_hash, prompt_end=record.prompt_end,
                      start_offset=record.start_offset)
        if record.text:
            source.update(reply_digest=record.normalized_row_hash or text_digest(record.text),
                          reply_normalized=normalize_reply(redact(record.text)))
        return source

    def _record_result_allowed(self, session_id: str, record: AssistantRecord, source: dict) -> bool:
        if not record.result_timestamp_present:
            return True
        # Confirmation may share its origin's timestamp, but cannot predate it.
        if record.timestamp_present and record.result_created_at < record.created_at:
            return False
        return self._source_allowed(session_id, dict(source, timestamp=record.result_created_at,
            timestamp_required=True, record_id=record.result_record_id or record.record_id + ":result"))

    def _enqueue_delivery(self, session_id: str, source_key: str, payload: dict,
                          *, source: dict | None = None) -> str:
        # Every automatic answer/file crosses this single timestamp boundary.
        source = source or self._source(session_id)
        if not self._source_allowed(session_id, source):
            return ""
        payload["source"] = dict(source, admitted=True)
        return self.state.enqueue_delivery(session_id, source_key, payload)

    def _retire_stale_deliveries(self, session_id: str) -> None:
        for item in self.state.deliveries(session_id):
            source = item["payload"].get("source")
            if source is not None and not self._source_allowed(session_id, source):
                self.state.update_delivery(item["id"], status="cancelled")

    def _settle_watermark(self, session_id: str, source: dict) -> None:
        path, claude_id = source.get("transcript_path") or "", source.get("claude_session_id") or ""
        if not path or not claude_id:
            return
        if source.get("origin") != "transcript" or not source.get("record_id"):
            return
        candidate = float(source.get("timestamp") or 0)
        if not math.isfinite(candidate) or candidate > time.time() + 120:
            if candidate > time.time() + 120:
                logger.warning("Ignoring future transcript watermark %s for %s", candidate, session_id)
            return
        # Earlier unresolved files hold the frontier, but not queued output:
        # queued items have durable admission and remain eligible independently.
        tools = self.state.transcript_pending_tools(session_id, path, claude_id)
        barriers = [value[5] for value in tools.values.values()
                    if value[5] and math.isfinite(value[5]) and value[5] <= time.time() + 120]
        if barriers and candidate > min(barriers):
            candidate = min(barriers)
        identity = source["record_id"] if candidate == float(source.get("timestamp") or 0) else ""
        self.state.advance_transcript_watermark(session_id, path, claude_id, candidate, identity)

    @staticmethod
    def _baseline_record_ids(result: AssistantRecordsRead) -> tuple[str, ...]:
        # A skipped unresolved origin must not be revived by a copied row on
        # the equal-time boundary after replacement or restart.
        return tuple(record.record_id for record in (*result.records, *result.deferred_records)) + tuple(
            value[4] for value in result.pending_tools.values() if value is not None)

    @staticmethod
    def _baseline_window(path: Path, end: int) -> AssistantRecordsRead:
        now = time.time()
        cutoff = now - 600
        begin, uncertain = (transcript_recovery_window(path, cutoff, now, end)
                            if end > BASELINE_IDENTITY_WINDOW else (0, False))
        # Keep exact identities for a fixed-size suffix independently of the
        # timestamp recovery window. Omitting any prefix forbids untimed replay.
        begin = min(begin, bounded_tail_start(path, end, window=BASELINE_IDENTITY_WINDOW))
        result = read_assistant_records(path, begin, {}, pending_tools={}, end_offset=end)
        return replace(result, baseline_floor=(now if uncertain else cutoff) if begin else 0.0,
                       baseline_uncertain=uncertain, baseline_prefix_skipped=bool(begin))

    @staticmethod
    def _baseline_time(path: Path, end: int) -> float:
        baseline = Bridge._baseline_window(path, end)
        return max(baseline.observed_timestamp, baseline.baseline_floor)

    async def _baseline_session(self, info: dict[str, Any]) -> None:
        sid = str(info["id"])
        claude = info.get("claude") or {}
        transcript = str(claude.get("transcript") or "")
        claude_id = str(claude.get("sessionId") or "")
        snapshot = self.owner_transcript_paths.get(sid)
        identity = (snapshot[2], claude_id) if snapshot and snapshot[:2] == (transcript, claude_id) else None
        now = time.time()
        if identity is not None and self.observed_transcripts.get(sid) == identity:
            # Ownership resolved this identity once for the current poll. The
            # actual readers still validate the path immediately before use.
            if now - self.baseline_heartbeat.get(sid, 0) >= 60:
                self.state.set_setting(f"last_active_seen:{sid}", json.dumps({"identity": identity, "at": now}))
                self.baseline_heartbeat[sid] = now
            return
        if not transcript or not claude_id or not self._safe_transcript(Path(transcript)):
            return
        identity = (str(Path(transcript).resolve()), claude_id)
        identity_changed = self.observed_transcripts.get(sid) != identity
        if identity_changed:
            path = Path(transcript)
            generation = self.state.transcript_generation(sid, transcript, claude_id)
            previous = json.loads(self.state.get_setting(f"last_active_seen:{sid}") or "{}")
            previous_identity = previous.get("identity") or ["", ""]
            same = bool(previous_identity[0]) and (str(Path(previous_identity[0]).resolve()), previous_identity[1]) == identity
            same = same and float(self.state.get_setting(f"last_inactive:{sid}") or 0) < float(previous.get("at", 0))
            initialized = self.state.has_transcript_watermark(transcript, claude_id)
            # Upgrade existing source-bound queues before a replacement baseline
            # can pass their timestamps. Their original admission is durable.
            for item in self.state.deliveries(sid):
                source = item["payload"].get("source") or {}
                if (source.get("transcript_path") == identity[0]
                        and source.get("claude_session_id") == claude_id
                        and not source.get("admitted")):
                    source["admitted"] = True
                    if item["source_key"].startswith("record:"):
                        source.update(origin="transcript", record_id=item["source_key"][7:])
                    item["payload"]["source"] = source
                    self.state.update_delivery(item["id"], payload=item["payload"])
            try:
                size = path.stat().st_size
                legacy = [item for item in self.state.deliveries(sid) if "source" not in item["payload"]]
                legacy_sources = {}
                if legacy:
                    parsed = await asyncio.to_thread(read_assistant_records, path,
                        await asyncio.to_thread(recent_recovery_start, path, now - 600, now, size), {}, pending_tools={})
                    legacy_cursor = self.state.cursor(sid) or {}
                    for item in legacy:
                        matches = []
                        for record in parsed.records:
                            exact = item["source_key"] in {"record:" + record.record_id, "stopped-final:" + record.record_id}
                            text = "\n".join(str(part.get("text") or "") for part in item["payload"].get("parts", []))
                            expected_text_key = "text:" + hashlib.sha256(
                                json.dumps([legacy_cursor, record.text], sort_keys=True).encode()).hexdigest()
                            matched_text = bool(record.text and item["source_key"] == expected_text_key
                                and record.start_offset >= int(legacy_cursor.get("byte_offset") or 0)
                                and redact(record.text).strip() in text)
                            matched_file = any(item["source_key"] == "file:" + str(uuid.uuid5(uuid.NAMESPACE_URL,
                                f"{FILE_NAMESPACE}:{sid}:{attachment.tool_use_id}:{attachment.index}")) for attachment in record.files)
                            if exact or matched_text or matched_file:
                                matches.append(record)
                        if len(matches) == 1:
                            legacy_sources[item["id"]] = matches[0]
                        elif not matches and item["source_key"].startswith("file:"):
                            # Standalone outbox files have no transcript tool row.
                            # Their original local manifest owns the source timestamp.
                            manifest_path = Path(str(item["payload"].get("event_path") or ""))
                            try:
                                if not manifest_path.resolve().is_relative_to((self.config.outbox_dir / "pending").resolve()):
                                    continue
                                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                                stamp = float(manifest.get("created_at") or 0)
                                if (manifest.get("id") != item["payload"].get("event_id")
                                        or manifest.get("session_id") != sid or not math.isfinite(stamp)):
                                    continue
                                source_cursor = self.state.live_cursor(sid) or legacy_cursor
                                if (source_cursor.get("claude_session_id") != claude_id
                                        or not source_cursor.get("transcript_path")
                                        or Path(str(source_cursor["transcript_path"])).resolve() != path.resolve()):
                                    continue
                                legacy_sources[item["id"]] = AssistantRecord("", (),
                                    int(source_cursor.get("byte_offset") or size), size,
                                    created_at=stamp, timestamp_present=True)
                            except (OSError, ValueError, TypeError):
                                continue
                offset = int((generation or {}).get("scan_offset") or (generation or {}).get("byte_offset") or 0)
                valid = bool(generation and offset <= size and transcript_fingerprint_matches(
                    str(generation.get("fingerprint") or ""), transcript_fingerprint(path, offset)))
                live_cursor = self.state.live_cursor(sid) or {}
                response_cursor = self.state.cursor(sid) or {}
                prior_path = str(live_cursor.get("transcript_path") or "")
                prior_id = str(live_cursor.get("claude_session_id") or "")
                if prior_path and (str(Path(prior_path).resolve()), prior_id) != identity:
                    # Baseline seeding consumes identities and advances time.
                    # Transfer validated output first, while the old frontier
                    # still proves its freshness; unresolved tools can retire.
                    await self._release_deferred_generation(sid, prior_path, prior_id,
                        str(info.get("title") or sid))
                external_offset = int(live_cursor.get("byte_offset") or 0)
                inconsistent = (external_offset > offset or int(response_cursor.get("byte_offset") or 0) > size)
                baseline_key = self._baseline_key(sid, transcript, claude_id)
                expected_key = "expected_transcript:" + sid
                expected_offset = int(response_cursor.get("byte_offset") or 0)
                first_transcript = (
                    (not generation or valid) and response_cursor.get("pending")
                    and response_cursor.get("claude_session_id") == claude_id
                    and response_cursor.get("transcript_path") == transcript
                    and 0 <= expected_offset <= size
                    and self.state.get_setting(expected_key) == baseline_key
                )
                if first_transcript:
                    self.recovery_limits.pop(sid, None)
                if (same or first_transcript) and initialized and valid and not inconsistent:
                    # A restart does not revoke already queued records or tool origins.
                    offset = int(generation["byte_offset"])
                    if not first_transcript and int(generation.get("scan_offset") or offset) < size:
                        self.recovery_limits[sid] = (size, now - 600, now)
                else:
                    cutoff = max(now - 600, float(previous.get("at", now)))
                    # A prompt can create and finish writing its first response before
                    # the first poll sees the file. Keep the pre-send checkpoint.
                    offset = expected_offset if first_transcript else size
                    if same and not initialized and not first_transcript:
                        # One-time upgrade: recover the recent suffix, including tool_use.
                        offset = await asyncio.to_thread(recent_recovery_start, path, cutoff, now, size)
                    # Historical queue ownership is valid only for this exact
                    # source generation and a genuinely recent transcript row.
                    old_cursor = self.state.live_cursor(sid) or self.state.cursor(sid) or {}
                    bound = (str(old_cursor.get("claude_session_id") or "") == claude_id
                        and old_cursor.get("transcript_path")
                        and Path(str(old_cursor["transcript_path"])).resolve() == path.resolve())
                    fresh_origins = [record.start_offset for record in legacy_sources.values()
                                     if bound and now - 600 < record.created_at <= now + 120]
                    if fresh_origins:
                        offset = min(offset, min(fresh_origins))
                    seeded = await asyncio.to_thread(self._baseline_window, path, offset)
                    stamp = max(seeded.observed_timestamp, seeded.baseline_floor)
                    self.state.advance_transcript_watermark(sid, transcript, claude_id, stamp)
                    self.state.set_setting(baseline_key, str(offset if first_transcript else size))
                    if seeded.baseline_floor:
                        self.state.set_setting(baseline_key + ":closed_time", str(seeded.baseline_floor))
                    self.state.set_setting(baseline_key + ":unknown_prefix",
                                           "1" if seeded.baseline_prefix_skipped else "0")
                    self.state.mark_records_seen(sid, self._baseline_record_ids(seeded))
                    self.state.save_transcript_generation(sid, transcript, claude_id, offset,
                        transcript_fingerprint(path, offset), occurrences=seeded.occurrences, reset_occurrences=True,
                        prompt_end=seeded.prompt_end)
                    if not first_transcript:
                        self.state.save_cursor(sid, claude_session_id=claude_id, transcript_path=transcript,
                            byte_offset=offset, last_status=str(claude.get("status") or ""), pending=False)
                    self.state.save_live_cursor(sid, claude_session_id=claude_id,
                        transcript_path=transcript, byte_offset=offset)
                    self._clear_live_coverage(sid)
                    if offset < size and not first_transcript:
                        self.recovery_limits[sid] = (size, cutoff, now)
                prior_path = str(live_cursor.get("transcript_path") or "")
                prior_id = str(live_cursor.get("claude_session_id") or "")
                if prior_path and (str(Path(prior_path).resolve()), prior_id) != identity:
                    prior = self.state.transcript_generation(sid, prior_path, prior_id)
                    if prior:
                        end = int(prior.get("scan_offset") or prior["byte_offset"])
                        self.state.save_transcript_generation(sid, prior_path, prior_id, end,
                            str(prior.get("fingerprint") or ""), occurrences={}, reset_occurrences=True)
                self.observed_transcripts[sid] = identity
                self.outbox_cutovers[sid] = now
                for item in legacy:
                    record = legacy_sources.get(item["id"])
                    if record is None:
                        self.state.update_delivery(item["id"], status="cancelled")
                    else:
                        item["payload"]["source"] = self._record_source(sid, record, transcript, claude_id)
                        if self._source_allowed(sid, item["payload"]["source"]):
                            item["payload"]["source"]["admitted"] = True
                        self.state.update_delivery(item["id"], payload=item["payload"])
                # Repair the tiny receipt/checkpoint crash window from durable receipts.
                floor = self.state.transcript_watermark(sid, *identity)
                for source in await asyncio.to_thread(
                        self.state.unsettled_watermark_sources, sid, *identity, floor, now):
                    self._settle_watermark(sid, source)
                self._retire_stale_deliveries(sid)
            except OSError:
                return
        # Persist liveness at most once per minute; idle polls must not dirty SQLite.
        if identity_changed or now - self.baseline_heartbeat.get(sid, 0) >= 60:
            self.state.set_setting(f"last_active_seen:{sid}", json.dumps({"identity": identity, "at": now}))
            self.baseline_heartbeat[sid] = now
            if identity_changed and first_transcript:
                self.state.set_setting(expected_key, "")

    def _clear_stopped_pending(self, session_id: str, cursor: dict) -> None:
        self.state.save_cursor(session_id,
            claude_session_id=cursor.get("claude_session_id"),
            transcript_path=cursor.get("transcript_path"),
            byte_offset=int(cursor.get("byte_offset", 0)), last_status="stopped", pending=False)
        self._clear_live_coverage(session_id)

    def _stopped_final_allowed(self, item: dict) -> bool:
        return (not self.registry_suspended and item["id"] not in self.unverified_finals
                and self._stopped_final_owned(item))

    def _stopped_final_owned(self, item: dict) -> bool:
        proof = self.stopped_final_deliveries.get(item["id"])
        source = item["payload"].get("source") or {}
        return bool(self.registry_available and proof and item["payload"].get("stopped_final") == proof
                    and proof.get("session_id") == item["session_id"]
                    and proof.get("transcript") and proof["transcript"] == source.get("transcript_path")
                    and proof.get("claude_id") and proof["claude_id"] == source.get("claude_session_id")
                    and proof["transcript"] not in self.active_transcript_claims)

    @staticmethod
    def _read_stopped_final(path: Path, claude_id: str, cursor_offset: int,
                            cutoff: float, now: float) -> tuple | None:
        """Read a bounded final human turn; filename alone is not ownership proof."""
        size = path.stat().st_size
        if not 0 <= cursor_offset < size or path.stem != claude_id:
            return ()
        fingerprint = transcript_fingerprint(path, size)
        with path.open("rb") as source:
            start = max(0, size - 256 * 1024)
            source.seek(start)
            tail = source.read(size - start)
        rows = []
        owned_results = set()
        prompt_end = None
        with io.BytesIO(tail) as stream:
            if start:
                stream.readline()
            while stream.tell() < len(tail):
                begin = start + stream.tell()
                line = stream.readline()
                if not line.endswith(b"\n"):
                    break
                try:
                    event = json.loads(line)
                except (ValueError, UnicodeDecodeError):
                    continue
                if not isinstance(event, dict) or event.get("isSidechain"):
                    continue
                message = event.get("message") or {}
                if not isinstance(message, dict):
                    continue
                content = message.get("content") or ""
                user_prompt = event.get("type") == "user" and (
                    (isinstance(content, str) and bool(content.strip()))
                    or (isinstance(content, list) and any(isinstance(block, dict)
                        and block.get("type") == "text" and str(block.get("text") or "").strip()
                        for block in content)))
                if user_prompt:
                    # A newer foreign or unidentified prompt invalidates every
                    # earlier turn. It cannot authorize a stopped record's final.
                    prompt_end = start + stream.tell() if event.get("sessionId") == claude_id else None
                    rows.clear()
                    owned_results.clear()
                elif event.get("sessionId") == claude_id:
                    if event.get("type") == "assistant":
                        rows.append(begin)
                    elif event.get("type") == "user":
                        owned_results.add(start + stream.tell())
        if prompt_end is None:
            return ()
        begin = max(prompt_end, cursor_offset)
        # The parser's byte bound also handles a file growing during recovery.
        result = read_assistant_records(path, begin, {}, discard_pending=True,
                                        pending_tools={}, end_offset=size)
        if path.stat().st_size != size or transcript_fingerprint(path, size) != fingerprint:
            return None  # Retry a stable snapshot; never bind proof to replaced bytes.
        owned = set(rows)
        return tuple(record for record in result.records
                     if (record.text or record.files) and record.start_offset in owned
                     and (not record.files or record.new_offset in owned_results)
                     and record.new_offset > cursor_offset
                     and cutoff < record.created_at <= now + 120)

    def _stopped_cutoff(self, sid: str, cursor: dict, now: float) -> float:
        previous = json.loads(self.state.get_setting(f"last_active_seen:{sid}") or "{}")
        identity = [str(cursor["transcript_path"]), cursor["claude_session_id"]]
        last_active = float(previous.get("at", 0)) if previous.get("identity") == identity else 0
        return max(now - 600, last_active)

    async def _verify_restored_finals(self, sid: str) -> None:
        # A durable admission survives restart, but a new prompt, another
        # owner or an expired turn must never revive historical output.
        pending = {key for key in self.unverified_finals
                   if self.stopped_final_deliveries[key].get("session_id") == sid}
        if not pending:
            return
        cursor = self.state.cursor(sid) or {}
        path = Path(cursor.get("transcript_path") or "").resolve()
        claude_id = cursor.get("claude_session_id")
        records = ()
        if claude_id and self._safe_transcript(path) and str(path) not in self.active_transcript_claims:
            now = time.time()
            cutoff = self._stopped_cutoff(sid, cursor, now)
            try:
                records = await asyncio.to_thread(self._read_stopped_final, path, claude_id,
                    int(cursor.get("byte_offset", 0)), cutoff, now)
            except OSError:
                return
            if (records is None or not self.registry_available or self.registry_suspended
                    or cursor != self.state.cursor(sid)):
                return
        owned = {(r.record_id, r.start_offset, r.created_at) for r in records}
        for key in pending & self.unverified_finals:
            item = self.state.delivery(key)
            source = item["payload"]["source"]
            if (source["transcript_path"] != str(path) or source["claude_session_id"] != claude_id
                    or (source.get("record_id"), source.get("start_offset"), source.get("timestamp")) not in owned):
                self.state.update_delivery(key, status="cancelled")
                self.stopped_final_deliveries.pop(key)
            self.unverified_finals.discard(key)

    async def _watch_stopped_pending(self, application: Application) -> None:
        if not self.registry_available or self.registry_suspended:
            return
        candidates: dict[str, list[tuple[str, dict]]] = defaultdict(list)
        for sid, cursor in self.state.cursors().items():
            if sid in (self.live_owners or {}) or not cursor.get("pending"):
                continue
            transcript = str(cursor.get("transcript_path") or "")
            if not transcript:
                self._clear_stopped_pending(sid, cursor)
                continue
            candidates[str(Path(transcript).resolve())].append((sid, cursor))
        for transcript, group in candidates.items():
            # Several stopped pending aliases cannot establish which starling record
            # owns this final. Never resolve that ambiguity by registry ordering.
            if transcript in self.active_transcript_claims or len(group) != 1:
                for sid, cursor in group:
                    self._clear_stopped_pending(sid, cursor)
                continue
            sid, cursor = group[0]
            path = Path(transcript)
            claude_id = str(cursor.get("claude_session_id") or "")
            if not claude_id or not self._safe_transcript(path):
                self._clear_stopped_pending(sid, cursor)
                continue
            now = time.time()
            cutoff = self._stopped_cutoff(sid, cursor, now)
            try:
                async with self.session_locks[sid]:
                    records = await asyncio.to_thread(self._read_stopped_final, path, claude_id,
                        int(cursor.get("byte_offset", 0)), cutoff, now)
                    # Ownership may change while the bounded file read runs.
                    if records is None or transcript in self.active_transcript_claims or not self.registry_available:
                        continue
                    records = await asyncio.to_thread(self.state.filter_unseen_records, sid, records)
                    proof = {"session_id": sid, "transcript": transcript, "claude_id": claude_id}
                    for record in records:
                        if self.state.record_seen(sid, record.record_id):
                            continue
                        source = self._record_source(sid, record, transcript, claude_id)
                        if not self._source_allowed(sid, source) or not self._record_result_allowed(sid, record, source):
                            continue
                        if (record.text and not await self._consume_stop_fallback(sid, record, path, claude_id)
                                and not self._display_owns_record(sid, source)):
                            delivery_id = self._enqueue_text(sid, sid, record.text,
                                "stopped-final:" + record.record_id, source=source, stopped_final=proof)
                            self.stopped_final_deliveries[delivery_id] = proof
                        for attachment in record.files:
                            event_id = str(uuid.uuid5(uuid.NAMESPACE_URL,
                                f"{FILE_NAMESPACE}:{sid}:{attachment.tool_use_id}:{attachment.index}"))
                            if self.state.event_delivered(event_id):
                                continue
                            staged = await asyncio.to_thread(self._queue_native_file, sid, event_id, attachment,
                                transcript=path, claude_session_id=claude_id, source=source)
                            if not staged:
                                continue
                            # Only this verified origin/result pair may use the
                            # stopped exception. Never ingest the stopped outbox.
                            event_path = self.config.outbox_dir / "pending" / f"{event_id}.json"
                            manifest = json.loads(event_path.read_text(encoding="utf-8"))
                            filename = Path(str(manifest["filename"])).name
                            caption = str(manifest.get("caption") or filename)
                            if self.state.active_session() != sid:
                                caption = f"{sid}\n{caption}"
                            delivery_id = self._enqueue_delivery(sid, "file:" + event_id, {
                                "stopped_final": proof, "event_id": event_id, "event_path": str(event_path),
                                "parts": [{"kind": "file", "path": str(manifest["path"]), "filename": filename,
                                           "caption": redact(caption), "status": "pending"}],
                            }, source=source)
                            self.stopped_final_deliveries[delivery_id] = proof
                        self.state.mark_record_seen(sid, record.record_id)
                    self._clear_stopped_pending(sid, cursor)
                    logger.info("Stopped final %s: queued %d verified recent records", sid, len(records))
                    await self._drain_deliveries(application, sid)
            except OSError:
                self._clear_stopped_pending(sid, cursor)
                logger.info("Stopped final %s skipped: transcript unavailable", sid)
            except Exception:
                logger.exception("Stopped final recovery deferred for %s", sid)
        # A rate-limited final remains eligible on later passes even though its
        # source pending bit has already been cleared after durable enqueue.
        for sid in dict.fromkeys(proof["session_id"] for proof in self.stopped_final_deliveries.values()):
            await self._drain_deliveries(application, sid)

    SETTLED_CARD_SECONDS = 5

    def _retire_messages(self, chat_id: int, *message_ids: int) -> None:
        """Owner 09.12: a settled card and its answer leave the chat in a few seconds."""
        at = time.time() + self.SETTLED_CARD_SECONDS
        for message_id in message_ids:
            self.state.schedule_message_delete(chat_id, message_id, at)

    def _mark_dismissable(self, update: Update, *notices: Any) -> None:
        """A settled approval card and its notices go away by themselves, or at once on a reaction."""
        chat_id = getattr(getattr(update, "effective_chat", None), "id", None)
        card = getattr(getattr(update, "effective_message", None), "message_id", None)
        ids = [i for i in (card, *(getattr(n, "message_id", None) for n in notices)) if isinstance(i, int)]
        if chat_id is None or not ids:
            return
        group = json.dumps(sorted(set(ids)))
        for message_id in ids:
            self.state.set_setting(f"dismiss:{chat_id}:{message_id}", group)
        self._retire_messages(chat_id, *ids)

    async def on_reaction(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        reaction = getattr(update, "message_reaction", None)
        if reaction is None or not self.allowed(update) or not reaction.new_reaction:
            return
        chat_id = reaction.chat.id
        raw = self.state.get_setting(f"dismiss:{chat_id}:{reaction.message_id}")
        if not raw:
            return  # only settled approval cards; a pending decision keeps its buttons
        try:
            ids = [int(i) for i in json.loads(raw)]
        except (ValueError, TypeError):
            return
        now = time.time()
        for message_id in ids:
            self.state.schedule_message_delete(chat_id, message_id, now)
            self.state.set_setting(f"dismiss:{chat_id}:{message_id}", "")
        await self._delete_expired_messages(context.bot)

    async def _reply_ephemeral(self, update: Update, text: str, *, session_id: str = "", **kwargs: Any) -> Any:
        sent = await self._session_reply(update, session_id, text, **kwargs)
        chat_id = getattr(getattr(update, "effective_chat", None), "id", None) or self.state.owner_chat()
        if sent is not None and chat_id is not None:
            self.state.schedule_message_delete(chat_id, sent.message_id, time.time() + 10)
        return sent

    async def _retire_delivery_notice(self, bot: Any, chat_id: int, message_id: int) -> float:
        """An aged bot message may be editable after Telegram forbids deletion."""
        try:
            await bot.edit_message_text(chat_id=chat_id, message_id=message_id,
                text=tr("stale_delivery_notice"), reply_markup=None)
        except (BadRequest, Forbidden) as exc:
            # No polling can recover missing edit rights or a deleted message.
            if "message is not modified" not in str(exc).lower():
                logger.warning("Legacy delivery notice could not be retired: %s", type(exc).__name__)
        except TelegramError as exc:
            key = f"legacy_signal_cleanup:{chat_id}:{message_id}"
            attempts = int(self.state.get_setting(key) or 0) + 1
            self.state.set_setting(key, str(attempts))
            delay = min(300.0, 30.0 * 2 ** min(attempts - 1, 4))
            if isinstance(exc, RetryAfter):
                value = exc.retry_after
                delay = max(delay, value.total_seconds() if hasattr(value, "total_seconds") else float(value))
            return delay
        self.state.forget_message_delete(chat_id, message_id)
        return 0

    async def _delete_expired_messages(self, bot: Any, *, now: float | None = None) -> None:
        async with self.message_delete_lock:
            for item in self.state.pending_message_deletes(now=now):
                try:
                    await bot.delete_message(chat_id=item["chat_id"], message_id=item["message_id"])
                except RetryAfter as exc:
                    delay = exc.retry_after.total_seconds() if hasattr(exc.retry_after, "total_seconds") else float(exc.retry_after)
                    self.state.schedule_message_delete(item["chat_id"], item["message_id"], time.time() + max(delay, 1))
                    break
                except BadRequest as exc:
                    undeletable = any(reason in str(exc).lower() for reason in ("message can't be deleted", "message cannot be deleted"))
                    if undeletable and self.state.get_setting(f"legacy_signal_cleanup:{item['chat_id']}:{item['message_id']}"):
                        delay = await self._retire_delivery_notice(bot, item["chat_id"], item["message_id"])
                        if delay:
                            self.state.schedule_message_delete(item["chat_id"], item["message_id"], time.time() + delay)
                            continue
                    if not any(reason in str(exc).lower() for reason in (
                        "message to delete not found", "message can't be deleted", "message cannot be deleted",
                    )):
                        self.state.schedule_message_delete(item["chat_id"], item["message_id"], time.time() + 30)
                        logger.warning("Service message deletion deferred: %s", exc)
                        continue
                except Forbidden:
                    logger.warning("Service message deletion forbidden", exc_info=True)
                except Exception:
                    self.state.schedule_message_delete(item["chat_id"], item["message_id"], time.time() + 30)
                    logger.warning("Service message deletion deferred", exc_info=True)
                    continue
                self.state.forget_message_delete(item["chat_id"], item["message_id"])

    async def _set_delivery_reaction(self, bot: Any, chat_id: int, message_id: int, emoji: str) -> bool:
        try:
            await bot.set_message_reaction(chat_id=chat_id, message_id=message_id, reaction=emoji if emoji else [])
        except Exception:
            # UI acknowledgement must never turn an accepted prompt into a failed send.
            logger.warning("Delivery reaction could not be set", exc_info=True)
            return False
        return True

    async def _delivery_receipt(
        self, update: Update, session_id: str, title: str, *, queued: bool = False,
    ) -> None:
        if self.state.closed or self.attachment_stopping:
            return
        message = update.effective_message
        chat_id = getattr(getattr(update, "effective_chat", None), "id", None) or self.state.owner_chat()
        message_id = getattr(message, "message_id", None)
        bot = message.get_bot() if hasattr(message, "get_bot") else None
        item = self.state.attachment_for_message(message_id) if message_id is not None else None
        if item is not None and bot is not None and chat_id is not None:
            self.state.save_attachment_signal(item["id"], chat_id=chat_id)
            await self._sync_delivery_signals(bot)
        elif not queued:
            # A terminal control key has no queue item.
            if bot is not None and chat_id is not None and message_id is not None and not getattr(update, "callback_query", None):
                await self._set_delivery_reaction(bot, chat_id, message_id, "👌")
            topic_session = self._topic_target(update)
            text = delivery_signals("delivered", title).receipt_text
            if topic_session is None:
                sent = await self._reply_general(update, text)
                self._record_session_message(session_id, sent)
                if sent is not None:
                    self.state.remember_route(sent.message_id, session_id)
            elif topic_session != session_id:
                await self._reply_session(update, session_id, text)

    def _remember_queued_signal(self, update: Update) -> None:
        if getattr(update, "callback_query", None):
            return
        chat_id = getattr(getattr(update, "effective_chat", None), "id", None) or self.state.owner_chat()
        message_id = getattr(update.effective_message, "message_id", None)
        item = self.state.attachment_for_message(message_id) if message_id is not None else None
        if item is not None and chat_id is not None:
            self.state.save_attachment_signal(item["id"], chat_id=chat_id)

    async def _sync_delivery_signals(self, bot: Any, *, delivery_id: str | None = None) -> None:
        """Reconcile independent reaction/receipt outcomes, with durable backoff."""
        async with self.receipt_lock:
            for item in self.state.delivery_signal_rows(due_only=True, delivery_id=delivery_id):
                signal = delivery_signals(item["status"], item["title"], item.get("last_error") or "",
                                          removed=bool(item["removed"]))
                signature = json.dumps([signal.reaction, signal.receipt_text], ensure_ascii=False)
                chat_id, receipt_id = item["signal_chat_id"], item["receipt_message_id"]
                peer = self.state.attachment_receipt_peer(item)
                # Before the paste is frozen only its first input owns a
                # receipt. Followers keep their reactions, without prematurely
                # sharing a receipt across the next paste's size/FIFO boundary.
                deferred_receipt = bool(peer and peer["id"] != item["id"] and not item["delivery_id"])
                if peer and item["delivery_id"]:
                    receipt_id = peer["receipt_message_id"]
                outcomes = {}
                retry_delay = 0.0
                reaction_done = item["signal_reaction_terminal"] or item["signal_reaction"] == signal.reaction
                receipt_state = peer if peer and item["delivery_id"] else item
                if peer and item["delivery_id"]:
                    # A failed receipt creation on this input does not make
                    # another batch's existing, editable shared receipt final.
                    outcomes["signal_receipt_terminal"] = receipt_state["signal_receipt_terminal"]
                # A failure card already names the recipient and explains the problem.
                quiet_input = (item["input_in_session_topic"] and receipt_id is None
                               and not item["removed"] and (signal.needs_card or
                               item["status"] in {"pending", "inserting", "delivered"}))
                receipt_done = quiet_input or deferred_receipt or receipt_state["signal_receipt_terminal"] or (
                    receipt_state["signal_receipt"] == signal.receipt_text
                    and (receipt_id is not None or item["signal_legacy_quiet"]))
                if peer and item["delivery_id"] and receipt_done:
                    outcomes["signal_receipt"] = receipt_state["signal_receipt"]
                    outcomes["signal_receipt_terminal"] = receipt_state["signal_receipt_terminal"]
                attempts = item["signal_attempts"] + 1

                def retry(exc: Exception) -> None:
                    nonlocal retry_delay
                    delay = min(300.0, 2.0 ** min(attempts - 1, 9))
                    if isinstance(exc, RetryAfter):
                        value = exc.retry_after
                        delay = max(delay, value.total_seconds() if hasattr(value, "total_seconds") else float(value))
                    retry_delay = max(retry_delay, delay)
                    logger.warning("Delivery signal deferred: %s", type(exc).__name__)

                if not reaction_done:
                    try:
                        await bot.set_message_reaction(chat_id=chat_id, message_id=item["telegram_message_id"],
                                                       reaction=signal.reaction if signal.reaction else [])
                    except (BadRequest, Forbidden) as exc:
                        # These requests cannot become valid by polling them.
                        logger.warning("Delivery reaction permanently refused: %s", type(exc).__name__)
                        outcomes["signal_reaction_terminal"] = 1
                        reaction_done = True
                    except Exception as exc:
                        retry(exc)
                    else:
                        outcomes["signal_reaction"] = signal.reaction
                        reaction_done = True
                peer_retry = (peer["signal_next_at"] - time.time()
                              if peer and peer["id"] != item["id"] else 0)
                if not receipt_done and peer_retry > 0:
                    # A single failed edit belongs to the shared receipt, not
                    # to every source message. Do not retry N times this pass.
                    retry_delay = max(retry_delay, peer_retry)
                elif not receipt_done:
                    try:
                        if receipt_id is not None:
                            await bot.edit_message_text(chat_id=chat_id, message_id=receipt_id, text=signal.receipt_text)
                        elif not item["signal_legacy_quiet"]:
                            general = (not item["input_in_session_topic"] and not item["removed"]
                                       and item["status"] in {"pending", "inserting", "delivered"})
                            sent = await self._session_send(
                                bot, item["session_id"], bot.send_message, chat_id=chat_id,
                                text=signal.receipt_text, general=general,
                                reply_to_message_id=item["telegram_message_id"], allow_sending_without_reply=True,
                            )
                            receipt_id = sent.message_id
                        # Legacy rows with no known receipt never broadcast history.
                    except (BadRequest, Forbidden) as exc:
                        if isinstance(exc, BadRequest) and "message is not modified" in str(exc).lower():
                            outcomes["signal_receipt"] = signal.receipt_text
                        else:
                            outcomes["signal_receipt_terminal"] = 1
                        receipt_done = True
                    except Exception as exc:
                        retry(exc)
                    else:
                        outcomes["signal_receipt"] = signal.receipt_text
                        receipt_done = True
                    shared = {key: value for key, value in outcomes.items()
                              if key in {"signal_receipt", "signal_receipt_terminal"}}
                    if receipt_id is not None and shared:
                        self.state.save_shared_attachment_receipt(chat_id, receipt_id, **shared)
                if receipt_id is not None:
                    self.state.remember_route(receipt_id, item["session_id"])
                done = reaction_done and receipt_done
                self.state.save_attachment_signal(item["id"], receipt_message_id=receipt_id,
                    signal_signature=signature if done else None, expected_revision=item["signal_revision"],
                    signal_dirty=int(not done), signal_next_at=time.time() + retry_delay,
                    signal_attempts=0 if done else attempts, **outcomes)

    async def _compact_message(
        self, bot: Any, session_id: str, title: str, before: int | None,
        *, after: int | None = None, completed: bool = False, automatic: bool = False,
        request_started_at: float | None = None, event_id: str | None = None,
        event_created_at: float | None = None,
    ) -> None:
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        async with self.compact_message_locks[session_id]:
            key = f"compact_message:{session_id}"
            record = json.loads(self.state.get_setting(key) or "{}")
            if record.get("delivery_status") in {"sending", "unknown"}:
                started = float(record.get("updated_at", 0))
                new_request = request_started_at is not None and request_started_at > started
                new_pre = (not completed and event_id and record.get("pre_event_id") != event_id
                           and event_created_at is not None and event_created_at > started)
                if new_request or new_pre:
                    record = {}
                else:
                    record["delivery_status"] = "unknown"
                    self.state.set_setting(key, json.dumps(record))
                    return
            if (request_started_at is not None and record.get("completed")
                    and float(record.get("updated_at", 0)) >= request_started_at):
                return
            event_key = "post_event_id" if completed else "pre_event_id"
            if event_id and record.get(event_key) == event_id and record.get("delivery_status") != "pending":
                return
            if (not completed and event_created_at is not None and record.get("completed")
                    and event_created_at <= float(record.get("post_created_at", 0))):
                return
            label = tr("compact_auto") if automatic else tr("compact_manual")
            before_text = f"{before}%" if before is not None else "?"
            after_text = f"{after}%" if after is not None else "?"
            text = (tr("compact_finished", label=label, before=before_text, after=after_text) if completed else
                    tr("compact_progress", label=label, percentage=f" {before}%" if before is not None else ""))
            if self.state.active_session() != session_id:
                text = tr("session_claude_heading", title=title, message=text)
            text = redact(text)
            if not event_id and completed and record.get("completed") and record.get("text") == text:
                return
            old_id = record.get("message_id") if not record.get("completed") else None
            if old_id:
                if record.get("text") == text:
                    return
                try:
                    edit_text = text
                    if record.get("in_topic"):
                        edit_text = text.removeprefix(tr("session_claude_heading", title=title, message=""))
                    await bot.edit_message_text(chat_id=chat_id, message_id=old_id, text=edit_text)
                except BadRequest as exc:
                    if "message is not modified" not in str(exc).lower():
                        if "message to edit not found" in str(exc).lower():
                            old_id = None
                        else:
                            raise
                except TelegramError:
                    # Editing the same message is idempotent; retry the edit,
                    # never create another card after an ambiguous edit result.
                    raise
                else:
                    old_id = record["message_id"]
            if not old_id:
                if request_started_at is None and not await self._reserve_outgoing(bot, session_id=session_id):
                    raise DeliveryPaused("Compaction card deferred")
                record.update(delivery_status="sending", text=text, updated_at=time.time())
                if event_id:
                    record[event_key] = event_id
                self.state.set_setting(key, json.dumps(record))
                try:
                    sent = await self._session_send(bot, session_id, bot.send_message, chat_id=chat_id, text=text,
                        heading=tr("session_claude_heading", title=title, message=""))
                except (RetryAfter, BadRequest, Forbidden):
                    record["delivery_status"] = "pending"
                    self.state.set_setting(key, json.dumps(record))
                    raise
                except BaseException:
                    record["delivery_status"] = "unknown"
                    self.state.set_setting(key, json.dumps(record))
                    raise
                old_id = sent.message_id
                record["in_topic"] = isinstance(getattr(sent, "message_thread_id", None), int)
                self.state.remember_route(old_id, session_id)
                if record.get("message_id") and not record.get("completed"):
                    self.state.schedule_message_delete(chat_id, record["message_id"], time.time())
            record.update(message_id=old_id, completed=completed, text=text, updated_at=time.time(), delivery_status="sent")
            if event_id:
                record[event_key] = event_id
            if completed and event_created_at is not None:
                record["post_created_at"] = event_created_at
            self.state.set_setting(key, json.dumps(record))
            await self._delete_expired_messages(bot)

    def allowed(self, update: Update) -> bool:
        user = update.effective_user
        chat = update.effective_chat
        return (
            user is not None
            and user.id == self.config.allowed_user_id
            and chat is not None
            and chat.type == "private"
        )

    def remember_chat(self, update: Update) -> None:
        chat = update.effective_chat
        if chat is not None:
            self.state.set_owner_chat(chat.id)

    def activate_hooks(self) -> None:
        paired = self.config.data_dir / "paired"
        enabled = self.config.data_dir / "enabled"
        paired.touch(mode=0o600, exist_ok=True)
        paired.chmod(0o600)
        # Hooks run outside the bot environment. Publish the language together
        # with a fresh heartbeat so a hook never sees a partially written marker.
        temporary = enabled.with_name(f".enabled-{uuid.uuid4().hex}")
        try:
            with os.fdopen(os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w") as marker:
                marker.write(bot_language())
            temporary.replace(enabled)
        finally:
            temporary.unlink(missing_ok=True)
        (self.config.data_dir / "tmux-only").unlink(missing_ok=True)
        self.last_heartbeat = time.monotonic()

    def muted(self) -> bool:
        return self.state.get_setting("muted") == "1"

    def refresh_heartbeat(self, *, force: bool = False) -> None:
        enabled = self.config.data_dir / "enabled"
        if not enabled.is_file():
            return
        now = time.monotonic()
        if self.hook_watcher is not None and (
                self.hook_watcher.done() or now - self.hook_progress > max(60, self.config.poll_seconds * 2)):
            return
        if force or now - self.last_heartbeat >= 30:
            enabled.touch(mode=0o600, exist_ok=True)
            enabled.chmod(0o600)
            self.last_heartbeat = now

    async def guard(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        # Only a service event authored by our bot can resolve an uncertain
        # create. Owners can create another topic with exactly the same name.
        message = getattr(update, "message", None)
        created = getattr(message, "forum_topic_created", None)
        if created is not None:
            chat = update.effective_chat
            thread_id = getattr(message, "message_thread_id", None) or message.message_id
            if (chat is not None and chat.type == "private"
                    and chat.id == self.config.allowed_user_id
                    and getattr(message.from_user, "id", None) == context.bot.id):
                self.topics.observe_created(chat.id, thread_id, created.name, message.date.timestamp())
                self.state.claim_update(update.update_id)
            elif self.allowed(update):
                self.state.claim_update(update.update_id)
            raise ApplicationHandlerStop
        if any(getattr(message, field, None) is not None for field in (
                "forum_topic_edited", "forum_topic_closed", "forum_topic_reopened",
                "general_forum_topic_hidden", "general_forum_topic_unhidden")):
            if self.allowed(update):
                self.state.claim_update(update.update_id)
            raise ApplicationHandlerStop
        if not self.allowed(update):
            raise ApplicationHandlerStop
        if isinstance(update, Update) and getattr(update, "message_reaction", None) is not None:
            # An owner reaction dismisses a settled approval card; nothing else.
            self.state.claim_update(update.update_id)
            return
        if isinstance(update, Update) and update.message is None and update.callback_query is None:
            # Newly subscribed edits/business/status updates are observation-only.
            # Keep edits from becoming another Claude prompt and satisfy the
            # existing admission contract without changing its queue policy.
            self.state.claim_update(update.update_id)
            raise ApplicationHandlerStop
        message = getattr(update, "effective_message", None)
        # Ordinary messages commit their dedupe claim together with the durable
        # FIFO intent. Claiming in guard would lose them if intake is interrupted.
        # Keep dispatch serial: admission and session switches share one order.
        # Slow work belongs to per-session workers, never to this update loop.
        raw = str(getattr(message, "text", None) or "")
        # Telegram commands start at offset zero. Keep indented paths in
        # the same atomic claim as their queued text in _enqueue_prompt.
        words = raw.split(maxsplit=1) if raw.startswith("/") else []
        command = words[0].split("@", 1)[0] if words else ""
        callback = getattr(update, "callback_query", None)
        topic = self._incoming_topic(update) if message is not None and not callback else None
        if not callback and command not in {"/sessions", "/health", "/help"}:
            if topic is None and getattr(message, "is_topic_message", None) is True:
                if self.state.claim_update(update.update_id):
                    await message.reply_text(tr("session_topic_unknown"),
                                             message_thread_id=message.message_thread_id)
                raise ApplicationHandlerStop
            if topic and topic["status"] in {"closed", "closing"}:
                if self.state.claim_update(update.update_id):
                    try:
                        await message.reply_text(tr("session_topic_closed"),
                                                 message_thread_id=message.message_thread_id)
                    except TelegramError as exc:
                        if not is_topic_rejection(exc):
                            raise
                        # Some clients disallow even the bot's reply after closure.
                        self.topics.send_failed(topic["chat_id"], topic["thread_id"], exc)
                        await self._reply_general(update, f"{topic['name']} · Claude\n{tr('session_topic_closed')}")
                raise ApplicationHandlerStop
        ordinary = (message is not None and not callback
                    and (not command.startswith("/") or command in {"/model", "/effort", "/compact"}))
        if not ordinary and not self.state.claim_update(update.update_id):
            raise ApplicationHandlerStop
        if ordinary and self.state.update_processed(update.update_id):
            raise ApplicationHandlerStop
        if topic:
            self.work_cards.record_owner_message(topic["session_id"])
        elif message is not None and not callback and getattr(message, "is_topic_message", None) is not True:
            self.work_cards.record_owner_message(None, general=True)
        # Refresh in parallel; the delivery worker revalidates ownership before
        # sending. A registry scan must not hold keyboard taps behind prompts.
        if self.registry_refresh_task is None or self.registry_refresh_task.done():
            self.registry_refresh_task = asyncio.create_task(self._refresh_live_owners())
            self.registry_refresh_task.add_done_callback(self._attachment_task_finished)

    async def finalize_update(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        # Safe refusals, keyboard taps and question answers have no queue row.
        # Run only after successful handlers; errors stop dispatch before here.
        if not self.state.update_processed(update.update_id):
            self.state.claim_update(update.update_id)
        message = getattr(update, "message", None)
        if message is not None and self.allowed(update):
            # 18.11 a forwarded message was claimed with no queue row, reply
            # or log line. Record the shape (never the content) of every
            # incoming message and whether it reached the queue.
            try:
                fields = sorted(k for k in message.to_dict()
                                if k not in ("message_id", "date", "chat", "from"))
                extra = sorted((getattr(message, "api_kwargs", None) or {}))
            except Exception:
                fields, extra = ["?"], []
            queued = self.state.attachment_for_message(message.message_id) is not None
            logger.info("ВХОД id=%s upd=%s поля=%s доп=%s в_очереди=%s",
                        message.message_id, update.update_id, fields, extra, queued)

    async def start(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        self.remember_chat(update)
        if self.muted():
            sessions = await self.starling.list_sessions(active_only=True)
            await self._rebase_delivery_cursors(sessions)
            self._discard_muted_queues()
        self.state.set_setting("muted", "0")
        self.activate_hooks()
        await self._reply_general(update,
            tr("welcome", bridge=BRIDGE_NAME)
        )
        await self.sessions(update, None)
        await self._sync_session_keyboard(update.effective_message.get_bot(), force=True)

    async def off(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        if self.state.pending_question() is not None:
            await self._reply_general(update,
                tr("answer_pending_first")
            )
            return
        sessions = await self.starling.list_sessions(active_only=True)
        await self._rebase_delivery_cursors(sessions)
        self.state.set_setting("muted", "1")
        # Keep a narrow heartbeat for AskUserQuestion in an attached tmux.
        # kzc-hook ignores all other events while tmux-only exists.
        self.activate_hooks()
        (self.config.data_dir / "tmux-only").touch(mode=0o600, exist_ok=True)
        (self.config.data_dir / "tmux-only").chmod(0o600)
        self._discard_muted_queues()
        # Removal may reach Telegram even if its HTTP reply is lost. Invalidate
        # the publication before dispatch so /on always restores the keyboard.
        async with self.session_keyboard_lock:
            if not self.state.session_keyboard_enabled():
                await self._reply_general(update, tr("bridge_muted"))
                return
            try:
                keyboard = json.loads(self.state.get_setting("session_keyboard") or "{}")
            except json.JSONDecodeError:
                keyboard = {}
            if not isinstance(keyboard, dict):
                keyboard = {}
            keyboard.update(signature="", delivery="removed")
            self.state.set_setting("session_keyboard", json.dumps(keyboard, ensure_ascii=False))
            await self._reply_general(update,
                tr("bridge_muted"),
                reply_markup=ReplyKeyboardRemove(),
            )

    async def on(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        self.remember_chat(update)
        if not self.muted():
            self.activate_hooks()
            await self._reply_ephemeral(update, tr("bridge_already_on"))
            await self._sync_session_keyboard(update.effective_message.get_bot(), force=True)
            return
        sessions = await self.starling.list_sessions(active_only=True)
        await self._rebase_delivery_cursors(sessions)
        # Drop anything that raced with /off after its first drain. Original
        # workspace files are untouched; only bridge staging copies disappear.
        self._discard_muted_queues()
        self.state.set_setting("muted", "0")
        self.activate_hooks()
        self.active_sessions_cache = sessions
        self.active_sessions_refreshed_at = time.monotonic()
        await self._reply_general(update,
            tr("bridge_on")
        )
        await self._sync_session_keyboard(update.effective_message.get_bot(), force=True)
        selected = self.state.active_session()
        if selected and any(str(item.get("id")) == selected for item in sessions):
            await self._show_history(update, selected, page=0, full=False)

    async def _rebase_delivery_cursors(
        self, sessions: list[dict[str, Any]]
    ) -> None:
        """Move delivery cursors to now so mute/unmute never dumps a backlog."""
        for info in sessions:
            session_id = str(info.get("id") or "")
            claude = info.get("claude") or {}
            claude_session_id = str(claude.get("sessionId") or "")
            transcript = str(claude.get("transcript") or "")
            if not session_id or not claude_session_id or not transcript:
                continue
            path = Path(transcript)
            if not self._safe_transcript(path):
                continue
            async with self.session_locks[session_id]:
                try:
                    result, skipped_ids, _, _, fingerprint, _ = await asyncio.to_thread(
                        self._scan_live_transcript, path, None, {}, {}, None, {}, False,
                        claude_session_id, "idle", discard_pending=True,
                    )
                    offset = result.new_offset
                except OSError:
                    continue
                self.state.save_live_cursor(
                    session_id,
                    claude_session_id=claude_session_id,
                    transcript_path=transcript,
                    byte_offset=offset,
                )
                self.state.save_cursor(
                    session_id,
                    claude_session_id=claude_session_id,
                    transcript_path=transcript,
                    byte_offset=offset,
                    last_status=str(claude.get("status") or ""),
                    pending=False,
                )
                await asyncio.to_thread(self.state.mark_records_seen, session_id, skipped_ids)
                await asyncio.to_thread(
                    self.state.save_transcript_generation,
                    session_id, transcript, claude_session_id, offset, fingerprint,
                    occurrences=result.occurrences, reset_occurrences=True,
                    scan_offset=result.scan_offset, partial_start=result.partial_start,
                    pending_tools=result.pending_tools, deferred_records=result.deferred_records,
                )
                self._clear_live_coverage(session_id)

    def _discard_muted_queues(self) -> None:
        """Discard bridge notifications accumulated around a muted window."""
        self.work_discard_before = time.time()
        self.display_monitor.sessions.clear()
        self.state.set_setting("display_discard_before", str(time.time()))
        for event_path in self.config.events_dir.glob("*.json"):
            event = load_event(event_path)
            event_id = event_path.stem
            if (
                event is not None
                and str(event.get("hook_event_name") or "") == "PreToolUse"
                and event.get("tool_name") == "AskUserQuestion"
            ):
                # The tmux-only watcher must retain and surface this one.
                continue
            if (
                event is not None
                and EVENT_ID_RE.fullmatch(event_id)
                and str(event.get("_bridge_event_id") or "") == event_id
                and str(event.get("hook_event_name") or "")
                in {"PermissionRequest", "PermissionDenied", "Elicitation"}
            ):
                write_decision(self.config.decisions_dir, event_id, "deny")
            event_path.unlink(missing_ok=True)
        # Already accepted into delivery ownership must survive mute, including
        # unknown documents awaiting an explicit retry decision.
        retained_events = set()
        retained_files = set()
        for item in self.state.deliveries():
            payload = item["payload"]
            if payload.get("event_path"):
                retained_events.add(Path(payload["event_path"]))
            for part in payload.get("parts", []):
                if part.get("kind") == "file":
                    retained_files.add(Path(part["path"]).resolve())
        for event_path in (self.config.outbox_dir / "pending").glob("*.json"):
            if event_path not in retained_events:
                event_path.unlink(missing_ok=True)
        for staged in (self.config.outbox_dir / "files").iterdir():
            if (staged.is_file() or staged.is_symlink()) and staged.resolve() not in retained_files:
                staged.unlink(missing_ok=True)

    def _clear_live_coverage(self, session_id: str) -> None:
        self.state.set_setting(f"live_covered:{session_id}", "")

    def _mark_live_coverage(
        self, session_id: str, claude_session_id: str, response_offset: int
    ) -> None:
        self.state.set_setting(
            f"live_covered:{session_id}",
            json.dumps([claude_session_id, response_offset]),
        )

    def _live_covered_pending(
        self, session_id: str, claude_session_id: str, response_offset: int
    ) -> bool:
        return self.state.get_setting(f"live_covered:{session_id}") == json.dumps(
            [claude_session_id, response_offset]
        )

    async def _reply_general(self, update: Update, text: str, **kwargs: Any) -> Any:
        message = update.effective_message
        if isinstance(getattr(message, "message_thread_id", None), int):
            # Message.reply_text inherits its source thread in PTB.
            return await message.get_bot().send_message(
                chat_id=update.effective_chat.id, text=text, **kwargs)
        return await message.reply_text(text, **kwargs)

    async def sessions(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE | None
    ) -> None:
        if not self.allowed(update):
            return
        self.remember_chat(update)
        try:
            show_all = bool(
                context is not None
                and context.args
                and context.args[0].lower() == "all"
            )
            sessions = await self.starling.list_sessions(active_only=not show_all)
            self._cache_live_sessions(sessions)
            if not self._incoming_topic(update):
                self._select_live_session(sessions)
        except Exception:
            logger.exception("Unable to list starling sessions")
            await self._reply_general(update, tr("sessions_unavailable"))
            return
        text, keyboard = self._sessions_view(sessions)
        await self._reply_general(update, text, reply_markup=keyboard)

    def _waiting_for_owner(self, session_id, claude):
        link = self.session_link(session_id)
        if link is not None and link.own_menu:
            return False
        return claude.get("status") == "waiting" or bool(self.state.get_setting(f"waiting_card_id:{session_id}"))

    def _activity_label(self, item: dict[str, Any]) -> tuple[str, str]:
        session_id = str(item.get("id") or "")
        if not item.get("active", True):
            return "⚪", tr("session_stopped")
        claude = item.get("claude") or {}
        turn = self.work_cards.turns.get(session_id)
        if turn and claude.get("sessionId") and turn.generation != claude["sessionId"]:
            turn = None
        agents = self.work_cards.session_agents(session_id, claude.get("sessionId"), turn)
        if self._waiting_for_owner(session_id, claude):
            icon, status = "⏸", tr("session_waiting_owner")
        elif turn and (agents or time.time() - turn.started >= 120):
            icon, status = "⏳", tr("session_long_task")
        elif turn or claude.get("status") == "busy":
            icon, status = "⚙", tr("session_busy")
        else:
            icon, status = "🟢", tr("session_idle")
        if agents:
            status += " · " + ", ".join(redact(str(agent)).split(" · ", 1)[0] for agent in agents[:8])
        return icon, status

    def _sessions_view(
        self, sessions: list[dict[str, Any]]
    ) -> tuple[str, InlineKeyboardMarkup]:
        active_id = self.state.active_session()
        lines = [tr("sessions_heading", bridge=BRIDGE_NAME), ""]
        rows: list[list[InlineKeyboardButton]] = []
        ordered = sorted(
            sessions,
            key=lambda item: (
                not bool(item.get("active")),
                str(item.get("title") or item.get("id")),
            ),
        )
        for item in ordered:
            session_id = str(item.get("id") or "")
            if not session_id:
                continue
            title = str(item.get("title") or session_id)
            self._remember_session_info(item)
            snapshot = self._snapshot_for_info(item)
            percentage = context_percentage(snapshot) if snapshot else None
            context_label = tr("sessions_context", percentage=percentage) if percentage is not None else ""
            icon, status = self._activity_label(item)
            selected = " ✓" if session_id == active_id else ""
            lines.append(tr("session_row", icon=icon, title=title, status=status, context=context_label, selected=selected))
            label = tr("session_button", icon=icon, title=title[:42], selected=selected)
            row = [InlineKeyboardButton(label, callback_data=f"session:{session_id}")]
            if self.topics.enabled:
                link = self.topics.link(self.state.owner_chat(), session_id)
                if link:
                    row.append(InlineKeyboardButton(tr("session_topic_link"), url=link))
            rows.append(row)
        rows.append([InlineKeyboardButton(tr("refresh_sessions"), callback_data="sessions:refresh")])
        return "\n".join(lines), InlineKeyboardMarkup(rows)

    def _cache_live_sessions(self, sessions: list[dict[str, Any]]) -> None:
        live = {
            str(item.get("id") or ""): item
            for item in sessions
            if item.get("active") and item.get("id")
        }
        self.active_sessions_cache = list(live.values())
        for session_id, info in live.items():
            self.state.session_title(session_id, info.get("title"))
        self.active_sessions_refreshed_at = time.monotonic()

    def _pending_text_questions(self) -> list[dict[str, object]]:
        """Questions still answerable under the common text-routing rule."""
        return [item for item in self.state.pending_questions()
                if self._current_question(item) is not None]

    def _session_keyboard_view(
        self, sessions: list[dict[str, Any]]
    ) -> tuple[list[tuple[str, str]], str | None]:
        """Visible, reserved ``[starling:<full id>]`` labels survive history expiry.

        Unlike invisible markers, this identity survives Telegram copying and
        normalization. Exact legacy labels are also recognized as stale actions.
        Ordinary text starting with an arrow remains ordinary text.
        """
        live = {
            str(item["id"]): (" ".join(str(item.get("title") or item["id"]).split()) or str(item["id"]))
            for item in sessions if item.get("active") and item.get("id")
        }
        # Files and slash commands target the selected session. Question
        # answers have a separate route, described in the keyboard notice.
        active_id = self.state.active_session()
        if active_id not in live:
            active_id = None
        # Plain titles; equal titles get the shortest id tail unique among them,
        # independent of the ▶/○ mark so a session keeps its label across switches.
        # Telegram strips trailing spaces from a tapped label, so a cut must too.
        base_names = {sid: title[:40].rstrip() for sid, title in live.items()}
        names = dict(base_names)
        for sid in names:
            twins = [other for other, name in base_names.items() if name == base_names[sid]]
            if len(twins) > 1:
                for tail in (sid[-4:], sid[-8:], sid):
                    if sum(other.endswith(tail) for other in twins) == 1:
                        break
                names[sid] = f"{base_names[sid]} · {tail}"
        buttons = [
            (f"{SESSION_KEY_ACTIVE if sid == active_id else SESSION_KEY_OTHER}{names[sid]}", sid)
            for sid, title in sorted(live.items(), key=lambda pair: (pair[1].casefold(), pair[0]))
        ]
        return buttons, active_id

    async def _sync_session_keyboard(self, bot: Any, *, force: bool = False) -> None:
        """Persist actions before publishing; bound retries and repair stale UI.

        Uncertain publications retain their action identities and are retried
        after a persisted cooldown. Only confirmed sends suppress normal polls.
        Explicit refresh still respects Telegram flood limits.
        """
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        async with self.session_keyboard_lock:
            if self.muted():
                return
            try:
                record = json.loads(self.state.get_setting("session_keyboard") or "{}")
            except json.JSONDecodeError:
                record = {}
            if not isinstance(record, dict):
                record = {}

            def save() -> None:
                self.state.set_setting("session_keyboard", json.dumps(record, ensure_ascii=False))

            def delay(exc: RetryAfter) -> float:
                value = exc.retry_after
                return max(1.0, float(value.total_seconds() if hasattr(value, "total_seconds") else value))

            def flood_wait(seconds: float) -> None:
                record["retry_at"] = time.time() + seconds
                self.session_keyboard_retry_at = time.monotonic() + seconds
                save()

            if (time.monotonic() < self.session_keyboard_retry_at
                    or time.time() < float(record.get("retry_at", 0))):
                return

            cleanup_budget = 8

            async def clean_old_messages() -> bool:
                nonlocal cleanup_budget
                # A bounded queue and retry count avoid permanent deletion debt.
                debt = list(dict.fromkeys(record.get("pending_delete_ids", [])))[-64:]
                attempts = record.get("delete_attempts", {})
                if time.time() < float(record.get("delete_retry_at", 0)):
                    record["pending_delete_ids"] = debt
                    save()
                    return True
                remaining = []
                for index, old_id in enumerate(debt):
                    if cleanup_budget <= 0:
                        remaining.extend(debt[index:])
                        break
                    cleanup_budget -= 1
                    try:
                        await bot.delete_message(chat_id=chat_id, message_id=int(old_id))
                    except RetryAfter as exc:
                        remaining.extend(debt[index:])
                        record["pending_delete_ids"] = remaining
                        record["delete_attempts"] = attempts
                        flood_wait(delay(exc))
                        return False
                    except (BadRequest, Forbidden):
                        # Already gone, too old, or deletion forbidden: terminal.
                        attempts.pop(str(old_id), None)
                    except TelegramError:
                        count = int(attempts.get(str(old_id), 0)) + 1
                        if count < 3:
                            attempts[str(old_id)] = count
                            remaining.append(old_id)
                            record["delete_retry_at"] = time.time() + 30.0
                        else:
                            attempts.pop(str(old_id), None)
                    else:
                        attempts.pop(str(old_id), None)
                record["pending_delete_ids"] = remaining
                record["delete_attempts"] = {
                    key: count for key, count in attempts.items()
                    if key in {str(item) for item in remaining}
                }
                save()
                return True

            if record.get("pending_delete_ids") and not await clean_old_messages():
                return
            # Confirm incomplete snapshots for display only. Never select a
            # replacement recipient, and never overwrite a concurrent selection.
            selected = self.state.active_session()
            if (not self.muted() and selected
                    and selected not in {str(item.get("id")) for item in self.active_sessions_cache}):
                try:
                    confirmed = await self.starling.list_sessions(active_only=True)
                except (StarlingError, OSError, ValueError):
                    pass
                else:
                    if self.state.active_session() == selected:
                        self._cache_live_sessions(confirmed)
            # Selects a recipient when none is set and follows a stopped one
            # into its resumed conversation; when starling confirms the stop and the
            # conversation did not resume, moves to the session the owner used last.
            if not self._pending_text_questions() and not self.muted():
                self._select_live_session(self.active_sessions_cache)
                await self._switch_from_stopped_recipient(self.active_sessions_cache)

            def view() -> tuple[str, str, Any, list[tuple[str, str]], str | None]:
                if not self.state.session_keyboard_enabled():
                    return "disabled", tr("bridge.settings.keyboard_off"), ReplyKeyboardRemove(), [], None
                questions = self._pending_text_questions()
                muted = self.muted()
                buttons, active_id = self._session_keyboard_view(self.active_sessions_cache)
                if muted:
                    buttons, active_id = [], None
                signature = json.dumps(
                    [buttons, active_id, self.state.active_session(), questions, muted, bot_language()],
                    ensure_ascii=False, sort_keys=True,
                )
                titles = {session_id: label[2:] for label, session_id in buttons}
                active_title = titles.get(active_id, "")
                if muted:
                    markup = ReplyKeyboardRemove()
                    text = tr("keyboard_muted")
                elif buttons:
                    markup = ReplyKeyboardMarkup(
                        [[KeyboardButton(label) for label, _ in buttons[index:index + 2]]
                         for index in range(0, len(buttons), 2)],
                        resize_keyboard=True, is_persistent=True,
                        input_field_placeholder=tr("input_placeholder", title=active_title)[:64] if active_title else None,
                    )
                    recipient = (tr("file_recipient", title=active_title) if active_title
                                 else tr("no_file_recipient"))
                    if len(questions) > 1:
                        text = tr("keyboard_many_questions", recipient=recipient)
                    elif questions:
                        text = (
                            tr("keyboard_question", recipient=recipient, session=questions[0].get('session_id'))
                        )
                    elif active_title and self._auto_switched_from(active_id):
                        text = tr("keyboard_auto_switched", title=active_title,
                                  old=self._auto_switched_from(active_id))
                    elif active_title:
                        text = tr("keyboard_sending", title=active_title)
                    elif self.state.active_session():
                        stopped = self.state.active_session()
                        text = (
                            tr("keyboard_stopped", title=self.state.get_setting(f'title:{stopped}') or stopped)
                        )
                    else:
                        text = tr("keyboard_choose")
                else:
                    markup = ReplyKeyboardRemove()
                    if len(questions) > 1:
                        text = tr("keyboard_many_questions", recipient="")
                    elif questions:
                        text = (
                            tr("keyboard_offline_question", session=questions[0].get('session_id'))
                        )
                    else:
                        text = tr("keyboard_no_sessions")
                return signature, text, markup, buttons, active_id

            # Bounded repair loop: /off or a new question can arrive at send's
            # await. Recompute the state afterwards and replace the stale notice.
            for _ in range(3):
                signature, text, markup, buttons, active_id = view()
                if (signature == record.get("prepared_signature") == "disabled"
                        and record.get("delivery") in {"uncertain", "prepared"}):
                    # Removing the keyboard is a single notice. A missing receipt
                    # may mean it was delivered just before a restart.
                    return
                if record.get("delivery") == "prepared" and record.get("prepared_signature") == signature:
                    # A process died during dispatch. Bound the recovery retry
                    # just as for a lost HTTP response.
                    record["delivery"] = "uncertain"
                    flood_wait(30.0)
                    return
                if ((not force or signature == "disabled") and record.get("delivery") == "confirmed"
                        and record.get("signature") == signature):
                    return
                if self.muted() and signature != "disabled" and not record.get("signature"):
                    return
                labels = dict(buttons)
                generations = record.get("generations") or ([record["labels"]] if record.get("labels") else [])
                if not generations or generations[0] != labels:
                    generations = [labels, *generations][:3]
                # Plain labels carry no id: remember every published label so a
                # tap on an expired keyboard is still a stale action, not a prompt.
                retired = list(dict.fromkeys([*record.get("retired", []), *labels]))[-300:]
                # Commit identities before the request may reach Telegram.
                previous = record.copy()
                record.update(labels=labels, generations=generations, retired=retired,
                              prepared_signature=signature, delivery="prepared")
                save()
                try:
                    sent = await self._send_background_message(bot, _mode="immediate",
                        chat_id=chat_id, text=text, reply_markup=markup,
                        disable_notification=True,
                    )
                except DeliveryPaused:
                    record = previous
                    save()
                    return
                except RetryAfter as exc:
                    record["delivery"] = "rejected"
                    flood_wait(delay(exc))
                    return
                except (BadRequest, Forbidden):
                    record["delivery"] = "rejected"
                    flood_wait(30.0)
                    logger.warning("Session keyboard delivery rejected", exc_info=True)
                    return
                except TelegramError:
                    record["delivery"] = "uncertain"
                    flood_wait(30.0)
                    logger.warning("Session keyboard delivery is uncertain", exc_info=True)
                    return
                self.session_keyboard_retry_at = 0.0
                record["retry_at"] = 0.0
                if active_id:
                    self.state.remember_route(sent.message_id, active_id)
                # This message carries the reply keyboard: deleting it removes the
                # keyboard on iOS, so it is never an expiring notice.
                debt = list(record.get("pending_delete_ids", []))
                if record.get("message_id"):
                    debt.append(record["message_id"])
                record.update(signature=signature, message_id=sent.message_id,
                              delivery="confirmed", pending_delete_ids=list(dict.fromkeys(debt))[-64:])
                save()
                if view()[0] != signature:
                    # Correct stale promises before spending the deletion
                    # budget; a cleanup failure must not suppress this repair.
                    continue
                if record["pending_delete_ids"] and not await clean_old_messages():
                    return
                if view()[0] == signature:
                    return
                # A state change during cleanup also needs a truthful notice.

    async def _session_key_pressed(self, update: Update, text: str) -> bool:
        """Reserved button formats never become prompts, even after restart."""
        message = update.effective_message
        # Telegram drops edge spaces of a tapped label; older labels kept them.
        text = text.strip()
        # Reply does not turn a reserved keyboard action into a prompt.
        current_format = re.fullmatch(r"[▶○] [^\n]{1,40} · \[starling:([A-Za-z0-9_.-]+)\]", text)
        legacy_format = re.fullmatch(r"[▶○] [^\n]{1,40} · ([A-Za-z0-9_.-]+)", text)
        try:
            stored = json.loads(self.state.get_setting("session_keyboard") or "{}")
        except json.JSONDecodeError:
            stored = {}
        if not isinstance(stored, dict):
            stored = {}
        generations = [
            {str(label).strip(): sid for label, sid in labels.items()}
            for labels in (stored.get("generations") or [stored.get("labels", {})])
            if isinstance(labels, dict)
        ]
        published = (any(text in labels for labels in generations)
                     or text in {str(label).strip() for label in stored.get("retired", [])})
        if current_format is None and legacy_format is None and not published:
            return False
        matches = {
            labels[text] for labels in generations
            if isinstance(labels, dict) and text in labels
        }
        # Matching recent identity is required for selection. Any expired or
        # unrecognized marker is still an action, with an explicit stale reply.
        if self._topic_target(update):
            now = time.time()
            last_hint = self.state.get_setting("topic_keyboard_hint_at")
            if last_hint is None or now - float(last_hint) >= 600:
                self.state.set_setting("topic_keyboard_hint_at", str(now))
                await message.reply_text(tr("session_topic_keyboard_hint"),
                                         message_thread_id=message.message_thread_id)
            return True
        if len(matches) != 1:
            await self._reply_ephemeral(update, tr("old_session_button"))
            await self._sync_session_keyboard(message.get_bot(), force=True)
            return True
        session_id = matches.pop()
        if self.muted():
            await message.reply_text(tr("bridge_off"))
            return True
        sessions = self.active_sessions_cache
        if not self._pending_text_questions():
            try:
                sessions = await self.starling.list_sessions(active_only=True)
                self._cache_live_sessions(sessions)
            except (StarlingError, OSError, ValueError):
                sessions = self.active_sessions_cache
        replay = False
        async with self.session_locks[session_id]:
            muted = self.muted()
            questions = self._pending_text_questions()
            live = {str(item.get("id")): item for item in sessions if item.get("active")}
            info = live.get(session_id)
            if not muted and not questions and info is not None:
                if self.state.active_session() != session_id:
                    self.state.set_active_session(session_id)
                    self._subscribe_live(info)
                elif time.monotonic() - self.session_replay_at.get(session_id, float("-inf")) >= 3:
                    self.session_replay_at[session_id] = time.monotonic()
                    replay = True
                self._remember_session_info(info)
        if muted:
            await message.reply_text(tr("bridge_off"))
            return True
        if questions:
            if len(questions) > 1:
                text = tr("keyboard_switch_blocked_many")
            else:
                text = (
                    tr("keyboard_switch_blocked", session=questions[0].get('session_id'))
                )
            await message.reply_text(text)
            await self._sync_session_keyboard(message.get_bot(), force=True)
            return True
        if info is None:
            await self._reply_ephemeral(update, tr("keyboard_stale_session"))
            await self._sync_session_keyboard(message.get_bot(), force=True)
            return True
        try:
            await message.delete()
        except TelegramError:
            logger.debug("Keyboard tap stays in the chat", exc_info=True)
        if replay:
            await self._replay_session_answer(message.get_bot(), session_id, info)
        await self._sync_session_keyboard(message.get_bot())
        return True

    async def _replay_session_answer(self, bot: Any, session_id: str, info: dict[str, Any]) -> None:
        path = self._transcript_for_info(info)
        latest_text, timestamp = "", None
        if path is not None:
            try:
                with path.open("rb") as stream:
                    for line in stream:
                        if not line.endswith(b"\n"):
                            break
                        try:
                            event = json.loads(line)
                        except (ValueError, UnicodeDecodeError):
                            continue
                        if not isinstance(event, dict) or event.get("type") != "assistant" or event.get("isSidechain"):
                            continue
                        message = event.get("message") or {}
                        if not isinstance(message, dict):
                            continue
                        content = message.get("content") or []
                        if isinstance(content, str):
                            text = content
                        elif isinstance(content, list):
                            text = "\n\n".join(str(block.get("text") or "") for block in content
                                                 if isinstance(block, dict) and block.get("type") == "text")
                        else:
                            continue
                        if text.strip():
                            latest_text = text.strip()
                            try:
                                timestamp = datetime.fromisoformat(str(event.get("timestamp") or "").replace("Z", "+00:00"))
                                if timestamp.tzinfo is None:
                                    timestamp = timestamp.replace(tzinfo=timezone.utc)
                            except ValueError:
                                timestamp = None
            except OSError:
                logger.warning("Cannot read last session answer", exc_info=True)
        if not latest_text:
            body = tr("session_no_answers")
        else:
            latest_text = redact(latest_text)
            if len(latest_text) > 3500:
                latest_text = tr("history_full", excerpt=latest_text[:3500])
            status = tr("replay_busy") if str((info.get("claude") or {}).get("status")) == "busy" else tr("replay_idle")
            when = timestamp.astimezone(timezone(timedelta(hours=3))).strftime(tr("replay_timestamp")) if timestamp else tr("replay_unknown_time")
            body = tr("replay_latest", status=status, when=when, reply=latest_text)
        await self._send_rich_markdown(bot, self.state.owner_chat(), body, session_id=session_id)

    def _select_live_session(
        self, sessions: list[dict[str, Any]], *, exclude: set[str] | None = None,
    ) -> dict[str, Any] | None:
        """Keep the owner's selection, including when that session stops."""
        live = {
            str(item.get("id") or ""): item for item in sessions
            if item.get("active") and item.get("id")
            and str(item["id"]) not in (exclude or set())
        }
        selected = self.state.active_session()
        if selected:
            info = live.get(selected)
            if info is None:
                info = self._resumed_successor(selected, live)
                if info is not None:
                    # The same Claude conversation continues in a new starling
                    # session (resume): follow it instead of a dead recipient.
                    self.state.set_active_session(str(info["id"]))
            if info is not None:
                self._remember_session_info(info)
            return info
        for session_id in [*self.state.recent_sessions(), *sorted(live, reverse=True)]:
            if session_id in live:
                self.state.set_active_session(session_id)
                self._remember_session_info(live[session_id])
                return live[session_id]
        return None

    def _auto_switched_from(self, active_id: str | None) -> str:
        """Title of the stopped session the bridge moved away from, if it did."""
        try:
            record = json.loads(self.state.get_setting("auto_switch") or "{}")
        except ValueError:
            return ""
        if not active_id or record.get("to") != active_id:
            return ""
        old = str(record.get("from") or "")
        return self.state.get_setting(f"title:{old}") or old

    async def _switch_from_stopped_recipient(
        self, sessions: list[dict[str, Any]], *, exclude: set[str] | None = None,
    ) -> dict[str, Any] | None:
        """The recipient's session stopped: move to the live session the owner used last.

        Only after starling confirms the stop (a partial snapshot must not move the
        owner's messages), and only when the same conversation did not resume
        elsewhere (_select_live_session follows that). Candidates rank by the
        owner's last message to them, then by recent selection.
        """
        selected = self.state.active_session()
        if not selected or self.muted() or self._pending_text_questions():
            return None
        live = {
            str(item.get("id") or ""): item for item in sessions
            if item.get("active") and item.get("id")
            and str(item["id"]) not in (exclude or set()) and str(item["id"]) != selected
        }
        if not live or any(str(item.get("id")) == selected and item.get("active") for item in sessions):
            return None
        if self._resumed_successor(selected, live) is not None:
            return None
        try:
            info = await self.starling.inspect(selected)
        except (StarlingError, OSError, ValueError):
            return None
        if info.get("active") is not False or self.state.active_session() != selected:
            return None
        activity = self.state.owner_activity()
        recent = self.state.recent_sessions()

        def rank(session_id: str) -> tuple[float, int, str]:
            position = recent.index(session_id) if session_id in recent else len(recent)
            return (activity.get(session_id, 0.0), -position, session_id)

        target = max(live, key=rank)
        self.state.set_active_session(target)
        self.state.set_setting("auto_switch", json.dumps({"from": selected, "to": target}))
        self._subscribe_live(live[target])
        self._remember_session_info(live[target])
        logger.info("recipient %s stopped; switched to %s", selected, target)
        return live[target]

    async def _follow_resumed_queue(self, stopped: str) -> str | None:
        """Move a stopped session's queue into the conversation's new session.

        The queue belongs to the Claude conversation, as the recipient does
        (_select_live_session): the same single-successor rule decides both.
        """
        info = self._resumed_successor(stopped, dict(self.live_owners or {}))
        if info is None:
            return None
        successor = str(info["id"])
        first, second = sorted([stopped, successor])
        async with self.question_input_locks[stopped], self.session_locks[first], self.session_locks[second]:
            self.state.reassign_attachments(stopped, successor, title=str(info.get("title") or successor),
                                            follow=True)
        logger.info("Queue of stopped %s follows its conversation into %s", stopped, successor)
        return successor

    def _resumed_successor(self, stopped: str, live: dict[str, dict[str, Any]]) -> dict[str, Any] | None:
        """The single live session that continues the stopped one's transcript."""
        cursor = self.state.cursor(stopped) or {}
        transcript = str(cursor.get("transcript_path") or self.state.get_setting(f"transcript:{stopped}") or "")
        if not transcript:
            return None
        try:
            target = Path(transcript).resolve()
            matches = [info for info in live.values()
                       if (info.get("claude") or {}).get("transcript")
                       and Path(str(info["claude"]["transcript"])).resolve() == target]
        except OSError:
            return None
        return matches[0] if len(matches) == 1 else None

    async def _live_target(
        self, *, exclude: set[str] | None = None, force_refresh: bool = False,
    ) -> str | None:
        now = time.monotonic()
        sessions = self.active_sessions_cache
        if force_refresh or not sessions or now - self.active_sessions_refreshed_at >= 15.0:
            try:
                sessions = await self.starling.list_sessions(active_only=True)
            except (AttributeError, StarlingError, OSError, ValueError):
                return self.state.active_session()
            self._cache_live_sessions(sessions)
        self._select_live_session(sessions, exclude=exclude)
        await self._switch_from_stopped_recipient(sessions, exclude=exclude)
        # _route_prompt verifies liveness and reports the stopped recipient.
        return self.state.active_session()

    @staticmethod
    async def _answer_callback(query: Any, *args: Any, **kwargs: Any) -> None:
        # Telegram's ACK is advisory; an expired query must not lose a decision.
        try:
            await query.answer(*args, **kwargs)
        except Exception:
            logger.debug("Unable to acknowledge callback", exc_info=True)

    def _peek_hook_action(self, token: str) -> tuple[str, dict[str, object]] | None:
        # StateStore's general consume API deletes first. Hook decisions need
        # the opposite order; keep this adapter confined to their existing table.
        row = self.state._db.execute(
            "SELECT action,payload,expires_at FROM action_tokens WHERE token=?",
            (token,),
        ).fetchone()
        if row is None or float(row[2]) < time.time():
            return None
        if row[0] not in {
            "permission", "question_answer", "question_custom", "question_cancel",
            "elicitation_reply", "elicitation_cancel", "attachment_auto_mode_not_now",
        }:
            return None
        payload = json.loads(row[1])
        return (str(row[0]), payload) if isinstance(payload, dict) else None

    def _button_style(self, session_id: str, style: str) -> dict:
        return {"api_kwargs": {"style": style}} if self.state.work_view_enabled() else {}

    def _choice_style(self, label: str) -> str:
        word = label.strip().casefold()
        if word in self.WAITING_REFUSALS:
            return "danger"
        return "success" if word in {"yes", "да", "confirm", "подтвердить"} else "primary"

    async def _edit_choice(self, query: Any, session_id: str, fallback: Any = None,
                           *, text: str | None = None) -> None:
        edit = query.edit_message_reply_markup if text is None else query.edit_message_text
        kwargs = {} if text is None else {"text": text}
        markup = getattr(getattr(query, "message", None), "reply_markup", None)
        data = getattr(query, "data", None)
        if (data and markup and self.state.work_view_enabled()
                and any(b.callback_data == data for row in markup.inline_keyboard for b in row)):
            rows = []
            navigation = []
            for row in markup.inline_keyboard:
                buttons = []
                for button in row:
                    if not str(button.callback_data or "").startswith("action:"):
                        buttons.append(button)
                        navigation.append([button])
                        continue
                    picked = button.callback_data == data
                    fields = {"disabled": {}}
                    style = button.to_dict().get("style")
                    if style:
                        fields["style"] = style
                    buttons.append(InlineKeyboardButton(
                        ("✓ " if picked else "") + button.text, api_kwargs=fields,
                    ))
                rows.append(buttons)
            if not navigation and fallback:
                for row in fallback.inline_keyboard:
                    rows.extend([button] for button in row if button.callback_data == f"capture:{session_id}")
            try:
                await edit(**kwargs, reply_markup=InlineKeyboardMarkup(rows))
                return
            except BadRequest:
                if navigation and fallback is None:
                    fallback = InlineKeyboardMarkup(navigation)
        await edit(**kwargs, reply_markup=fallback)

    async def _hook_callback(self, update: Update, token: str) -> bool:
        # Serialize read/apply/consume across competing buttons and questions.
        async with self.session_locks["hook-callback"]:
            action_data = self._peek_hook_action(token)
            if action_data is None:
                return False
            action, payload = action_data
            await self._answer_callback(update.callback_query)
            result = await self._run_action(update, action, payload)
            if result is not False:
                self.state.consume_action(token)
            edit = getattr(update.callback_query, "edit_message_reply_markup", None)
            if edit is not None:
                try:
                    if result is not False:
                        await self._edit_choice(update.callback_query, str(
                            payload.get("session_id") or payload.get("kzc_id") or ""
                        ))
                    elif action == "attachment_auto_mode_not_now":
                        # Retain the same unconsumed token after a temporary
                        # refusal; the owner can retry without waiting for a poll.
                        message = update.callback_query.message
                        suffix = tr("close_retry")
                        text = str(message.text or "")
                        if not text.endswith(suffix):
                            text = text[:3900] + "\n\n" + suffix
                        await update.callback_query.edit_message_text(
                            text=text, reply_markup=message.reply_markup,
                        )
                    elif action == "permission":
                        expires_at = float(payload.get("expires_at") or 0)
                        event_name = str(payload.get("event_name") or "")
                        retry_until = expires_at + (
                            self.LATE_RETRY_SECONDS if event_name == "PermissionDenied" else 0
                        )
                        keyboard = self._permission_keyboard(
                            str(payload.get("event_id") or ""), event_name, expires_at,
                            retry_payload=payload,
                        ) if time.time() < retry_until else None
                        await edit(reply_markup=keyboard)
                except TelegramError:
                    logger.debug("Unable to update hook buttons", exc_info=True)
            return True

    async def callback(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        del context
        query = update.callback_query
        if query is None:
            return
        if not self.allowed(update):
            await self._answer_callback(query)
            return
        self.remember_chat(update)
        data = query.data or ""
        try:
            if data.startswith("settings:"):
                await self._settings_callback(update, data.removeprefix("settings:"))
                return
            if data.startswith("queue-why:"):
                session_id = data.removeprefix("queue-why:")
                await self._answer_callback(query)
                text, keyboard = self._queue_diagnostic(session_id)
                if session_id:
                    title = self.state.get_setting(f"title:{session_id}") or session_id
                    text = tr("bridge.queue.diagnostic.session", title=title) + "\n\n" + text
                await self._reply_session(update, session_id, text, reply_markup=keyboard)
                return
            if data.startswith(("delivery-skip:", "delivery:", "delivery-retry-failed:")):
                action, _, delivery_id = data.partition(":")
                skip = action == "delivery-skip"
                item = self.state.delivery(delivery_id)
                if item is None:
                    await query.answer(tr("already_handled") if skip else tr("message_not_found"))
                    return
                if skip and item["status"] != "unknown":
                    await query.answer(tr("already_handled"))
                    return
                if action == "delivery-retry-failed" and item["status"] != "failed":
                    await query.answer(tr("already_handled"))
                    return
                lock = self.delivery_locks[item["session_id"]]
                if lock.locked() or delivery_id in self.direct_deliveries:
                    await query.answer(tr("delivery_busy"))
                    return
                # No await between observing the unlocked queue and updating it.
                if skip:
                    self.state.update_delivery(delivery_id, status="cancelled")
                    self._settle_watermark(item["session_id"], item["payload"].get("source") or {})
                    text = tr("delivery_skipped")
                else:
                    session_id = self.state.retry_delivery(delivery_id)
                    text = tr("retry_queued") if session_id else tr("already_handled")
                await query.answer(text)
                return
            # Action tokens contain everything needed to execute an action.
            # Do not make every button wait for the expensive full starling listing.
            if data.startswith("action:"):
                token = data.removeprefix("action:")
                if await self._hook_callback(update, token):
                    return
                action_data = self.state.consume_action(token)
                if action_data is None:
                    await self._answer_callback(query, tr("button_expired"), show_alert=True)
                    return
                action, payload = action_data
                await self._answer_callback(query)
                if action == "tui_key":
                    self._background_control(self._finish_tui_key_callback(update, payload))
                    return
                if action == "tui_screen":
                    self._background_control(self._screen_callback(update, payload))
                    return
                if action == "tui_choose_confirm" or (action == "tui_choose" and not payload.get("danger")):
                    self._background_control(self._run_action(update, action, payload))
                    return
                action_result = await self._run_action(update, action, payload)
                if action == "permission" and action_result is False:
                    expires_at = float(payload.get("expires_at") or 0)
                    edit_markup = getattr(query, "edit_message_reply_markup", None)
                    if edit_markup is not None:
                        try:
                            if time.time() < expires_at:
                                keyboard = self._permission_keyboard(
                                    str(payload.get("event_id") or ""),
                                    str(payload.get("event_name") or ""),
                                    expires_at,
                                )
                                await edit_markup(reply_markup=keyboard)
                            else:
                                await edit_markup(reply_markup=None)
                        except BadRequest:
                            pass
                elif (action in {"model_switch_choice", "permission"} or
                      (action in {"stop", "stop_cancel", "attachment_clear_cancel",
                                  "attachment_clear_confirm", "resume_choice"}
                       and self.state.work_view_enabled())):
                    edit_markup = getattr(query, "edit_message_reply_markup", None)
                    if edit_markup is not None:
                        try:
                            await self._edit_choice(query, str(payload.get("session_id") or ""))
                        except BadRequest:
                            pass
                return

            sessions = await self.starling.list_sessions(active_only=True)
            self._cache_live_sessions(sessions)
            if data == "sessions:refresh":
                text, keyboard = self._sessions_view(sessions)
                changed = await self._edit_callback(query, text, keyboard)
                await self._answer_callback(query, tr("keyboard_refreshed") if changed else tr("keyboard_current"))
                return
            if data.startswith("session:"):
                session_id = data.removeprefix("session:")
                selected = next(
                    (item for item in sessions if item.get("id") == session_id),
                    None,
                )
                if selected is None:
                    try:
                        selected = await self.starling.inspect(session_id)
                        sessions.append(selected)
                    except StarlingError:
                        selected = None
                if selected is None:
                    text, keyboard = self._sessions_view(sessions)
                    await self._answer_callback(query, tr("sessions_changed"), show_alert=True)
                    await self._edit_callback(query, text, keyboard)
                    return
                self._remember_session_info(selected)
                async with self.session_locks[session_id]:
                    if selected.get("active"):
                        self.state.set_active_session(session_id)
                        self._subscribe_live(selected)
                    text, keyboard = self._sessions_view(sessions)
                    state_label = tr("session_active") if selected.get("active") else tr("session_stopped")
                    await self._answer_callback(
                        query,
                        tr("session_selected", status=state_label, title=selected.get('title', session_id))
                    )
                    await self._edit_callback(query, text, keyboard)
                    await self._show_history(update, session_id, page=0, full=False)
                    if selected.get("active"):
                        connected = await update.effective_message.reply_text(
                            tr("session_connected", title=selected.get('title', session_id))
                        )
                        self.state.remember_route(connected.message_id, session_id)
                    else:
                        await update.effective_message.reply_text(
                            tr("session_history_only")
                        )
                return
            if data.startswith("capture:"):
                session_id = data.removeprefix("capture:")
                selected = next(
                    (item for item in sessions if item.get("id") == session_id), None
                )
                if selected is None:
                    try:
                        selected = await self.starling.inspect(session_id)
                    except StarlingError:
                        selected = None
                if selected is None or not selected.get("active"):
                    text, keyboard = self._sessions_view(sessions)
                    await self._answer_callback(query, tr("already_stopped"), show_alert=True)
                    await self._edit_callback(query, text, keyboard)
                    return
                await self._answer_callback(query, tr("reading_terminal"))
                try:
                    pane = await self.starling.capture(session_id, 60)
                    await self._reply_long(update, session_id, pane or tr("empty_terminal"))
                except StarlingError as exc:
                    await update.effective_message.reply_text(
                        tr("terminal_read_error", error=exc)
                    )
                return
        except Exception:
            logger.exception("Session callback failed")
            try:
                await self._answer_callback(query, tr("bridge_error", bridge=BRIDGE_NAME), show_alert=True)
            except Exception:
                logger.debug("Unable to answer failed callback", exc_info=True)

    def _background_control(self, action: Awaitable[None]) -> None:
        task = asyncio.create_task(action)
        self.control_tasks.add(task)
        task.add_done_callback(self.control_tasks.discard)
        task.add_done_callback(self._attachment_task_finished)

    async def _finish_tui_key_callback(self, update: Update, payload: dict) -> None:
        result = await self._run_action(update, "tui_key", payload)
        query = update.callback_query
        session_id = str(payload.get("session_id") or "")
        waiting_card = payload.get("waiting_card")
        edit_markup = getattr(query, "edit_message_reply_markup", None)
        if edit_markup is not None:
            keyboard = None
            if waiting_card:
                if result is True and not payload.get("fingerprint") and self._waiting_card_is_current(session_id, payload):
                    keyboard = self._tui_controls_keyboard(session_id, payload)
                else:
                    keyboard = InlineKeyboardMarkup([[self._waiting_capture_button(session_id)]])
            elif result is True:
                keyboard = self._tui_controls_keyboard(session_id)
            try:
                if waiting_card and result is True and payload.get("key") in {"Enter", "Escape"}:
                    await self._edit_choice(query, session_id, keyboard)
                else:
                    await edit_markup(reply_markup=keyboard)
            except BadRequest:
                pass

    @staticmethod
    async def _edit_callback(
        query: Any, text: str, keyboard: InlineKeyboardMarkup
    ) -> bool:
        try:
            await query.edit_message_text(text, reply_markup=keyboard)
            return True
        except BadRequest as exc:
            if "Message is not modified" in str(exc):
                return False
            raise

    def _subscribe_live(self, info: dict[str, Any]) -> None:
        """Start mirroring only future Claude messages for the selected session."""
        session_id = str(info.get("id") or "")
        transcript = self._transcript_for_info(info)
        claude = info.get("claude") or {}
        claude_session_id = (
            str(claude.get("sessionId") or "") if isinstance(claude, dict) else ""
        )
        if not session_id or transcript is None:
            self.state.clear_live_cursor(session_id)
            return
        try:
            offset = transcript.stat().st_size
        except OSError:
            return
        self.state.save_live_cursor(
            session_id,
            claude_session_id=claude_session_id or None,
            transcript_path=str(transcript),
            byte_offset=offset,
        )

    async def projects(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        del context
        if not self.allowed(update):
            return
        projects = self._projects()
        if not projects:
            await self._reply_general(update, tr("no_projects"))
            return
        rows: list[list[InlineKeyboardButton]] = []
        for name in projects:
            token = self.state.create_action("new", {"project": name})
            rows.append(
                [InlineKeyboardButton(tr("project_new_button", project=name), callback_data=f"action:{token}")]
            )
        await self._reply_general(update,
            tr("choose_project"),
            reply_markup=InlineKeyboardMarkup(rows),
        )

    async def new(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        if not context.args:
            await self.projects(update, context)
            return
        project = context.args[0]
        title = " ".join(context.args[1:]).strip() or None
        await self._start_project(update, project, title=title)

    async def resume(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        query = " ".join(context.args).strip()
        if not query and self.state.get_setting("delivery_paused") == "1":
            # Acknowledge the flood while keeping the short pacing windows.
            cutoff = _outgoing_now() - OUTGOING_MINUTE
            stamps = json.loads(self.state.get_setting("outgoing_times") or "[]")
            self.state.set_setting("outgoing_times", json.dumps([stamp for stamp in stamps if stamp > cutoff]))
            self.state.set_setting("delivery_paused", "0")
            await self._reply_general(update, tr("delivery_resumed"))
            return
        projects = self._projects()
        if not query:
            await self._show_resume_projects(update, projects)
            return

        # `/resume project UUID` is an exact, scriptable spelling.  The common
        # phone flow uses project/history buttons below.
        if len(context.args) == 2 and UUID_RE.fullmatch(context.args[1]):
            project = context.args[0]
            exact_project = next(
                (
                    name
                    for name in projects
                    if name.casefold() == project.casefold()
                ),
                None,
            )
            if exact_project is None:
                await self._show_resume_projects(
                    update, projects, prefix=tr("project_missing", project=project)
                )
                return
            sources = self._resume_sources(projects)[exact_project]
            source = self._source_with_transcript(sources, context.args[1])
            if source is None:
                await self._reply_general(update,
                    tr("project_session_missing")
                )
                return
            await self._resume_exact_uuid(
                update, source, exact_project, context.args[1]
            )
            return

        project_match = next(
            (
                (name, source)
                for name, source in projects.items()
                if name.casefold() == query.casefold()
            ),
            None,
        )
        if project_match is not None:
            await self._show_resume_history(update, project_match[0])
            return

        try:
            sessions = await self.starling.list_sessions()
            self._cache_live_sessions(sessions)
        except (StarlingError, OSError, ValueError):
            sessions = []
        named = [
            info
            for info in sessions
            if query.casefold()
            in {
                str(info.get("id") or "").casefold(),
                str(info.get("title") or "").casefold(),
            }
        ]
        if len(named) == 1:
            info = named[0]
            session_id = str(info.get("id") or "")
            self._remember_session_info(info)
            if info.get("active"):
                await self._connect_live_session(update, info)
                return
            source = Path(str(info.get("workdir") or info.get("source") or ""))
            project = str(info.get("project") or source.name)
            claude = info.get("claude") or {}
            resume_uuid = (
                str(claude.get("sessionId") or "")
                if isinstance(claude, dict)
                else ""
            )
            resume_uuid = resume_uuid or (
                self.state.get_setting(f"claude_uuid:{session_id}") or ""
            )
            if UUID_RE.fullmatch(resume_uuid):
                await self._start_path(
                    update,
                    source,
                    project,
                    resume_uuid=resume_uuid,
                    title=str(info.get("title") or f"{project} · resume"),
                )
                return
            if source.is_dir():
                await self._show_resume_history(update, project, [source])
                return

        if UUID_RE.fullmatch(query):
            for info in sessions:
                session_id = str(info.get("id") or "")
                claude = info.get("claude") or {}
                claude_session_id = (
                    str(claude.get("sessionId") or "")
                    if isinstance(claude, dict)
                    else ""
                )
                claude_session_id = claude_session_id or (
                    self.state.get_setting(f"claude_uuid:{session_id}") or ""
                )
                if claude_session_id == query and info.get("active"):
                    await self._connect_live_session(update, info)
                    return
            for project, sources in self._resume_sources(projects).items():
                source = self._source_with_transcript(sources, query)
                if source is not None:
                    await self._start_path(
                        update,
                        source,
                        project,
                        resume_uuid=query,
                    )
                    return

        fuzzy_projects = [
            (name, source)
            for name, source in projects.items()
            if query.casefold() in name.casefold()
        ]
        if len(fuzzy_projects) == 1:
            await self._show_resume_history(update, fuzzy_projects[0][0])
            return
        await self._show_resume_projects(
            update,
            projects,
            prefix=tr("resume_missing", query=query),
        )

    async def _connect_live_session(
        self, update: Update, info: dict[str, Any]
    ) -> None:
        session_id = str(info.get("id") or "")
        if not session_id or not info.get("active"):
            raise StarlingError(tr("claude_inactive"))
        self._cache_live_sessions([*self.active_sessions_cache, info])
        if not self._topic_target(update):
            self.state.set_active_session(session_id)
        self._remember_session_info(info)
        self._subscribe_live(info)
        await self._reply_session(
            update, session_id, tr("live_connected", title=info.get('title', session_id))
        )

    async def _resume_exact_uuid(
        self, update: Update, source: Path, project: str, resume_uuid: str
    ) -> None:
        transcript = (
            encoded_project_dir(self.config.claude_projects_dir, source)
            / f"{resume_uuid}.jsonl"
        )
        if not transcript.is_file():
            await self._reply_general(update,
                tr("project_session_missing")
            )
            return
        await self._start_path(
            update, source, project, resume_uuid=resume_uuid
        )

    def _resume_sources(
        self, projects: dict[str, Path] | None = None
    ) -> dict[str, list[Path]]:
        """Return existing main/worktree CWDs grouped by human project.

        Claude stores transcripts under an encoding of the exact CWD.  A
        project session created in ``~/worktrees/<project>/<session>`` is
        therefore invisible if resume only scans ``~/workspaces/<project>``.
        Only direct, real directories under a registered project family are
        admitted; unrelated worktree families never leak into
        the interactive catalog.
        """
        projects = projects if projects is not None else self._projects()
        workspace_root, worktrees_root = self._workspace_roots()
        grouped: dict[str, list[Path]] = {}
        for project, main in projects.items():
            sources = [main]
            grouped[project] = sources
            if main == workspace_root:
                continue
            family = worktrees_root / project
            try:
                if family.is_symlink():
                    raise OSError("worktree family is a symlink")
                family_root = family.resolve(strict=True)
                children = sorted(family.iterdir(), key=lambda item: item.name)
            except OSError:
                children = []
                family_root = family
            for child in children:
                try:
                    resolved = child.resolve(strict=True)
                    if (
                        child.is_symlink()
                        or not resolved.is_dir()
                        or resolved.parent != family_root
                    ):
                        continue
                except OSError:
                    continue
                if resolved not in sources:
                    sources.append(resolved)
        return grouped

    def _source_with_transcript(
        self, sources: list[Path], resume_uuid: str
    ) -> Path | None:
        for source in sources:
            transcript = (
                encoded_project_dir(self.config.claude_projects_dir, source)
                / f"{resume_uuid}.jsonl"
            )
            if transcript.is_file():
                return source
        return None

    async def _show_resume_projects(
        self,
        update: Update,
        projects: dict[str, Path] | None = None,
        *,
        prefix: str = "",
    ) -> None:
        projects = projects if projects is not None else self._projects()
        catalog: list[tuple[float, str, str, str]] = []
        source_items = [
            (project, source)
            for project, sources in self._resume_sources(projects).items()
            for source in sources
        ]
        histories = await asyncio.gather(
            *(
                asyncio.to_thread(
                    list_history,
                    self.config.claude_projects_dir,
                    source,
                    limit=13,
                )
                for _, source in source_items
            ),
            return_exceptions=True,
        )
        by_project: dict[str, list[Any]] = {project: [] for project in projects}
        truncated_projects: set[str] = set()
        for (project, source), history in zip(source_items, histories):
            if isinstance(history, BaseException):
                logger.warning(
                    "Unable to read Claude history for %s at %s: %s",
                    project,
                    source,
                    history,
                )
                continue
            if len(history) >= 13:
                truncated_projects.add(project)
            by_project[project].extend(history)
        for project, history in by_project.items():
            unique = {item.session_id: item for item in history}
            ordered = sorted(
                unique.values(), key=lambda item: item.modified, reverse=True
            )
            if not ordered:
                continue
            latest = ordered[0]
            truncated = project in truncated_projects or len(ordered) > 12
            count = min(len(ordered), 12)
            count_label = f"{count}+" if truncated else str(count)
            catalog.append((latest.modified, project, count_label, latest.summary))
        catalog.sort(reverse=True)
        if not catalog:
            await self._reply_general(update,
                "\n\n".join(filter(None, (prefix, tr("no_saved_sessions"))))
            )
            return
        rows: list[list[InlineKeyboardButton]] = []
        lines = [prefix, tr("resume_choose")]
        for modified, project, count_label, summary in catalog:
            date = time.strftime("%d.%m %H:%M", time.localtime(modified))
            lines.append(
                tr("resume_project_row", project=project, count=count_label, date=date, summary=summary[:70])
            )
            token = self.state.create_action(
                "resume_project",
                {"project": project},
                ttl=900,
            )
            rows.append(
                [
                    InlineKeyboardButton(
                        tr("project_resume_button", project=project, count=count_label)[:60],
                        callback_data=f"action:{token}",
                    )
                ]
            )
        await self._reply_general(update,
            "\n".join(line for line in lines if line),
            reply_markup=InlineKeyboardMarkup(rows),
        )

    async def _show_resume_history(
        self,
        update: Update,
        project: str,
        sources: list[Path] | None = None,
    ) -> None:
        sources = sources or self._resume_sources().get(project, [])
        histories = await asyncio.gather(
            *(
                asyncio.to_thread(
                    list_history,
                    self.config.claude_projects_dir,
                    source,
                    limit=13,
                )
                for source in sources
            ),
            return_exceptions=True,
        )
        candidates: dict[str, tuple[Any, Path]] = {}
        failures = 0
        for source, history in zip(sources, histories):
            if isinstance(history, BaseException):
                failures += 1
                logger.warning(
                    "Unable to read Claude history for %s at %s: %s",
                    project,
                    source,
                    history,
                )
                continue
            for item in history:
                previous = candidates.get(item.session_id)
                if previous is None or item.modified > previous[0].modified:
                    candidates[item.session_id] = (item, source)
        history = sorted(
            candidates.values(), key=lambda pair: pair[0].modified, reverse=True
        )[:12]
        if not history:
            detail = tr("history_read_error") if failures else ""
            await self._reply_general(update,
                tr("no_project_history", project=project, detail=detail)
            )
            return
        known_sessions: dict[str, dict[str, Any]] = {}
        try:
            sessions = await self.starling.list_sessions()
        except (StarlingError, OSError, ValueError):
            sessions = []
        for info in sessions:
            session_id = str(info.get("id") or "")
            claude = info.get("claude") or {}
            claude_session_id = (
                str(claude.get("sessionId") or "")
                if isinstance(claude, dict)
                else ""
            )
            claude_session_id = claude_session_id or (
                self.state.get_setting(f"claude_uuid:{session_id}") or ""
            )
            if UUID_RE.fullmatch(claude_session_id):
                previous = known_sessions.get(claude_session_id)
                if previous is None or (
                    info.get("active") and not previous.get("active")
                ):
                    known_sessions[claude_session_id] = info

        rows: list[list[InlineKeyboardButton]] = []
        lines = [tr("saved_conversations", project=project), ""]
        for item, source in history:
            date = time.strftime("%d.%m %H:%M", time.localtime(item.modified))
            known = known_sessions.get(item.session_id) or {}
            known_title = str(known.get("title") or "")
            display = known_title or item.summary or item.session_id[:8]
            resume_title = known_title or f"{project} · {display[:60]}"
            if known_title and item.summary:
                lines.append(tr("session_history_named", date=date, title=known_title, summary=item.summary))
            else:
                lines.append(tr("session_history_row", date=date, title=display))
            payload: dict[str, object] = {
                "project": project,
                "path": str(source),
                "uuid": item.session_id,
                "title": resume_title,
            }
            if known.get("active") and known.get("id"):
                action = "select_session"
                payload["session_id"] = str(known["id"])
                icon = "🟢 "
            else:
                action = "resume"
                icon = "▶️ "
            token = self.state.create_action(action, payload, ttl=900)
            rows.append(
                [
                    InlineKeyboardButton(
                        tr("session_history_button", icon=icon, date=date, title=display)[:60],
                        callback_data=f"action:{token}",
                    )
                ]
            )
        back = self.state.create_action("resume_root", {}, ttl=900)
        rows.append(
            [InlineKeyboardButton(tr("back_projects"), callback_data=f"action:{back}")]
        )
        await self._reply_general(update,
            "\n".join(lines), reply_markup=InlineKeyboardMarkup(rows)
        )

    async def stop(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr("session_choose_first"))
            return
        try:
            info = await self.starling.inspect(session_id)
            group = f"stop:{uuid.uuid4().hex}"
            token = self.state.create_action("stop", {"session_id": session_id}, group_id=group)
            cancel_data = "sessions:refresh"
            if self.state.work_view_enabled():
                cancel = self.state.create_action("stop_cancel", {"session_id": session_id}, group_id=group)
                cancel_data = f"action:{cancel}"
            keyboard = InlineKeyboardMarkup(
                [
                    [
                        InlineKeyboardButton(
                            tr("button_stop"), callback_data=f"action:{token}",
                                **self._button_style(session_id, "danger")
                        ),
                        InlineKeyboardButton(tr("button_cancel"), callback_data=cancel_data,
                            **self._button_style(session_id, "danger")),
                    ]
                ]
            )
            await self._reply_session(update, session_id,
                tr("confirm_session_stop", title=info.get('title', session_id)),
                reply_markup=keyboard,
            )
        except StarlingError as exc:
            await self._reply_session(update, session_id, tr("error_detail", error=exc))

    async def rename(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        title = " ".join(context.args).strip()
        if not title:
            await update.effective_message.reply_text(tr("rename_usage"))
            return
        session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr("session_choose_first"))
            return
        try:
            await self.starling.rename(session_id, title)
            await self._reply_session(update, session_id, tr("session_renamed", title=title))
        except StarlingError as exc:
            await self._reply_session(update, session_id, tr("rename_error", error=exc))

    async def attachment(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self.allowed(update):
            return
        if self.muted():
            await update.effective_message.reply_text(tr("bridge_enable_first"))
            return
        self.remember_chat(update)
        message = update.effective_message
        message_id = getattr(message, "message_id", None)
        if message_id is not None and self.state.attachment_for_message(message_id) is not None:
            return
        reply_session = self._reply_target(update)
        reply = _user_reply(message)
        unresolved_reply = reply is not None and reply_session is None
        topic_session = self._topic_target(update)
        session_id = reply_session or topic_session or await self._live_target()
        if not session_id:
            # A file waits like text and voice do: kept in /queue without a
            # recipient, downloaded once the owner moves it to a live session.
            await self._hold_attachment_without_recipient(update)
            return
        questions = self._pending_text_questions()
        if not unresolved_reply and not reply_session and not topic_session and any(str(item.get("session_id") or "") != session_id
                                     for item in questions):
            await message.reply_text(
                tr("file_recipient_mismatch", session=session_id)
            )
            return
        media = _incoming_media(message)
        if media is None:
            return
        telegram_media, original_name = media
        label = _media_label(telegram_media, original_name)
        file_size = getattr(telegram_media, "file_size", None)
        if file_size is not None and file_size > self.config.max_attachment_bytes:
            limit_mib = self.config.max_attachment_bytes // 1024 // 1024
            await message.reply_text(
                tr("file_over_limit", label=label, limit=limit_mib)
            )
            return
        inbox_only = self._inbox_only(session_id)
        if inbox_only and self._drop_inbox(session_id) is None:
            self._set_inbox_only(session_id, True)
        inbox = self._drop_inbox(session_id) if inbox_only else self._session_inbox(session_id)
        if inbox is None:
            return
        prefix = f"{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:8]}-"
        path = inbox / _attachment_basename(original_name, prefix=prefix)
        title = self._session_title(session_id)
        # The update and resumable intent commit before filesystem/network I/O.
        item = self.state.claim_attachment(
            getattr(update, "update_id", None), session_id, str(path), label,
            self._forward_note(message)
            + (self._unlinked_reply_note(message) if reply is not None and self.state.route_for_message(reply.message_id) is None else "")
            + (getattr(message, "caption", None) or ""), message_id,
            getattr(message, "media_group_id", None), file_id=telegram_media.file_id,
            inbox_only=inbox_only, title=title, original_name=original_name,
            input_in_session_topic=self._topic_target(update) == session_id,
        )
        if item is None:
            return
        self.work_cards.record_owner_message(session_id)
        if topic_session is None and reply_session is None and not unresolved_reply:
            self.state.set_active_session(session_id)
        self._remember_queued_signal(update)
        self._background_receipt(update, session_id, title)
        self._schedule_attachment_queue(
            SimpleNamespace(bot=context.bot), session_id=session_id, wake=True,
        )

    async def _hold_attachment_without_recipient(self, update: Update) -> None:
        message = update.effective_message
        media = _incoming_media(message)
        if media is None:
            return
        telegram_media, original_name = media
        label = _media_label(telegram_media, original_name)
        file_size = getattr(telegram_media, "file_size", None)
        if file_size is not None and file_size > self.config.max_attachment_bytes:
            limit_mib = self.config.max_attachment_bytes // 1024 // 1024
            await message.reply_text(
                tr("file_over_limit", label=label, limit=limit_mib)
            )
            return
        prefix = f"{time.strftime('%Y%m%d-%H%M%S')}-{uuid.uuid4().hex[:8]}-"
        path = self.config.inbox_dir / "attachments" / "_queue" / _attachment_basename(original_name, prefix=prefix)
        group = getattr(message, "media_group_id", None)
        reply = _user_reply(message)
        item = self.state.claim_attachment(
            getattr(update, "update_id", None), "", str(path), label,
            self._forward_note(message)
            + (self._unlinked_reply_note(message) if reply is not None else "")
            + (getattr(message, "caption", None) or ""),
            getattr(message, "message_id", None), group, file_id=telegram_media.file_id,
            inbox_only=True, original_name=original_name,
            reply_to_message_id=getattr(reply, "message_id", None),
        )
        if item is None:
            return
        self._remember_queued_signal(update)
        if group is not None and group == self.held_media_group:
            return  # one notice per album
        self.held_media_group = group
        waiting = (tr("question_no_file_session")
                   if self.state.pending_question() is not None else tr("no_live_claude"))
        await message.reply_text(
            tr("file_held", waiting=waiting)
        )

    async def _download_attachment(self, bot: Any, item: dict[str, Any]) -> None:
        item_id = int(item["id"])
        lock = self.attachment_download_locks.get(item_id)
        if lock is None:
            lock = asyncio.Lock()
            self.attachment_download_locks[item_id] = lock
        slots = (self.attachment_voice_slots if item.get("kind") == "text" and item.get("file_id")
                 else self.attachment_download_slots)
        async with lock, slots:
            if time.time() < float(self.state.get_setting("attachment_download_retry_at") or 0):
                return
            # Intake and observer may have selected the same row.
            current = self.state.attachment_for_message(item.get("telegram_message_id"))
            if current is not None:
                if (current.get("download_status") == "ready" or current.get("removed")
                        or current.get("status") not in {"pending", "blocked"}):
                    return
                item = current
            path = Path(item["path"])
            is_voice = item["kind"] == "text" and bool(item["file_id"])
            caption = None
            if len(path.name.encode("utf-8")) + len(".part") > 255:
                # Repair old persisted intents before touching the filesystem.
                prefix = f"recovered-{item_id}-"
                path = path.with_name(_attachment_basename(
                    item.get("original_name") or path.name, prefix=prefix,
                ))
                self.state.repair_attachment_path(item_id, str(path))
            started = time.time()
            self.state.start_attachment_download(item_id, now=started)
            voice_started = item.get("voice_retry_started") or started
            transcript_path = None
            try:
                path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
                if is_voice:
                    transcript = await self._transcribe_attachment(bot, item, path)
                    caption = item["caption"] + transcript
                else:
                    await self._save_telegram_file(bot, item["file_id"], path)
                path.chmod(0o600)
                if not is_voice and path.stat().st_size > self.config.max_attachment_bytes:
                    path.unlink(missing_ok=True)
                    raise OSError(errno.EFBIG, tr("downloaded_file_over_limit"))
                # _transcribe_attachment checks the voice-specific limit before
                # recognition. Keep a large result in the inbox, in FIFO order.
                if caption and len(caption.encode("utf-8")) > ATTACHMENT_PROMPT_BYTES:
                    transcript_path = path.with_suffix(".txt")
                    await asyncio.to_thread(self._save_voice_text, transcript_path, caption)
                    caption = tr("voice_transcript_file", path=transcript_path)
            except Exception as exc:
                if not is_voice and not isinstance(exc, (TelegramError, OSError)):
                    raise
                error = (_safe_telegram_file_error(exc) if isinstance(exc, TelegramError)
                         else (tr("voice_timeout") if isinstance(exc, asyncio.TimeoutError) else str(exc)))
                if (isinstance(exc, TelegramError) and error == tr("telegram.file_unavailable")
                        and self.config.telegram_api_base and not is_voice):
                    got = await asyncio.to_thread(
                        _telegram_download_progress, TELEGRAM_API_DIR, self.config.telegram_bot_token)
                    if got:
                        error = tr("file_download_progress", received=got / 1048576)
                error = _redact_secrets(error, self.config.telegram_bot_token)
                retry_after = 0.0
                if isinstance(exc, RetryAfter):
                    delay = exc.retry_after
                    retry_after = delay.total_seconds() if hasattr(delay, "total_seconds") else float(delay)
                    until = max(
                        float(self.state.get_setting("attachment_download_retry_at") or 0),
                        time.time() + max(1.0, retry_after),
                    )
                    self.state.set_setting("attachment_download_retry_at", str(until))
                final = isinstance(exc, BadRequest) or (
                    isinstance(exc, OSError) and exc.errno in {
                        errno.EFBIG, errno.ENAMETOOLONG, errno.EINVAL,
                        errno.EACCES, errno.EPERM, errno.ENOTDIR, errno.EISDIR,
                    })
                if is_voice and not final and item["download_attempts"] >= 2:
                    # Three attempts settle a recording the provider refused or
                    # found no speech in. A timeout or a provider outage can
                    # pass: keep retrying, but bound how long the voice holds
                    # the messages behind it.
                    # The window runs from the first attempt, not from arrival:
                    # a voice that waited for a recipient still gets its retries.
                    temporary = isinstance(exc, (TemporaryTranscriptionError, asyncio.TimeoutError, TelegramError))
                    final = not temporary or time.time() - voice_started >= VOICE_RETRY_WINDOW
                self.state.finish_attachment_download(
                    item["id"], f"{item['label']}: {error}", retry_after=retry_after, permanent=final,
                )
            else:
                self.state.finish_attachment_download(
                    item_id, caption=caption, transcript_path=str(transcript_path) if transcript_path else None,
                )
                completed = self.state.attachment_for_message(item["telegram_message_id"])
                if (is_voice and caption and completed and not completed["removed"]
                        and self.state.owner_chat() is not None):
                    try:
                        sent = await self._session_send(bot, completed["session_id"], bot.send_message,
                            chat_id=self.state.owner_chat(), text=tr("voice_transcript", transcript=caption[:3500]))
                        # A reassignment may have completed while transcription
                        # or Telegram was running; use the persisted recipient.
                        completed = self.state.attachment_for_message(item["telegram_message_id"]) or completed
                        if completed["session_id"]:
                            self.state.remember_route(sent.message_id, str(completed["session_id"]))
                    except TelegramError:
                        logger.warning("Voice transcript hint unavailable", exc_info=True)
            finally:
                if is_voice:
                    try:
                        path.unlink(missing_ok=True)
                    except OSError:
                        logger.warning("Unable to remove temporary voice file", exc_info=True)
            item = self.state.attachment_for_message(item["telegram_message_id"]) or item
            if item.get("question_route"):
                await self._deliver_question_inputs(bot, str(item["session_id"]))
            self._schedule_attachment_queue(
                SimpleNamespace(bot=bot), session_id=str(item["session_id"]), wake=True,
            )

    @staticmethod
    def _save_voice_text(path: Path, caption: str) -> None:
        temporary = path.with_suffix(f".{uuid.uuid4().hex}.part")
        with temporary.open("x", encoding="utf-8") as output:
            try:
                os.fchmod(output.fileno(), 0o600)
                output.write(caption)
                output.flush()
                os.fsync(output.fileno())
                os.replace(temporary, path)
            finally:
                temporary.unlink(missing_ok=True)

    async def _transcribe_attachment(self, bot: Any, item: dict, path: Path) -> str:
        # A short voice keeps its two-minute bound. A long recording is cut into
        # pieces, and every piece and the download carry their own bounds.
        if self.whisper is None:
            raise TranscriptionError(tr("stt_unconfigured"))
        await asyncio.wait_for(self._save_telegram_file(bot, item["file_id"], path), VOICE_DOWNLOAD_TIMEOUT)
        if path.stat().st_size > self.config.max_voice_bytes:
            raise OSError(errno.EFBIG, tr("voice_over_limit"))
        if await asyncio.to_thread(needs_split, path):
            transcript = (await self.whisper.transcribe(path)).strip()
        else:
            transcript = (await asyncio.wait_for(self.whisper.transcribe(path), VOICE_PROCESSING_TIMEOUT)).strip()
        if not transcript:
            raise TranscriptionError(tr("voice_no_speech"))
        return transcript

    @staticmethod
    def _queue_why_button(session_id: str) -> InlineKeyboardButton:
        return InlineKeyboardButton(tr("bridge.queue.why"), callback_data=f"queue-why:{session_id}")

    def _attachment_keyboard(self, session_id: str, *, dead: bool = False,
                             failed_ids: tuple[int, ...] = ()) -> InlineKeyboardMarkup:
        key = (session_id, dead, self.state.work_view_enabled())
        cached = None if failed_ids else self.attachment_keyboards.get(key)
        if cached is not None and cached[0] > time.time():
            return cached[1]
        buttons = []
        for label, action in [
            (tr("file_retry"), "attachment_retry"),
            *([(tr("file_reassign"), "attachment_reassign")] if dead else []),
            (tr("clear_queue"), "attachment_clear"),
        ]:
            payload: dict[str, object] = {"session_id": session_id}
            if action == "attachment_retry":
                payload["item_ids"] = list(failed_ids)
            token = self.state.create_action(action, payload, ttl=30 * 86400)
            style = "danger" if action == "attachment_clear" else "primary"
            buttons.append([InlineKeyboardButton(label, callback_data=f"action:{token}",
                                                 **self._button_style(session_id, style))])
        keyboard = InlineKeyboardMarkup([*buttons, [self._queue_why_button(session_id)]])
        if not failed_ids:
            self.attachment_keyboards[key] = (time.time() + 29 * 86400, keyboard)
        return keyboard

    def _uncertain_attachment_buttons(self, deliveries: list[dict]) -> list[list[InlineKeyboardButton]]:
        buttons = []
        # Several undecided files: order rows as the queue lists them and name
        # the file on each button, so a choice can never land on a neighbour.
        named = []
        for delivery in deliveries:
            order, name = self.state.attachment_delivery_position(delivery["id"])
            named.append((order, name, delivery))
        named.sort(key=lambda item: item[0])
        for _, name, delivery in named:
            row = []
            suffix = f" · {name[:18]}" if len(named) > 1 and name else ""
            for label, choice in [(tr("file_resend"), "resend"), (tr("file_delivered"), "delivered"), (tr("file_remove"), "remove")]:
                label += suffix
                token = self.state.create_action(
                    "attachment_resolve", {"delivery_id": delivery["id"], "choice": choice},
                    ttl=30 * 86400, group_id=f"attachment-uncertain:{delivery['id']}",
                )
                row.append(InlineKeyboardButton(label, callback_data=f"action:{token}"))
            buttons.append(row)
        return buttons

    async def _update_attachment_summaries(
        self, bot: Any, *, batch_id: int | None = None,
        reply_message: Any = None, initial_only: bool = False,
    ) -> None:
        """One removable problem card, never a routine attachment counter."""
        async with self.attachment_summary_lock:
            if self.state.closed or self.attachment_stopping:
                return
            if time.time() < float(self.state.get_setting("attachment_summary_retry_at") or 0):
                return
            dirty = self.state.attachment_batches(dirty_only=True)
            if not dirty:
                return
            stopped_notice_times = json.loads(self.state.get_setting("attachment_stopped_notice_times") or "[]")
            sent_stopped_notice = False
            card_batches: dict[str, int] = {}
            queue_heads: dict[str, dict] = {}
            for queued in self.state.attachment_summary_items():
                if queued["status"] in {"pending", "blocked", "inserting", "uncertain"}:
                    queue_heads.setdefault(queued["session_id"], queued)
                if queued["status"] in {"uncertain", "failed"} and queued["delivery_id"]:
                    card_batches.setdefault(queued["delivery_id"], queued["batch_id"])
            for batch in dirty:
                if batch["next_summary_at"] > time.time():
                    continue
                if batch_id is not None and batch["id"] != batch_id:
                    continue
                if batch.get("summary_legacy_quiet") and reply_message is None:
                    self.state.save_attachment_summary(batch["id"], batch["summary_message_id"], batch["summary_text"],
                        revision=batch["summary_revision"], uncertain_ids=batch["summary_uncertain_ids"])
                    continue
                items = self.state.attachment_items(batch_id=batch["id"])
                head = queue_heads.get(batch["session_id"]) or {}
                problems = [(item, delivery_signals(item["status"], batch["title"], item.get("last_error") or "",
                                                    removed=bool(item["removed"]))) for item in items
                            if item["status"] in {"uncertain", "failed"}]
                problems = [(item, signal) for item, signal in problems if signal.needs_card
                            and (not item["delivery_id"] or card_batches.get(item["delivery_id"]) == batch["id"])]
                retrying_head = (head.get("batch_id") == batch["id"] and head["last_error"]
                                 and head["status"] in {"pending", "blocked", "inserting"})
                blocked_notice = (not problems and retrying_head and head["status"] == "blocked"
                                  and head["same_error_attempts"] >= BLOCKED_CARD_ATTEMPTS)
                if blocked_notice:
                    problems = [(head, delivery_signals("blocked", batch["title"], head["last_error"]))]
                message_id = batch["summary_message_id"]
                stopped_notice = blocked_notice and head["last_error"] == tr("session_unavailable_saved")
                if stopped_notice and message_id is None and batch["summary_stopped_quiet"]:
                    self.state.save_attachment_summary(batch["id"], None, None,
                                                       revision=batch["summary_revision"])
                    continue
                chat_id = self.state.owner_chat()
                if chat_id is None:
                    continue
                reserved = False
                try:
                    if not problems:
                        # Keep the same Telegram message while another reason
                        # is being confirmed or its retry is already in flight.
                        if retrying_head and message_id is not None and not batch["summary_uncertain_ids"]:
                            self.state.save_attachment_summary(batch["id"], message_id, batch["summary_text"],
                                                               revision=batch["summary_revision"])
                            continue
                        if message_id is not None:
                            try:
                                await bot.delete_message(chat_id=chat_id, message_id=message_id)
                            except BadRequest as exc:
                                if any(reason in str(exc).lower() for reason in ("message can't be deleted", "message cannot be deleted")):
                                    delay = await self._retire_delivery_notice(bot, chat_id, message_id)
                                    if delay:
                                        self.state.defer_attachment_summary(batch["id"], time.time() + delay)
                                        continue
                                elif "message to delete not found" not in str(exc).lower():
                                    raise
                            except Forbidden:
                                logger.warning("Legacy delivery card cleanup forbidden")
                        self.state.save_attachment_summary(batch["id"], None, None,
                                                           revision=batch["summary_revision"])
                        continue
                    # Later items behind this obstruction do not create cards.
                    item, signal = problems[0]
                    text = signal.card_text
                    uncertain = self.state.uncertain_attachment_deliveries(batch["id"])
                    uncertain_ids = ",".join(delivery["id"] for delivery in uncertain)
                    if uncertain:
                        original = list(dict.fromkeys(str(delivery["uncertain_title"] or batch["title"]) for delivery in uncertain))
                        text = tr("verify_paste", message=text, sessions=", ".join(
                            tr("paste_session_title", title=title) for title in original))
                    elif item["status"] == "failed":
                        # Two files can fail with identical text. Include the
                        # retry target in the stored keyboard identity as well.
                        uncertain_ids = f"failed:{item['id']}"
                    if text == batch["summary_text"] and uncertain_ids == batch["summary_uncertain_ids"] and message_id is not None:
                        self.state.save_attachment_summary(batch["id"], message_id, text,
                            revision=batch["summary_revision"], uncertain_ids=uncertain_ids)
                        continue
                    eligible = reply_message is not None or await self._eligible_session(str(batch["session_id"]))
                    keyboard = self._attachment_keyboard(
                        str(batch["session_id"]), dead=not eligible or bool(item["question_route"]),
                        failed_ids=(item["id"],) if item["status"] == "failed" else (),
                    )
                    if uncertain:
                        keyboard = InlineKeyboardMarkup([
                            *self._uncertain_attachment_buttons(uncertain),
                            [self._queue_why_button(str(batch["session_id"]))],
                        ])
                    elif decline_auto_setup(item.get("last_error") or "", full_screen=True)["status"] == "decline":
                        token = self.state.create_action("attachment_auto_mode_not_now",
                            {"session_id": str(batch["session_id"])}, ttl=330)
                        keyboard = InlineKeyboardMarkup([
                            [InlineKeyboardButton(tr("dismiss_modal"), callback_data=f"action:{token}")],
                            *keyboard.inline_keyboard,
                        ])
                    if message_id is None:
                        if stopped_notice:
                            now = time.time()
                            if sent_stopped_notice:
                                continue
                            recent = [stamp for stamp in stopped_notice_times if stamp > now - 3600]
                            if len(recent) >= 3:
                                self.state.defer_attachment_summary(batch["id"], min(recent) + 3600)
                                continue
                        if blocked_notice:
                            reserved = self.state.claim_attachment_blocked_notice(batch["id"], item["id"])
                            if not reserved:
                                self.state.save_attachment_summary(batch["id"], None, None,
                                                                   revision=batch["summary_revision"])
                                continue
                        if stopped_notice:
                            # Count an attempt before the HTTP call. An
                            # ambiguous Telegram response may already be visible.
                            self.state.set_setting("attachment_stopped_notice_times", json.dumps([*recent, now]))
                            sent_stopped_notice = True
                        if reply_message is not None and not self.topics.enabled:
                            sent = await reply_message.reply_text(text, reply_markup=keyboard)
                            self._record_session_message(batch["session_id"], sent)
                        else:
                            sent = await self._session_send(bot, batch["session_id"], bot.send_message,
                                chat_id=chat_id, text=text, reply_markup=keyboard)
                        message_id = sent.message_id
                    else:
                        await bot.edit_message_text(chat_id=chat_id, message_id=message_id,
                                                    text=text, reply_markup=keyboard)
                    self.state.save_attachment_summary(batch["id"], message_id, text,
                        revision=batch["summary_revision"], uncertain_ids=uncertain_ids)
                    self.state.remember_route(message_id, str(batch["session_id"]))
                except TelegramError as exc:
                    if isinstance(exc, RetryAfter):
                        if reserved:
                            self.state.claim_attachment_blocked_notice(batch["id"], None)
                        delay = exc.retry_after
                        seconds = delay.total_seconds() if hasattr(delay, "total_seconds") else float(delay)
                        self.state.set_setting("attachment_summary_retry_at", str(time.time() + max(1.0, seconds)))
                        break
                    if isinstance(exc, BadRequest) and "message is not modified" in str(exc).lower():
                        self.state.save_attachment_summary(batch["id"], message_id, text,
                            revision=batch["summary_revision"], uncertain_ids=uncertain_ids)
                    elif isinstance(exc, BadRequest) and "message to edit not found" in str(exc).lower():
                        if message_id is not None:
                            self.state.claim_attachment_blocked_notice(batch["id"], None)
                        self.state.save_attachment_summary(batch["id"], None, None, revision=batch["summary_revision"])
                        self.state.defer_attachment_summary(batch["id"], time.time())
                    elif reserved:
                        logger.warning("Retry card outcome unknown for batch %s: %s",
                                       batch["id"], _safe_telegram_file_error(exc))
                    else:
                        logger.warning("Delivery problem card will be retried: %s", _safe_telegram_file_error(exc))

    def _prepare_attachment_cursor(self, session_id: str, info: dict[str, Any]) -> None:
        claude = info.get("claude") or {}
        transcript = str(claude.get("transcript") or "")
        claude_session_id = str(claude.get("sessionId") or "")
        expected = not transcript
        if expected and claude_session_id:
            tui = info.get("tui") or {}
            candidate = claude.get("expectedTranscript")
            if candidate and tui.get("class") == "ready" and tui.get("hint") == "composer":
                path = Path(candidate)
                if (self._safe_transcript(path, session_id=session_id)
                        and path.resolve().name == f"{claude_session_id}.jsonl"):
                    transcript = str(path)
        if not transcript or not claude_session_id:
            raise StarlingError(tr("claude_not_ready_for_files"))
        cursor = self.state.cursor(session_id)
        self._clear_live_coverage(session_id)
        if (cursor is None or cursor.get("claude_session_id") != claude_session_id
                or (expected and cursor.get("transcript_path") != transcript)):
            try:
                offset = Path(transcript).stat().st_size
            except FileNotFoundError:
                offset = 0
            self.state.save_cursor(
                session_id, claude_session_id=claude_session_id,
                transcript_path=transcript, byte_offset=offset,
                last_status=str(claude.get("status") or ""), pending=True,
            )
        else:
            offset = int(cursor.get("byte_offset", 0))
            self.state.mark_pending(session_id)
        if expected:
            self.state.set_setting("expected_transcript:" + session_id,
                                   self._baseline_key(session_id, transcript, claude_session_id))
        if self.state.active_session() == session_id:
            live = self.state.live_cursor(session_id)
            if live is None or live.get("claude_session_id") != claude_session_id or live.get("transcript_path") != transcript:
                self.state.save_live_cursor(
                    session_id, claude_session_id=claude_session_id,
                    transcript_path=transcript, byte_offset=offset,
                )

    def _owner_row_current(self, session_id: str) -> dict[str, Any] | None:
        """The last starling poll's row while its Claude process is provably unchanged.

        `starling inspect` costs a shell, an interpreter and several tmux calls per
        message. Ownership is still decided only by starling: this merely confirms
        that the process and conversation it named are the ones alive now.
        """
        row = (self.live_owners or {}).get(session_id)
        claude = (row or {}).get("claude") or {}
        pid, claude_id = claude.get("pid"), claude.get("sessionId")
        if (not row or row.get("active") is not True or self.registry_suspended
                or getattr(self, "registry_failures", 0) or type(pid) is not int
                or not claude_id or not claude.get("transcript")
                or time.monotonic() - self.registry_polled_at >= 60):
            return None
        sessions = Path.home() / ".claude/sessions"
        try:
            # A started or ended Claude process changes this directory; starling
            # must then choose the owner again.
            if dict(self.registry_signature or ()).get(str(sessions)) != self._path_signature(sessions):
                return None
            data = json.loads((sessions / f"{pid}.json").read_text(encoding="utf-8"))
            started = Path(f"/proc/{pid}/stat").read_text().rsplit(") ", 1)[1].split()[19]
            if (data.get("sessionId") != claude_id or str(data.get("procStart", started)) != started
                    or not (self.starling_state_root / "tmux" / f"{session_id}.sock").is_socket()):
                return None
        except (OSError, ValueError, IndexError, TypeError):
            return None
        return row

    async def _inspect_attachment_session(self, session_id: str) -> dict[str, Any]:
        current = self._owner_row_current(session_id)
        if current is not None:
            return current
        try:
            return await self.starling.inspect(session_id)
        except StarlingError as exc:
            # Deleted sessions have no metadata; that is still a retained queue.
            if any(marker in str(exc).lower() for marker in (
                "session not found", "session metadata not found",
            )):
                return {"id": session_id, "active": False}
            raise

    async def _process_attachment_queue(
        self, application: Any, *, now: float | None = None,
        session_id: str | None = None, force: bool = False, notify: bool = True,
    ) -> None:
        if self.muted():
            return
        current = time.time() if now is None else now
        resolved = self.state.resolve_attachment_replies()
        targets = ([session_id] if session_id is not None else [
            *self.state.pending_attachment_sessions(), *self.state.queued_attachment_sessions()])
        targets = list(dict.fromkeys([*targets, *resolved]))
        for target in targets:
            await self._adopt_late_acknowledgments(application.bot, target)
            await self._settle_repeatable_controls(application.bot, target)
            if not await self._eligible_session(target):
                if self.registry_suspended or not self.registry_available:
                    # A shrinking registry is held for one poll (a resume
                    # looks exactly like that). Unknown is not "unavailable":
                    # wait for the confirmed list, then follow or mark.
                    continue
                successor = await self._follow_resumed_queue(target)
                if successor is None:
                    self.state.mark_attachment_session_unavailable(target, tr(
                        "bridge.queue.duplicate" if target in self.duplicate_sessions
                        else "session_unavailable_saved"))
                    continue
                if session_id == target:
                    session_id = successor
                target = successor
            if session_id is not None and session_id != target:
                continue
            await self._deliver_question_inputs(application.bot, target)
            intents = self.state.pending_attachment_downloads(target, now=current, force=force)
            if intents:
                self.attachment_idle_passes.pop(target, None)  # a due download is work too
            downloads = [asyncio.create_task(self._download_attachment(application.bot, item)) for item in intents]
            running = {item["id"]: task for item, task in zip(intents, downloads)}
            try:
                progressed = await self._deliver_attachments(target, now=current, force=force, bot=application.bot)
                pending = set(downloads)
                wake = self.attachment_wakes.setdefault(target, asyncio.Event())
                while pending:
                    for item in self.state.pending_attachment_downloads(target, force=force):
                        # A due retry starts now: a long neighbour must not hold it. A forced
                        # pass has no pause between attempts, so it runs each item only once.
                        previous = running.get(item["id"])
                        if previous is None or (previous.done() and not force):
                            downloads.append(asyncio.create_task(self._download_attachment(application.bot, item)))
                            running[item["id"]] = downloads[-1]
                            pending.add(downloads[-1])
                    wake.clear()
                    awakened = asyncio.create_task(wake.wait())
                    try:
                        deadline = self.state.attachment_next_wake(target)
                        # A pass that found nothing to send must not spin on a
                        # deadline that is already due: 18.11 this loop ran 250
                        # thousand empty passes overnight. Completed downloads
                        # and intake wake this wait at once regardless.
                        timeout = min(1.0, max(0.05 if progressed else 0.5,
                                               (deadline or time.time() + 1) - time.time()))
                        done, _ = await asyncio.wait(
                            pending | {awakened}, timeout=timeout,
                            return_when=asyncio.FIRST_COMPLETED,
                        )
                        for completed in done - {awakened}:
                            pending.discard(completed)
                            await completed
                    finally:
                        awakened.cancel()
                        await asyncio.gather(awakened, return_exceptions=True)
                    progressed = await self._deliver_attachments(
                        target, now=time.time() if now is None else current, force=force, bot=application.bot,
                    )
            finally:
                for download in downloads:
                    if not download.done():
                        download.cancel()
                await asyncio.gather(*downloads, return_exceptions=True)
        if notify:
            await self._sync_delivery_signals(application.bot)
            if not self.muted():
                await self._update_attachment_summaries(application.bot)

    @staticmethod
    def _claude_identity(info: dict | None) -> tuple[str, str]:
        claude = (info or {}).get("claude") or {}
        return (str(claude.get("sessionId") or ""),
                str(claude.get("transcript") or claude.get("expectedTranscript") or ""))

    @staticmethod
    def _delivery_needs_owner(exc: Exception) -> bool:
        error = str(exc).casefold()
        return any(marker in error for marker in (
            "modal", "input is not empty", "prompt is unavailable",
            "ждёт ответа на вопрос", tr("session_waiting_question").casefold(),
        ))  # A stopped or unavailable session is an outage, not the owner's move:
            # it keeps the growing backoff instead of a 3 s poll all night.

    async def _delivery_failure_reason(
        self, session_id: str, exc: Exception, previous_error: str = "",
    ) -> str:
        error = _redact_secrets(str(exc), self.config.telegram_bot_token)
        if any(marker in error.lower() for marker in ("modal", "input is not empty", "prompt is unavailable")):
            reason = tr("claude_blocked_input")
            # The screenshot explains this blocker once; terminal animation is
            # not a new decision and must not rewrite the same card each poll.
            if previous_error.startswith(reason + "\n"):
                return previous_error
            try:
                screen = await asyncio.wait_for(self.starling.capture(session_id, lines=120), timeout=0.5)
            except Exception:
                screen = tr('bridge.screen.unavailable')
            screen = _redact_secrets(screen, self.config.telegram_bot_token)
            return f"{reason}\n{screen[:3200]}"
        return error

    async def _adopt_late_acknowledgments(self, bot: Any, session_id: str, *, target: str = "") -> bool:
        """Settle late receipts. A failed check withholds permission to resend."""
        fast = getattr(self.starling, "fast", None) or self.receipt_reader
        if not hasattr(fast, "outcome"):
            return False
        checked = True
        settled = False
        for delivery in self.state.uncertain_session_deliveries(session_id):
            if target and delivery["id"] != target:
                continue
            # The hook row lives in the journal of the session that received
            # the paste, also after the queue followed a resume elsewhere.
            pasted_into = str(delivery.get("sent_session_id") or session_id)
            since = float(delivery.get("sent_at") or delivery.get("created_at") or 0)
            if self.state.is_control_delivery(delivery["id"]) and await self._settle_linked_control(
                    bot, session_id, pasted_into, delivery):
                settled = True
                continue
            prompt = str(delivery.get("prompt") or "")
            try:
                outcome = await asyncio.to_thread(fast.outcome, pasted_into, delivery["id"], prompt, since)
            except Exception:
                checked = False
                logger.warning("Late acknowledgment check failed", exc_info=True)
                continue
            is_quiet = str(delivery.get("last_error") or "").startswith(QUEUED_REASON)
            if outcome == "waiting":
                if not is_quiet:
                    self.state.set_uncertain_reason(delivery["id"], QUEUED_REASON)
                    settled = True
            elif outcome == "delivered":
                if self.state.resolve_uncertain_attachment(delivery["id"], "delivered"):
                    logger.info("Uncertain send to %s confirmed late", session_id)
                    settled = True
            elif outcome == "unsent":
                # Proof, not a guess: the text never entered, so it goes again.
                if self.state.resolve_uncertain_attachment(delivery["id"], "resend", proven=True):
                    logger.info("Unsent text for %s goes again", session_id)
                    settled = True
            elif is_quiet and (outcome == "lost" or time.time() > since + LATE_ACK_SECONDS):
                # Queued, but the hook never came: now it needs the owner's check.
                self.state.set_uncertain_reason(delivery["id"], tr('bridge.queue.no_ack'))
                settled = True
        if settled and bot is not None:
            await self._sync_delivery_signals(bot)
            await self._update_attachment_summaries(bot)
        return checked

    async def _settle_linked_control(self, bot: Any, session_id: str, sent_to: str, delivery: dict) -> bool:
        """The mod kept the result of a command whose bridge did not live to read it."""
        fast = getattr(self.starling, "fast", None)
        if bot is None or not hasattr(fast, "link_result"):
            return False  # the pass at startup has nobody to tell; the next one has
        answer = await asyncio.to_thread(fast.link_result, sent_to, delivery["id"])
        if answer.get("phase") not in {"done", "refused", "failed"}:
            return False
        try:
            payload = json.loads(delivery.get("prompt") or "")
            kind, value = str(payload["kind"]), str(payload.get("value") or "")
        except (ValueError, KeyError, TypeError, AttributeError):
            return False
        if not self.state.resolve_uncertain_attachment(delivery["id"], "delivered"):
            return False
        await asyncio.to_thread(fast.forget_link_result, sent_to, delivery["id"])
        logger.info("Command /%s in %s settled by its saved result", kind, session_id)
        await self._report_linked_control(bot, session_id, kind, value, answer)
        return True

    async def _settle_repeatable_controls(self, bot: Any, session_id: str) -> bool:
        """Let the queue pass a /model or /effort whose proof never came.

        23.12: Claude ran /model 2.5 minutes after Enter. The one check made
        after 15 seconds saw no composer, and the unknown outcome then held
        three hours of messages. Repeat that check until the composer is free:
        by then the command has run or is gone, and running it again would
        change nothing. Texts and other commands still wait for the owner.
        """
        settled = False
        for delivery in self.state.uncertain_session_deliveries(session_id):
            if not self.state.is_control_delivery(delivery["id"]):
                continue  # the owner may well send JSON as text
            try:
                kind = json.loads(delivery.get("prompt") or "").get("kind")
            except (ValueError, AttributeError):
                continue  # a text or file prompt, not a control command
            if kind not in {"model", "effort"}:
                continue
            now = time.monotonic()
            if now < self.control_rechecks.get(delivery["id"], 0.0):
                continue
            self.control_rechecks[delivery["id"]] = now + CONTROL_RECHECK_SECONDS
            if not await self._control_left_composer_ready(session_id):
                continue
            if not self.state.resolve_uncertain_attachment(delivery["id"], "delivered"):
                continue
            self.control_rechecks.pop(delivery["id"], None)
            settled = True
            logger.warning("Control /%s in %s never confirmed; composer is free, queue resumed", kind, session_id)
            chat_id = self.state.owner_chat()
            if bot is None or chat_id is None:
                continue
            try:
                await self._session_send(bot, session_id, bot.send_message, chat_id=chat_id, text=tr(
                    'bridge.control.unconfirmed_notice', control_kind=kind, detail=tr('bridge.control.no_answer_in_time')))
            except TelegramError:
                logger.warning("Control notice failed for delivery %s", delivery["id"], exc_info=True)
        if settled and bot is not None:
            await self._sync_delivery_signals(bot)
            await self._update_attachment_summaries(bot)
        return settled

    def _settle_compacted_controls(self, session_id: str, compacted_at: float) -> bool:
        """Mark /compact sends left unknown before this compaction as delivered."""
        settled = False
        for delivery in self.state.uncertain_session_deliveries(session_id):
            if not self.state.is_control_delivery(delivery["id"]):
                continue  # the owner may well send JSON as text
            try:
                kind = json.loads(delivery.get("prompt") or "").get("kind")
            except (ValueError, AttributeError):
                continue  # a text or file prompt, not a control command
            sent_at = float(delivery.get("sent_at") or 0)
            if (kind == "compact" and 0 < sent_at <= compacted_at
                    and self.state.resolve_uncertain_attachment(delivery["id"], "delivered")):
                logger.info("Queued /compact for %s confirmed by PostCompact", session_id)
                settled = True
        return settled

    def _announced_compaction_is_off(self, session_id: str) -> bool:
        """Claude Code announced an automatic compaction and is free without having made it.

        It announces in the very second a turn ends, and then the status never changes
        again. An automatic compaction runs inside a turn, so a free Claude makes none.
        The mark names one announcement: a later /compact puts its own time in its place.
        """
        pending = self.state.get_setting(f"compact_pending:{session_id}")
        if not pending or pending != self.state.get_setting(f"compact_automatic:{session_id}"):
            return False
        claude = ((self.live_owners or {}).get(session_id) or {}).get("claude") or {}
        if time.time() <= float(pending) + 10 or not claude_is_free(claude):
            return False
        self.state.set_setting(f"compact_pending:{session_id}", "0")
        logger.info("Compaction of %s was announced and not made", session_id)
        return True

    def _compaction_holds_delivery(self, session_id: str) -> bool:
        """A paste during /compact is queued by Claude Code and acknowledged late."""
        try:
            started_at = float(self.state.get_setting(f"compact_pending:{session_id}") or "0")
        except ValueError:
            return False
        if not (0 < started_at and time.time() - started_at < 600):
            # Never hold the queue long on a missing PostCompact.
            return False
        # 30.11 an automatic compaction announced itself (PreCompact) and
        # never happened: no PostCompact ever comes. Claude turning free after
        # the start means it is not compacting any more.
        claude = ((self.live_owners or {}).get(session_id) or {}).get("claude") or {}
        try:
            changed = float(claude.get("statusUpdatedAt") or 0) / 1000
        except (TypeError, ValueError):
            changed = 0.0
        if self._announced_compaction_is_off(session_id):
            return False
        if claude_is_free(claude) and changed > started_at + 5:
            self.state.set_setting(f"compact_pending:{session_id}", "0")
            logger.warning("Compaction of %s ended without PostCompact; queue released", session_id)
            return False
        return True

    async def _deliver_attachments(self, session_id: str, *, now: float, force: bool, bot: Any = None) -> bool:
        """True when a delivery was attempted; callers pace idle passes by it."""
        # Serialize sends separately; network I/O must not hold the session lock
        # needed by Stop, questions, and other control commands.
        attempted = False
        async with self.attachment_send_locks[session_id]:
            for _ in range(2):
                async with self.session_locks[session_id]:
                    if (self.muted() or self._compaction_holds_delivery(session_id)
                            or self._held_for_conversation(session_id)):
                        break
                    delivery = self.state.prepare_attachment_delivery(session_id, now=now, force=force)
                    if delivery is None:
                        break
                    attempted = True
                    # Startup may have found an active sender or unavailable
                    # receipt. Recheck this frozen chunk before claiming it;
                    # migration preserves started receipts and replaces only
                    # proven unstarted legacy bytes with a fresh delivery id.
                    if self.state.migrate_pending_attachment_prompts(
                            self.starling_state_root, delivery_id=delivery["id"]):
                        delivery = self.state.prepare_attachment_delivery(session_id, now=now, force=force)
                        if delivery is None:
                            break
                    if delivery.get("kind") == "control" and bot is None:
                        break
                if delivery.get("kind") == "control":
                    await self._deliver_control(delivery, bot)
                    continue
                if bot is not None:
                    # The actual payload boundary now exists. Bind one queued
                    # receipt before a fast send can finish; confirmation edits
                    # that same line, including chunks split by size or count.
                    receipt_task = asyncio.create_task(self._sync_delivery_signals(bot, delivery_id=delivery["id"]))
                    self.receipt_tasks.add(receipt_task)
                    receipt_task.add_done_callback(self.receipt_tasks.discard)
                    receipt_task.add_done_callback(self._attachment_task_finished)
                    # Telegram is advisory. A slow request continues under the
                    # same receipt lock, without cancellation and duplicate send,
                    # while the actual paste proceeds after a bounded head start.
                    await asyncio.wait({receipt_task}, timeout=0.5)
                previous_cursor = None
                prepared_cursor = None
                send_started = False
                owner_before = self._claude_identity((self.live_owners or {}).get(session_id))
                cursor_before = self.state.cursor(session_id)
                try:
                    info = await self._inspect_attachment_session(session_id)
                    if not info.get("active"):
                        raise StarlingError(tr('bridge.queue.stopped'))
                    generation = lambda row: (str((row or {}).get("claude_session_id") or ""),
                                              str((row or {}).get("transcript_path") or ""))
                    if (self._claude_identity((self.live_owners or {}).get(session_id)) != owner_before
                            or generation(self.state.cursor(session_id)) != generation(cursor_before)):
                        raise StarlingError(tr('bridge.queue.session_changed'))
                    # Establish the existing outbound watermark before a fast
                    # answer can arrive, without holding the control-plane lock.
                    await self._baseline_session(info)
                    after_baseline = self.state.cursor(session_id)
                    inspected = info.get("claude") or {}
                    if (generation(after_baseline) != generation(cursor_before)
                            and generation(after_baseline) != (str(inspected.get("sessionId") or ""),
                                                                str(inspected.get("transcript") or ""))):
                        raise StarlingError(tr('bridge.queue.session_changed'))
                    cursor_before = after_baseline
                    async with self.session_locks[session_id]:
                        owner_now = self._claude_identity((self.live_owners or {}).get(session_id))
                        cursor_now = self.state.cursor(session_id)
                        generation = lambda row: (str((row or {}).get("claude_session_id") or ""),
                                                  str((row or {}).get("transcript_path") or ""))
                        if owner_now != owner_before or generation(cursor_now) != generation(cursor_before):
                            raise StarlingError(tr('bridge.queue.session_changed'))
                        if any(question.get("session_id") == session_id for question in self.state.pending_questions()):
                            raise StarlingError(tr('session_waiting_question'))
                        if self.muted():
                            raise StarlingError(tr('bridge.queue.bridge_off'))
                        # A clear/reassign may have run while inspect was in flight.
                        if not self.state.attachment_delivery_pending(session_id, delivery["id"]):
                            continue
                        previous_cursor = self.state.cursor(session_id)
                        self._prepare_attachment_cursor(session_id, info)
                        prepared_cursor = self.state.cursor(session_id)
                        if not self.state.start_attachment_delivery(delivery["id"], now=now):
                            self._restore_cursor(session_id, previous_cursor)
                            continue
                    # No I/O between the durable claim and the actual insert.
                    send_started = True
                    await self.starling.send(
                        session_id, delivery["prompt"], delivery_id=delivery["id"],
                        **({"conversation": delivery["conversation"]} if delivery.get("conversation") else {}))
                except Exception as exc:
                    if not send_started:
                        reason = _redact_secrets(str(exc), self.config.telegram_bot_token).split("\n", 1)[0]
                        logger.warning("Attachment delivery preparation failed for %s: %s",
                                       session_id, reason[:300])
                    error = await self._delivery_failure_reason(
                        session_id, exc, str(delivery.get("last_error") or ""),
                    )
                    async with self.session_locks[session_id]:
                        if prepared_cursor is not None and self.state.cursor(session_id) == prepared_cursor:
                            self._restore_cursor(session_id, previous_cursor)
                        if not send_started and not self.state.attachment_delivery_pending(session_id, delivery["id"]):
                            # A new recipient may already be inserting this id;
                            # stale preflight failure cannot reset its claim.
                            continue
                        needs_owner = self._delivery_needs_owner(exc)
                        if needs_owner and error != delivery.get("last_error"):
                            self.attachment_tui_class.pop(session_id, None)
                        self.state.finish_attachment_delivery(
                            delivery["id"], error, now=now, session_id=session_id,
                            blocked=needs_owner,
                            # Only the spawn-specific error proves no helper
                            # ran; a later pipe OSError may follow a paste.
                            uncertain=(send_started and not isinstance(exc, StarlingNotSent) and not (
                                "prompt was not sent" in str(exc).lower()
                            )),
                        )
                    break
                else:
                    async with self.session_locks[session_id]:
                        # Rows reassigned while the send was in flight stay pending.
                        self.state.finish_attachment_delivery(delivery["id"], now=now, session_id=session_id)
        if bot is not None and not self.muted():
            await self._ask_conversation(bot, session_id)
        if attempted:
            self.attachment_idle_passes.pop(session_id, None)
        return attempted

    def _wake_composer(self, application: Any, session_id: str) -> None:
        # Restoring focus can unblock a paste. It says nothing about other
        # failures, download backoff or any message further down the queue.
        head = self.state.attachment_queue_head(session_id)
        if head and str(head["last_error"] or "").startswith((
            tr("claude_blocked_input"), tr("bridge.control.tui_busy"), tr("transport.paste_chip"),
        )):
            self._wake_attachment_retry(application, session_id, head)
        else:
            self._schedule_attachment_queue(application, session_id=session_id, wake=True)

    def _wake_attachment_retry(self, application: Any, session_id: str, head: dict | None) -> None:
        if head and self.state.release_attachment_retry(session_id, head["id"]):
            self.attachment_idle_passes.pop(session_id, None)
            self._schedule_attachment_queue(application, session_id=session_id, wake=True)

    def _wake_recovered_attachment_queues(self, application: Any) -> None:
        """Use registry and journal changes to bring forward a sleeping retry."""
        if self.registry_suspended or not self.registry_available:
            return
        owners = self.live_owners or {}
        observed = {sid: value for sid, value in self.attachment_recovery_seen.items()
                    if sid in owners and sid in self.attachment_tasks}
        for session_id in tuple(self.attachment_timers):
            info = owners.get(session_id)
            head = self.state.attachment_queue_head(session_id)
            if not head or head["status"] not in {"pending", "blocked"} or not head["last_error"]:
                continue
            if not info:
                if self._resumed_successor(session_id, owners) is not None:
                    # Let the normal worker verify and follow the conversation.
                    self._schedule_attachment_queue(application, session_id=session_id, wake=True)
                continue
            claude = info.get("claude") or {}
            identity = (claude.get("sessionId"), claude.get("transcript"))
            idle = claude_is_free(claude)
            journal = ()
            if (tr("transport.journal_unavailable") in head["last_error"]
                    and re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id)):
                path = self.starling_state_root / "sessions" / "deliveries" / session_id / "prompts.jsonl"
                journal = self._path_signature(path, content=True)
            signature = (identity, idle, journal)
            previous = self.attachment_recovery_seen.get(session_id)
            observed[session_id] = signature
            if previous is None:
                recovered = (head["last_error"] in {tr("session_unavailable_saved"), tr("bridge.queue.stopped"),
                                                    tr("bridge.queue.duplicate")}
                             or (bool(identity[1]) and head["last_error"] == tr("claude_not_ready_for_files"))
                             or bool(journal))
            else:
                recovered = ((bool(identity[1]) and identity != previous[0])
                             or (idle and not previous[1]) or (bool(journal) and journal != previous[2]))
            if recovered:
                self._wake_attachment_retry(application, session_id, head)
        self.attachment_recovery_seen = observed

    async def _attachment_worker(self, application: Any, session_id: str, *, force: bool = False) -> None:
        try:
            if self.state.closed:
                return
            await self._process_attachment_queue(
                application, session_id=session_id, force=force, notify=False,
            )
            await self._sync_delivery_signals(application.bot)
            self._schedule_attachment_summary(application.bot)
        finally:
            self.attachment_tasks.pop(session_id, None)
            if not self.attachment_stopping and not self.state.closed and not self.muted():
                deadline = self.state.attachment_next_wake(session_id)
                if deadline is not None:
                    # A watch pass never cancels this deadline. Intake explicitly
                    # wakes the recipient when another download becomes ready.
                    delay = max(0.05, deadline - time.time())
                    # Same guard for the timer: three quick empty passes, then
                    # a growing pause. A new message cancels the timer itself.
                    # Only a deadline that was already due and still produced
                    # no attempt counts; a retry time in the future is honoured.
                    if deadline <= time.time():
                        idle = self.attachment_idle_passes.get(session_id, 0) + 1
                        self.attachment_idle_passes[session_id] = idle
                        delay = max(delay, attachment_idle_backoff(idle))
                    else:
                        self.attachment_idle_passes.pop(session_id, None)
                    if not (self.live_owners or {}).get(session_id):
                        delay = max(5.0, delay)
                    if self.state.pending_attachment_downloads(session_id, force=True):
                        delay = max(delay, float(self.state.get_setting("attachment_download_retry_at") or 0) - time.time())
                    timer = self.attachment_timers.pop(session_id, None)
                    if timer is not None:
                        timer.cancel()
                    self.attachment_timers[session_id] = asyncio.get_running_loop().call_later(
                        delay, lambda: self._schedule_attachment_queue(
                            application, session_id=session_id, wake=True,
                        ),
                    )

    def _schedule_attachment_summary(self, bot: Any) -> None:
        if self.attachment_summary_task is None or self.attachment_summary_task.done():
            self.attachment_summary_task = asyncio.create_task(self._update_attachment_summaries(bot))
            self.attachment_summary_task.add_done_callback(self._attachment_task_finished)

    def _schedule_attachment_queue(
        self, application: Any, *, session_id: str | None = None, force: bool = False,
        wake: bool = False,
    ) -> None:
        if self.state.closed or self.attachment_stopping or self.muted():
            return
        resolved = self.state.resolve_attachment_replies()
        targets = list(dict.fromkeys([*([session_id] if session_id is not None else [
            *self.state.pending_attachment_sessions(), *self.state.queued_attachment_sessions()]), *resolved]))
        for target in targets:
            timer = self.attachment_timers.get(target)
            if timer is not None:
                if not wake and not force:
                    continue
                timer.cancel()
                self.attachment_timers.pop(target, None)
            task = self.attachment_tasks.get(target)
            if task is None or task.done():
                task = asyncio.create_task(self._attachment_worker(application, target, force=force))
                self.attachment_tasks[target] = task
                task.add_done_callback(self._attachment_task_finished)
            elif wake or force:
                self.attachment_wakes.setdefault(target, asyncio.Event()).set()
        self._schedule_attachment_summary(application.bot)
        if time.time() >= self.attachment_prune_at:
            self.state.prune_attachment_history()
            self.attachment_prune_at = time.time() + 3600

    @staticmethod
    def _attachment_task_finished(task: asyncio.Task[None]) -> None:
        if not task.cancelled() and task.exception() is not None:
            logger.error("Attachment worker failed", exc_info=task.exception())

    async def _stop_attachment_tasks(self) -> None:
        self.attachment_stopping = True
        for timer in self.attachment_timers.values():
            timer.cancel()
        self.attachment_timers.clear()
        tasks = [*self.attachment_tasks.values(), *self.receipt_tasks, *self.control_tasks]
        if self.attachment_summary_task is not None:
            tasks.append(self.attachment_summary_task)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.attachment_tasks.clear()
        self.attachment_wakes.clear()
        self.attachment_summary_task = None

    @staticmethod
    def _quarantine_text(update_id: int, record: dict) -> str:
        payload = record.get("update") or {}
        message = payload.get("message") or payload.get("edited_message") or {}
        callback = payload.get("callback_query") or {}
        content = message.get("text") or message.get("caption") or callback.get("data") or tr('bridge.quarantine.attachment')
        return (tr('bridge.quarantine.card', update_id=update_id, content=str(content)[:1000]))

    def _attachment_waiting(self, session_id: str) -> list[dict]:
        return [
            item for item in self.state.attachment_items(session_id=session_id)
            if not item["removed"] and item["status"] in {"pending", "blocked", "inserting", "failed", "uncertain"}
        ]

    def _incoming_queue_reason(self, head: dict, info: dict | None) -> tuple[str, str | None]:
        error = str(head["last_error"] or "")
        detail = redact(_redact_secrets(error, self.config.telegram_bot_token)).strip().partition("\n")[0][:320]
        status = head["status"]
        if status == "uncertain":
            if error.startswith(QUEUED_REASON):
                return tr("bridge.queue.diagnostic.claude_queued"), None
            return tr("bridge.queue.diagnostic.uncertain"), "clear"
        if status == "inserting":
            return tr("bridge.queue.diagnostic.inserting"), None
        if status == "failed":
            return tr("bridge.queue.diagnostic.failed", reason=detail).rstrip(), "clear"
        if self.muted():
            return tr("bridge.queue.paused_saved"), "clear"
        if not head["session_id"]:
            return tr("bridge.queue.diagnostic.no_recipient"), "clear"
        if ((info is not None and info.get("active") is False)
                or error in {tr("session_unavailable_saved"), tr("bridge.queue.stopped")}):
            return tr("bridge.queue.diagnostic.stopped"), "clear"
        if head["inbox_only"]:
            return tr("bridge.queue.diagnostic.inbox"), "clear"
        if head["question_route"]:
            return tr("bridge.queue.diagnostic.question"), "clear"
        if head["download_status"] != "ready":
            return (detail, "clear") if detail else (tr("bridge.queue.diagnostic.download"), None)
        if error.startswith(tr("claude_blocked_input")):
            return tr("bridge.queue.diagnostic.composer"), "probe"
        if error == tr("claude_not_ready_for_files") or "prompt journal" in error.casefold():
            return tr("bridge.queue.diagnostic.journal"), "probe"
        if detail:
            return detail, "probe"
        tui = (info or {}).get("tui")
        if isinstance(tui, dict) and tui.get("class") in {
                "waiting", "trust", "hook-wait", "unknown-modal", "paste-chip"}:
            return tr("bridge.queue.diagnostic.composer"), "probe"
        return tr("bridge.queue.diagnostic.pending"), "probe"

    @staticmethod
    def _queue_age(rows: list[dict]) -> str:
        return datetime.fromtimestamp(min(row["created_at"] for row in rows), timezone.utc).strftime(
            "%Y-%m-%d %H:%M UTC",
        )

    @staticmethod
    def _queue_error_id(head: dict) -> str:
        return hashlib.sha256(str(head["last_error"] or "").encode()).hexdigest()

    def _queue_diagnostic(
        self, session_id: str, info: dict | None = None,
    ) -> tuple[str, InlineKeyboardMarkup | None]:
        waiting = self._attachment_waiting(session_id)
        outgoing = self.state.deliveries(session_id)
        outgoing_paused = self.state.get_setting("delivery_paused") == "1"
        lines = []
        button = None
        if waiting:
            head = self.state.attachment_queue_head(session_id) or waiting[0]
            reason, action = self._incoming_queue_reason(head, info)
            lines.append(tr("bridge.queue.diagnostic.incoming", count=len(waiting), since=self._queue_age(waiting),
                            reason=reason))
            if action is not None:
                token = self.state.status_action(f"attachment_diagnostic_{action}", {
                    "session_id": session_id,
                    "head_id": head["id"],
                    "error_id": self._queue_error_id(head),
                    **({"item_ids": [item["id"] for item in waiting]} if action == "clear" else {}),
                })
                button = InlineKeyboardButton(tr(f"bridge.queue.diagnostic.{action}_button"),
                                              callback_data=f"action:{token}")
        if outgoing:
            issue = next((row for row in outgoing if row["status"] in {"unknown", "failed"}), None)
            if outgoing_paused:
                reason = tr("bridge.queue.diagnostic.outgoing_paused")
            elif self.muted():
                reason = tr("bridge.queue.paused_saved")
            elif issue is not None:
                reason = tr(f"bridge.queue.diagnostic.outgoing_{issue['status']}")
            else:
                reason = tr("bridge.queue.diagnostic.pending")
            lines.append(tr("bridge.queue.diagnostic.outgoing", count=len(outgoing),
                            since=self._queue_age(outgoing), reason=reason))
            if button is None and issue is not None and not outgoing_paused and not self.muted():
                if issue["status"] == "unknown":
                    button = InlineKeyboardButton(tr("bridge.queue.diagnostic.clear_button"),
                                                  callback_data=f"delivery-skip:{issue['id']}")
                else:
                    button = InlineKeyboardButton(tr("bridge.queue.diagnostic.probe_button"),
                                                  callback_data=f"delivery-retry-failed:{issue['id']}")
        return ("\n\n".join(lines) if lines else tr("bridge.queue.diagnostic.empty"),
                InlineKeyboardMarkup([[button]]) if button is not None else None)

    async def queue(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        self.remember_chat(update)
        admission = getattr(getattr(context, "application", None), "update_queue", None)
        args = getattr(context, "args", None) or []
        if args:
            if len(args) != 2 or args[0] != "retry" or not args[1].isdigit():
                await update.effective_message.reply_text(tr('bridge.quarantine.retry_usage'))
                return
            if not isinstance(admission, AdmissionQueue):
                await update.effective_message.reply_text(tr('bridge.quarantine.retry_unavailable'))
                return
            requested = admission.request_retry(int(args[1]), context.bot)
            await update.effective_message.reply_text(
                tr('bridge.quarantine.retry_saved')
                if requested else tr('bridge.quarantine.missing'))
            return
        journal = AdmissionJournal(self.state)
        for update_id, record in journal.records():
            if record.get("status") != "quarantined" and not record.get("retry_requested"):
                continue
            await update.effective_message.reply_text(
                self._quarantine_text(update_id, record)
                if record.get("status") == "quarantined"
                else tr('bridge.quarantine.pending', update_id=update_id))
            # A document keeps long texts, captions, replies and file IDs intact.
            # It is sent only on the owner's explicit /queue request.
            payload = io.BytesIO(json.dumps(record.get("update", {}), ensure_ascii=False, indent=2).encode())
            await update.effective_message.reply_document(
                document=payload, filename=f"telegram-update-{update_id}.json",
                caption=tr('bridge.quarantine.document', update_id=update_id))
        outgoing = self.state.deliveries()
        parts = sum(part.get("status") != "sent" for item in outgoing for part in item["payload"].get("parts", []))
        paused = self.state.get_setting("delivery_paused") == "1"
        if outgoing or paused:
            await update.effective_message.reply_text(
                tr('bridge.queue.outgoing_paused' if paused else 'bridge.queue.outgoing', parts=parts))
        batches = self.state.attachment_batches(pending_only=True)
        if not batches:
            await update.effective_message.reply_text(tr('bridge.queue.empty_attachments'))
            return
        grouped: dict[str, list[dict]] = {}
        for batch in batches:
            grouped.setdefault(str(batch["session_id"]), []).append(batch)
        for session_id, group in grouped.items():
            waiting = self._attachment_waiting(session_id)
            names = "\n".join(f"• {item['label']}" for item in waiting)
            error = next((str(item["last_error"]) for item in waiting if item["last_error"]), "")
            text = tr('bridge.queue.group', waiting=len(waiting), group=group[0]['title'], names=names)
            if self.muted():
                text = tr('bridge.queue.on_hint', text=text)
            if error:
                text += f"\n{error[:600]}"
            buttons = self._uncertain_attachment_buttons([
                delivery for batch in group
                for delivery in self.state.uncertain_attachment_deliveries(batch["id"])
            ])
            buttons.extend(list(row) for row in self._attachment_keyboard(
                session_id, failed_ids=tuple(item["id"] for item in waiting if item["status"] == "failed"),
                dead=(any(item["inbox_only"] or item["question_route"] for item in waiting)
                                  or tr('bridge.session.stopped_detail') in error.lower() or not await self._eligible_session(session_id)),
            ).inline_keyboard)
            for page in split_text(text):
                sent = await update.effective_message.reply_text(
                    page, reply_markup=InlineKeyboardMarkup(buttons),
                )
                self._record_session_message(session_id, sent)
                self.state.remember_route(sent.message_id, session_id)

    async def _attachment_action(self, update: Update, action: str, payload: dict[str, object]) -> bool:
        session_id = str(payload.get("session_id") or "")
        message = update.effective_message
        if action in {"attachment_diagnostic_probe", "attachment_diagnostic_clear"}:
            waiting = self._attachment_waiting(session_id)
            head = self.state.attachment_queue_head(session_id) or (waiting[0] if waiting else None)
            if head is None or (head["id"], self._queue_error_id(head)) != (
                    payload.get("head_id"), payload.get("error_id")):
                await self._reply_ephemeral(update, tr("bridge.queue.diagnostic.changed"), session_id=session_id)
                return True
            if action == "attachment_diagnostic_probe":
                if head["status"] == "inserting":
                    await self._reply_ephemeral(update, tr("bridge.queue.diagnostic.inserting"), session_id=session_id)
                    return True
                _, correction = self._incoming_queue_reason(head, None)
                if correction != "probe":
                    await self._reply_ephemeral(update, tr("bridge.queue.diagnostic.changed"), session_id=session_id)
                    return True
                self.state.release_attachment_retry(session_id, head["id"])
                self._schedule_attachment_queue(SimpleNamespace(bot=update.get_bot()),
                                                session_id=session_id, wake=True)
                await self._reply_ephemeral(update, tr("bridge.queue.diagnostic.probe_started"), session_id=session_id)
                return True
        if action == "attachment_resolve":
            # Cards survive /resume. The queue owns the current recipient,
            # while sent_session_id still identifies the original journal.
            delivery_id = str(payload.get("delivery_id") or "")
            session_id = self.state.attachment_recipient(delivery_id)
            if (session_id and payload.get("choice") == "resend"
                    and not await self._adopt_late_acknowledgments(update.get_bot(), session_id, target=delivery_id)):
                await self._reply_ephemeral(update, tr("bridge.queue.no_ack"), session_id=session_id)
                return False
            # No await between the database claim and its resolution. Stale
            # tokens from any version of the card cannot resolve it twice.
            target = self.state.resolve_uncertain_attachment(
                delivery_id, str(payload.get("choice") or ""),
            )
            if target is None:
                await self._reply_ephemeral(update, tr('bridge.queue.handled'), session_id=session_id)
                return True
            bot = update.get_bot()
            self._schedule_attachment_queue(SimpleNamespace(bot=bot), session_id=target, wake=True)
            await self._sync_delivery_signals(bot)
            await self._update_attachment_summaries(bot)
            await self._reply_ephemeral(update, tr('bridge.queue.decision_saved'), session_id=session_id)
            return True
        if action in {"attachment_clear", "attachment_diagnostic_clear"}:
            if action == "attachment_clear":
                waiting = self._attachment_waiting(session_id)
            else:
                original = set(payload["item_ids"])
                waiting = [item for item in waiting if item["id"] in original]
            if not waiting:
                await self._reply_ephemeral(update, tr('bridge.queue.already_empty'), session_id=session_id)
                return True
            # Freeze the confirmation boundary before Telegram I/O. Later uploads
            # must not join a delivery containing rows this confirmation removes.
            self.state.close_attachment_batches(session_id)
            group_id = f"attachment-clear:{uuid.uuid4().hex}"
            token = self.state.create_action("attachment_clear_confirm", {
                "session_id": session_id, "item_ids": [item["id"] for item in waiting],
            }, group_id=group_id)
            cancel = self.state.create_action("attachment_clear_cancel", {"session_id": session_id}, group_id=group_id)
            await self._session_reply(update, session_id,
                tr('bridge.queue.clear_confirm', waiting=len(waiting)),
                reply_markup=InlineKeyboardMarkup([[
                    InlineKeyboardButton(tr('bridge.queue.clear_button'), callback_data=f"action:{token}",
                        **self._button_style(session_id, "danger")),
                    InlineKeyboardButton(tr('bridge.action.cancel'), callback_data=f"action:{cancel}",
                        **self._button_style(session_id, "danger")),
                ]]),
            )
            return True
        if action == "attachment_clear_cancel":
            await self._reply_ephemeral(update, tr('bridge.queue.saved'), session_id=session_id)
            return True
        bot = update.get_bot()
        if action == "attachment_clear_confirm":
            async with self.session_locks[session_id]:
                self.state.clear_attachments(session_id, item_ids=[int(value) for value in payload.get("item_ids", [])])
            await self._sync_delivery_signals(bot)
            await self._update_attachment_summaries(bot)
            await self._reply_ephemeral(update, tr('bridge.queue.cleared'), session_id=session_id)
            return True
        if self.muted():
            await self._session_reply(update, session_id, tr('bridge.queue.paused_saved'))
            return False
        if action == "attachment_auto_mode_not_now":
            if not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id):
                await self._session_reply(update, session_id, tr('bridge.session.invalid'))
                return False
            try:
                # starling owns the terminal lock and revalidates every key against
                # a fresh full screen; a stale Telegram card grants no keys.
                await self.starling.auto_mode_not_now(session_id)
            except (StarlingError, OSError) as exc:
                await self._session_reply(update, session_id, tr('bridge.modal.close_failed', exc=exc))
                return False
        if action == "attachment_reassign":
            target = self.state.active_session()
            if not target or target == session_id:
                await self._session_reply(update, session_id, tr('bridge.queue.pick_other'))
                return False
            # Both locks are ordered to avoid opposite transfers deadlocking.
            first, second = sorted([session_id, target])
            async with self.session_locks[first], self.session_locks[second]:
                old = await self._inspect_attachment_session(session_id) if session_id else {}
                info = await self.starling.inspect(target)
                if not info.get("active"):
                    await self._session_reply(update, session_id, tr('bridge.queue.pick_live'))
                    return False
                # Question decisions and their Telegram receipts use a separate
                # worker lock. Never move an answer while it is being applied.
                # Recheck after all awaits; no worker can start between this
                # check and the synchronous reassignment below.
                if self.question_input_locks[session_id].locked():
                    await self._session_reply(update, session_id, tr('bridge.queue.wait_answer'))
                    return False
                waiting = []
                for item in self.state.attachment_items(session_id=session_id):
                    if item["removed"] or item["status"] not in {"pending", "blocked", "inserting", "failed", "uncertain"}:
                        continue
                    route = json.loads(item["question_route"]) if item["question_route"] else None
                    if item["status"] in {"pending", "blocked"} and route and self._question_input_applied(item, route):
                        # A restart may leave a committed question decision with
                        # an unsettled queue row. It is already delivered.
                        self.state.finish_question_input(item["id"])
                    else:
                        waiting.append(item)
                held = bool(waiting) and all(
                    (item["inbox_only"] and not item["question_route"] and item["status"] != "uncertain")
                    or (item["status"] == "failed" and item["question_route"])
                    for item in waiting)
                if old.get("active") and not held:
                    await self._session_reply(update, session_id, tr('bridge.queue.source_live'))
                    return False
                retained = self.state.reassign_attachments(session_id, target, title=str(info.get("title") or target))
            if retained:
                controls = ", ".join(dict.fromkeys(
                    str(item["label"]) for item in waiting if item["kind"] == "control"
                ))
                await self._session_reply(update, session_id,
                    tr(
                        'bridge.queue.retained_controls',
                        retained=retained,
                        controls=controls,
                        old=old.get('title') or session_id,
                        session_id=session_id,
                    )
                )
            session_id = target
        if action == "attachment_retry":
            # Only pre-snapshot cards apply to all current failures.
            ids = tuple(payload["item_ids"]) if "item_ids" in payload else None
            self.state.retry_attachments(session_id, failed_ids=ids)
            self._schedule_attachment_queue(SimpleNamespace(bot=bot), session_id=session_id, force=True)
        else:
            self._wake_composer(SimpleNamespace(bot=bot), session_id)
        return True

    def _session_inbox(self, session_id: str) -> Path:
        return self.config.inbox_dir / "attachments" / session_id

    def _drop_inbox(self, session_id: str) -> Path | None:
        batch = self.state.get_setting(f"inbox_batch:{session_id}") or ""
        if re.fullmatch(r"drop-[0-9]{8}-[0-9]{6}-[0-9a-f]{4}", batch):
            return self._session_inbox(session_id) / batch
        return None

    def _inbox_only(self, session_id: str) -> bool:
        return self.state.get_setting(f"inbox_only:{session_id}") == "1"

    def _set_inbox_only(self, session_id: str, enabled: bool) -> None:
        self.state.set_setting(f"inbox_only:{session_id}", "1" if enabled else "")
        if enabled:
            stamp = time.strftime("drop-%Y%m%d-%H%M%S")
            batch = f"{stamp}-{uuid.uuid4().hex[:4]}"
            self.state.set_setting(f"inbox_batch:{session_id}", batch)
            folder = self._session_inbox(session_id) / batch
            folder.mkdir(parents=True, exist_ok=True, mode=0o700)
            folder.chmod(0o700)

    def _inbox_count(self, session_id: str) -> int:
        folder = self._drop_inbox(session_id)
        if folder is None or not folder.is_dir():
            return 0
        return sum(1 for item in folder.iterdir() if item.is_file())

    def _inbox_keyboard(self, session_id: str) -> InlineKeyboardMarkup:
        on_token = self.state.create_action(
            "inbox", {"session_id": session_id, "mode": "on"}, ttl=900
        )
        off_token = self.state.create_action(
            "inbox", {"session_id": session_id, "mode": "off"}, ttl=900
        )
        send_token = self.state.create_action(
            "inbox", {"session_id": session_id, "mode": "send"}, ttl=900
        )
        return InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        tr('bridge.inbox.collect_button'), callback_data=f"action:{on_token}"
                    )
                ],
                [
                    InlineKeyboardButton(
                        tr('bridge.inbox.resume_button'),
                        callback_data=f"action:{off_token}",
                    )
                ],
                [
                    InlineKeyboardButton(
                        tr('bridge.inbox.send_button'), callback_data=f"action:{send_token}"
                    )
                ],
            ]
        )

    async def _show_inbox(self, update: Update, session_id: str) -> None:
        folder = self._drop_inbox(session_id)
        count = self._inbox_count(session_id)
        mode = (
            tr('bridge.inbox.collect_mode')
            if self._inbox_only(session_id)
            else tr('bridge.inbox.send_mode')
        )
        folder_line = str(folder) if folder is not None else tr('bridge.inbox.no_batch')
        await self._session_reply(update, session_id,
            tr('bridge.inbox.overview', folder_line=folder_line, count=count, mode=mode),
            reply_markup=self._inbox_keyboard(session_id),
        )

    async def _inbox_send(self, update: Update, session_id: str) -> None:
        if self.state.pending_question() is not None:
            await self._session_reply(update, session_id,
                tr('bridge.inbox.answer_first')
            )
            return
        folder = self._drop_inbox(session_id)
        count = self._inbox_count(session_id)
        if folder is None:
            await self._session_reply(update, session_id,
                tr('bridge.inbox.start_first')
            )
            return
        if count == 0:
            await self._session_reply(update, session_id,
                tr('bridge.inbox.empty_folder', folder=folder)
            )
            return
        await self._route_prompt(
            update,
            session_id,
            str(folder),
            ack_label=tr('bridge.inbox.file_count', count=count),
            switch_active=self._topic_target(update) is None,
        )

    async def inbox(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self.allowed(update):
            return
        self.remember_chat(update)
        session_id = await self._resolve_target(update)
        if not session_id:
            await update.effective_message.reply_text(
                tr('bridge.inbox.no_live')
            )
            return
        arg = (context.args[0].lower() if context.args else "")
        if arg in {"on", "drop", "collect"}:
            self._set_inbox_only(session_id, True)
        elif arg in {"off", "claude"}:
            self._set_inbox_only(session_id, False)
        elif arg in {"send", "go"}:
            await self._inbox_send(update, session_id)
            return
        elif arg and arg not in {"status", "show"}:
            await update.effective_message.reply_text(
                tr('bridge.inbox.usage')
            )
            return
        await self._show_inbox(update, session_id)

    async def file(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Send a workspace file to Telegram on explicit owner request."""
        if not self.allowed(update):
            return
        session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr('bridge.session.select_first'))
            return
        raw = " ".join(context.args).strip()
        if not raw:
            await self._reply_session(update, session_id,
                tr('bridge.file.usage')
            )
            return
        try:
            info = await self.starling.inspect(session_id)
            root = Path(str(info.get("workdir") or "")).expanduser().resolve()
            candidate = Path(raw).expanduser()
            path = (root / candidate).resolve() if not candidate.is_absolute() else candidate.resolve()
            if not path.is_relative_to(root) or not path.is_file():
                raise StarlingError(tr('bridge.file.outside_workspace'))
            if path.stat().st_size > self.config.max_attachment_bytes:
                raise StarlingError(tr('bridge.file.too_large'))
            sent = await self._send_file(
                update.get_bot(),
                update.effective_chat.id,
                path,
                filename=path.name,
                caption=path.name, session_id=session_id,
            )
            self.state.remember_route(sent.message_id, session_id)
        except (StarlingError, OSError, TelegramError) as exc:
            await self._reply_session(update, session_id, tr('bridge.file.send_failed', exc=exc))

    def _workspace_roots(self) -> tuple[Path, Path]:
        root = self.config.workspaces_dir.expanduser().resolve()
        return root, (root.parent / "worktrees").resolve()

    def _projects(self) -> dict[str, Path]:
        root, worktrees_root = self._workspace_roots()
        if not root.is_dir():
            return {}
        projects = {"~/workspaces": root}
        for path in sorted(root.iterdir(), key=lambda item: item.name.lower()):
            if path.name.startswith(".") or not path.is_dir():
                continue
            resolved = path.resolve()
            if resolved.is_relative_to(root) or resolved.is_relative_to(worktrees_root):
                projects[path.name] = resolved
        return projects

    async def _start_project(
        self,
        update: Update,
        project: str,
        *,
        title: str | None = None,
        resume_uuid: str | None = None,
    ) -> None:
        projects = self._projects()
        path = projects.get(project)
        if path is None:
            await self._reply_general(update,
                tr('bridge.project.missing', project=project)
            )
            return
        await self._start_path(
            update,
            path,
            project,
            title=title,
            resume_uuid=resume_uuid,
        )

    async def _start_path(
        self,
        update: Update,
        path: Path,
        project: str,
        *,
        title: str | None = None,
        resume_uuid: str | None = None,
    ) -> None:
        generated_title = title or (
            f"{project} · {'resume' if resume_uuid else 'Telegram'} "
            f"{time.strftime('%d.%m %H:%M')}"
        )
        try:
            path = path.expanduser().resolve()
            if not any(path.is_relative_to(root) for root in self._workspace_roots()):
                raise StarlingError(tr('bridge.project.outside_workspace'))
            info = await self.starling.new_session(
                str(path), generated_title, resume_uuid=resume_uuid
            )
            session_id = str(info["id"])
            # starling can return as soon as systemd/tmux exists, several seconds
            # before Claude publishes its PID/session/transcript registry.
            # Do not advertise a session that cannot accept the next message.
            ready = await self._inspect_ready(session_id)
            if not ready.get("active"):
                raise StarlingError(tr('bridge.session.start_interrupted', session_id=session_id))
            self._cache_live_sessions([*self.active_sessions_cache, ready])
            if not self._topic_target(update):
                self.state.set_active_session(session_id)
            self._remember_session_info(ready)
            self._subscribe_live(ready)
            await self._reply_session(
                update, session_id, tr('bridge.session.ready', generated_title=generated_title)
            )
        except (StarlingError, OSError) as exc:
            await self._reply_general(update, tr('bridge.session.start_failed', exc=exc))

    async def _run_action(
        self, update: Update, action: str, payload: dict[str, object]
    ) -> bool | None:
        action_session = str(payload.get("session_id") or payload.get("kzc_id") or "")
        if action.startswith("attachment_"):
            return await self._attachment_action(update, action, payload)
        if action in {"tui_choose", "tui_choose_confirm", "tui_choose_decline"}:
            return await self._waiting_choice_action(update, action, payload)
        if action == "menu_close":
            return await self._close_menu(update, payload)
        if action in {"conversation_send", "conversation_drop"}:
            return await self._conversation_action(update, action, payload)
        if action == "inbox":
            session_id = str(payload.get("session_id") or "")
            mode = str(payload.get("mode") or "")
            if not session_id:
                await self._reply_ephemeral(update, tr('bridge.session.deselected'), session_id=action_session)
                return
            if mode == "on":
                self._set_inbox_only(session_id, True)
                await self._show_inbox(update, session_id)
                return True
            if mode == "off":
                self._set_inbox_only(session_id, False)
                await self._show_inbox(update, session_id)
                return True
            if mode == "send":
                await self._inbox_send(update, session_id)
                return True
            await self._show_inbox(update, session_id)
            return True
        if action == "new":
            await self._start_project(update, str(payload.get("project") or ""))
            return
        if action == "resume_root":
            await self._show_resume_projects(update)
            return
        if action == "resume_project":
            project = str(payload.get("project") or "")
            projects = self._projects()
            if project not in projects:
                await self._session_reply(update, action_session,
                    tr('bridge.project.folder_gone', project=project)
                )
                return
            await self._show_resume_history(update, project)
            return
        if action == "select_session":
            session_id = str(payload.get("session_id") or "")
            try:
                info = await self.starling.inspect(session_id)
            except StarlingError:
                info = {}
            if info.get("active"):
                await self._connect_live_session(update, info)
                return
            path = Path(str(payload.get("path") or ""))
            resume_uuid = str(payload.get("uuid") or "")
            if path.is_dir() and UUID_RE.fullmatch(resume_uuid):
                await self._start_path(
                    update,
                    path,
                    str(payload.get("project") or path.name),
                    title=str(payload.get("title") or "") or None,
                    resume_uuid=resume_uuid,
                )
                return
            await self._session_reply(update, action_session,
                tr('bridge.session.transcript_gone')
            )
            return
        if action == "resume":
            path = Path(str(payload.get("path") or ""))
            if path.is_dir():
                await self._start_path(
                    update,
                    path,
                    str(payload.get("project") or path.name),
                    title=str(payload.get("title") or "") or None,
                    resume_uuid=str(payload.get("uuid") or ""),
                )
                return
            await self._start_project(
                update,
                str(payload.get("project") or ""),
                resume_uuid=str(payload.get("uuid") or ""),
            )
            return
        if action == "stop_cancel":
            return True
        if action == "stop":
            session_id = str(payload.get("session_id") or "")
            try:
                await self.starling.stop(session_id)
                # A stop confirmation does not authorize selecting another project.
                await self._reply_session(
                    update, session_id,
                    tr('bridge.session.stop_success'),
                )
            except StarlingError as exc:
                await self._reply_session(
                    update, session_id, tr('bridge.session.stop_failed', exc=exc)
                )
            return
        if action == "tui_key":
            session_id = str(payload.get("session_id") or "")
            key = str(payload.get("key") or "")
            if (
                not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id)
                or key not in TUI_KEY_LABELS
            ):
                await self._session_reply(update, action_session,
                    tr('bridge.control.invalid_key')
                )
                return False
            waiting_card = payload.get("waiting_card")
            if waiting_card:
                choice = "cancel" if payload.get("fingerprint") else key
                result = await self._apply_waiting_control(session_id, payload, choice)
                if result == 0:
                    await self._delivery_receipt(update, session_id, str(payload.get("title") or session_id))
                    return True
                await self._reply_session(update, session_id, tr(
                    "tui.waiting.stale" if result == 65 else "tui.waiting.failed"))
                return False
            try:
                info = await self.starling.inspect(session_id)
                if not info.get("active"):
                    raise StarlingError(tr('bridge.session.already_stopped'))
                await self._wait_terminal_control(update, session_id, self.starling.key(session_id, key))
            except (StarlingError, OSError) as exc:
                await self._reply_session(
                    update, session_id, tr(
                        'bridge.control.key_failed',
                        tui_key_labels=TUI_KEY_LABELS[key],
                        exc=exc,
                    )
                )
                return False
            await self._delivery_receipt(update, session_id, str(info.get("title") or session_id))
            return True
        if action == "control":
            kind = str(payload.get("kind") or "")
            value = str(payload.get("value") or "")
            session_id = str(payload.get("session_id") or "")
            if kind not in {"model", "effort"} or not session_id:
                await self._session_reply(update, action_session, tr('bridge.control.invalid_command'))
                return
            if kind == "model" and not MODEL_RE.fullmatch(value):
                await self._session_reply(update, action_session, tr('bridge.model.invalid'))
                return
            if kind == "effort" and value not in EFFORT_LEVELS:
                await self._session_reply(update, action_session, tr('bridge.effort.invalid'))
                return
            await self._queue_control_command(
                update, kind, value, session_id=session_id
            )
            return
        if action == "resume_choice":
            session_id = str(payload.get("session_id") or "")
            choice = str(payload.get("choice") or "")
            if not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id) or choice not in {
                "summary",
                "full",
                "resume",
                "new",
                "cancel",
            }:
                await self._session_reply(update, action_session,
                    tr('bridge.resume.invalid')
                )
                return
            try:
                try:
                    await self.starling.resume_choice(session_id, choice)
                finally:
                    self.tui_gate_requested.add(session_id)
            except StarlingError as exc:
                # The action token is single-use.  Allow the watcher to issue
                # a fresh, newly-bound card if the exact modal is still there.
                self.state.set_setting(f"tui_alert:{session_id}", "")
                await self._session_reply(update, action_session,
                    tr('bridge.resume.apply_failed', exc=exc)
                )
                return
            self.state.set_setting(f"tui_alert:{session_id}", "")
            message = {
                "summary": tr('bridge.resume.summary'),
                "full": tr('bridge.resume.full'),
                "resume": tr('bridge.resume.conversation'),
                "new": tr('bridge.resume.new'),
                "cancel": tr('bridge.resume.cancelled'),
            }[choice]
            # The waiting message reached Claude only now: let the queue
            # settle its send from the hook and move on.
            get_bot = getattr(update, "get_bot", None)
            if choice != "cancel" and callable(get_bot):
                self._schedule_attachment_queue(SimpleNamespace(bot=get_bot()), session_id=session_id, wake=True)
            await self._session_reply(update, action_session, message)
            return
        if action == "focus_composer":
            session_id = str(payload.get("session_id") or "")
            if not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id):
                await self._session_reply(update, action_session, tr('bridge.session.invalid'))
                return
            try:
                await self.starling.focus_composer(session_id)
            except StarlingError as exc:
                self.state.set_setting(f"tui_alert:{session_id}", "")
                self.tui_gate_requested.add(session_id)
                await self._session_reply(update, action_session, tr('bridge.control.cursor_failed', exc=exc))
                return
            self.state.set_setting(f"tui_alert:{session_id}", "")
            get_bot = getattr(update, "get_bot", None)
            if callable(get_bot):
                self._wake_composer(SimpleNamespace(bot=get_bot()), session_id)
            await self._session_reply(update, action_session, tr('bridge.control.cursor_restored'))
            return
        if action == "model_switch_choice":
            session_id = str(payload.get("session_id") or "")
            choice = str(payload.get("choice") or "")
            expected_target = str(payload.get("expected_target") or "")
            if (
                not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id)
                or choice not in {"yes", "no"}
                or not MODEL_SWITCH_TARGET_RE.fullmatch(expected_target)
            ):
                await self._session_reply(update, action_session,
                    tr('bridge.model.invalid_choice')
                )
                return
            try:
                async with self.session_locks[session_id]:
                    requested_value = str(payload.get("requested_value") or expected_target)
                    transcript_raw = str(payload.get("transcript") or "")
                    transcript = None
                    transcript_offset = 0
                    recorded_result = None
                    if choice == "yes" and transcript_raw:
                        transcript = Path(transcript_raw)
                        if not self._safe_transcript(transcript):
                            raise StarlingError(tr('bridge.audit.unsafe_transcript'))
                        try:
                            transcript_offset = int(payload.get("transcript_offset"))
                        except (TypeError, ValueError) as exc:
                            raise StarlingError(tr('bridge.audit.invalid_offset')) from exc
                        try:
                            recorded_result = await asyncio.to_thread(
                                self._model_result_from_transcript, transcript, transcript_offset
                            )
                        except ValueError as exc:
                            raise StarlingError(tr('bridge.audit.corrupt', exc=exc)) from exc
                    # A completed, audited command needs no screen fallback.
                    # Otherwise pin the screen before the confirmation key.
                    previous_pane = (
                        await self.starling.capture(session_id, 45)
                        if choice == "yes" and recorded_result is None else ""
                    )
                    before_info = await self.starling.inspect(session_id)
                    before_snapshot = self._snapshot_for_info(before_info)
                    previous_capture = captured_at(before_snapshot) if before_snapshot else None
                    busy = bool(payload.get("busy")) or (
                        not claude_is_free(before_info.get("claude"), default="idle")
                        or self._tui_looks_busy(previous_pane)
                    )
                    if choice == "yes":
                        await self._audit_control_result(
                            session_id, "model", expected_target, transcript, transcript_offset,
                            requested_value=requested_value,
                            exact_request=bool(payload.get("requested_exact")),
                        )
                    sent_at = time.time()
                    helper_error: StarlingError | None = None
                    try:
                        await self.starling.model_switch_choice(
                            session_id, choice, expected_target
                        )
                    except StarlingError as exc:
                        helper_error = exc
                    self.state.set_setting(f"tui_alert:{session_id}", "")
                    if choice == "no":
                        if helper_error is not None:
                            raise helper_error
                        await self._session_reply(update, action_session,
                            tr('bridge.model.cancelled')
                        )
                        return

                    if transcript is not None:
                        success, result = await self._wait_model_transcript_result(
                            transcript, transcript_offset, expected_target,
                            session_id=session_id, previous_pane=previous_pane,
                            previous_capture=previous_capture, sent_at=sent_at,
                            previous_model=model_name(before_snapshot) if before_snapshot else None,
                            requested_value=requested_value,
                            exact_request=bool(payload.get("requested_exact")),
                            require_audit=not busy,
                        )
                    else:
                        if helper_error is not None:
                            raise helper_error
                        success, result = await self._wait_control_result(
                            session_id, "model", expected_target,
                            previous_pane=previous_pane,
                            previous_capture=previous_capture, sent_at=sent_at,
                            previous_model=model_name(before_snapshot) if before_snapshot else None,
                            exact_display=True, require_audit=not busy,
                        )
                    if not success:
                        raise StarlingError(result)
                    if helper_error is not None:
                        current = await self.starling.inspect(session_id)
                        tui = (
                            current.get("tui")
                            if isinstance(current.get("tui"), dict)
                            else {}
                        )
                        if str(tui.get("class") or "") == "model-switch-choice":
                            current_target = str(tui.get("target") or "")
                            raise StarlingError(
                                tr(
                                    'bridge.model.dialog_changed',
                                    current_target=current_target or tr('bridge.model.other'),
                                )
                            )
                    verification_capture = previous_capture
                    if recorded_result is not None:
                        # Reconciliation of an already completed command must
                        # not hide a later model change behind the click-time
                        # baseline: compare with the original card snapshot.
                        saved_capture = payload.get("previous_capture")
                        verification_capture = (
                            float(saved_capture)
                            if isinstance(saved_capture, (int, float)) else None
                        )
                    verified = await self._verify_model_snapshot(
                        session_id,
                        expected_target,
                        verification_capture,
                        exact_display=True,
                    )
                    if verified is False:
                        raise StarlingError(tr('bridge.model.status_mismatch'))
                    if helper_error is not None:
                        result = tr('bridge.model.already_switched', expected_target=expected_target)
                    if busy:
                        result = tr('bridge.model.next_reply', result=result)
                    audited = await self._audit_control_result(
                        session_id, "model", expected_target, transcript, transcript_offset,
                        requested_value=requested_value,
                        exact_request=bool(payload.get("requested_exact")),
                    )
                    if not busy and not audited:
                        raise StarlingError(tr('bridge.audit.no_command'))
            except (StarlingError, OSError) as exc:
                # The action token is one-shot. If the exact modal survived a
                # stale/racing callback, let the watcher bind a fresh card.
                self.state.set_setting(f"tui_alert:{session_id}", "")
                detail = str(exc)
                await self._session_reply(update, action_session,
                    detail if tr('bridge.audit.unknown_marker') in detail.casefold()
                    else tr('bridge.model.confirm_failed', detail=detail)
                )
                return
            await self._session_reply(update, action_session, result)
            return
        if action == "topic_dismiss":
            chat = self.state.owner_chat()
            if chat is not None:
                self.state.remove_topic_now(chat, str(payload.get("session_id") or ""))
                self.topic_registry_poll = None
            return True
        if action == "history":
            session_id = str(payload.get("session_id") or "")
            page = int(payload.get("page") or 0)
            full = bool(payload.get("full"))
            if not session_id or page < 0 or page > 10000:
                await self._session_reply(update, action_session, tr('bridge.history.invalid_page'))
                return
            await self._show_history(update, session_id, page=page, full=full)
            return
        if action == "permission":
            event_id = str(payload.get("event_id") or "")
            decision = str(payload.get("decision") or "deny")
            event_name = str(payload.get("event_name") or "")
            expires_at = float(payload.get("expires_at") or 0)
            late_retry = (
                event_name == "PermissionDenied"
                and decision == "allow"
                and bool(payload.get("approval_key"))
                and time.time() <= expires_at + self.LATE_RETRY_SECONDS
            )
            if time.time() > expires_at and not late_retry:
                await self._session_reply(update, action_session,
                    tr('bridge.permission.expired')
                )
                return False
            if time.time() > expires_at and late_retry:
                # Хук уже вернул отказ; разрешение выписывает сам мост, а Claude
                # получает указание повторить дословно.
                return await self._late_exact_retry(update, payload)
            try:
                won = write_decision(self.config.decisions_dir, event_id, decision)
                # Publishing a decision is not proof that the waiting hook
                # consumed it. Give the hook a bounded opportunity to ack, and
                # retain the exact-retry button if the process disappeared.
                receipt = load_event(self.config.decisions_dir / f"{event_id}.json") or {}
                if decision == "allow" and receipt.get("status") == "published":
                    for _ in range(4):
                        await asyncio.sleep(0.15)
                        receipt = load_event(self.config.decisions_dir / f"{event_id}.json") or {}
                        if receipt.get("status") != "published":
                            break
                if decision == "allow" and receipt.get("granted") is not True:
                    await self._session_reply(update, action_session,
                        tr('bridge.permission.retry_after_window') if event_name == "PermissionDenied"
                        else tr('bridge.permission.request_again')
                    )
                    return False
                self.state.invalidate_action_group(f"permission:{event_id}")
                self._card_answered(event_id)
                if decision == "allow":
                    accepted = tr('bridge.permission.granted')
                    if event_name == "PermissionDenied":
                        told = await self._tell_claude_to_retry(payload, update)
                        accepted = (
                            tr('bridge.permission.retry_queued') if told else tr('bridge.permission.prompt_failed')
                        )
                    notice = await self._session_reply(update, action_session, accepted)
                    self._mark_dismissable(update, notice)
                else:
                    await self._reply_ephemeral(update,
                        tr('bridge.permission.denied') if won else
                        tr('bridge.permission.already_answered'), session_id=action_session
                    )
                    self._mark_dismissable(update)
                return True
            except (OSError, ValueError) as exc:
                await self._session_reply(update, action_session, tr('bridge.permission.decision_failed', exc=exc))
                return False
        if action in {
            "question_answer", "question_custom", "question_cancel",
            "elicitation_reply", "elicitation_cancel",
        }:
            current = self._current_question(payload)
            if current is None:
                await self._reply_ephemeral(update,
                    tr('bridge.question.outdated'), session_id=action_session
                )
                return True
            payload = {**current, "answer": payload.get("answer")}
        if action == "question_answer":
            return await self._advance_question(
                update, payload, str(payload.get("answer") or "")
            )
        if action == "question_custom":
            self.state.set_pending_question(payload)
            title = str(payload.get("title") or payload.get("session_id") or BRIDGE_NAME)
            sent = await self._session_reply(update, action_session,
                tr('bridge.question.text_prompt', title=title)
            )
            if sent is not None:
                self._remember_question_route(sent.message_id, payload)
            return
        if action == "question_cancel":
            return await self._finish_question(update, payload, allow=False)
        if action == "elicitation_reply":
            self.state.set_pending_question(payload)
            title = str(payload.get("title") or payload.get("session_id") or BRIDGE_NAME)
            sent = await self._session_reply(update, action_session,
                tr('bridge.question.json_prompt', title=title)
            )
            if sent is not None:
                self._remember_question_route(sent.message_id, payload)
            return
        if action == "elicitation_cancel":
            return await self._finish_elicitation(update, payload, allow=False)
        await self._reply_ephemeral(update, tr('bridge.action.unknown'), session_id=action_session)

    def _without_secrets(self, text: str) -> str:
        return _redact_secrets(text, self.config.telegram_bot_token)

    @staticmethod
    def _hook_text(text: str) -> str:
        # Telegram counts UTF-16 units, including two for astral emoji.
        encoded = text.encode("utf-16-le")
        if len(encoded) <= MAX_TELEGRAM_TEXT * 2:
            return text
        suffix = tr('bridge.card.truncated')
        budget = MAX_TELEGRAM_TEXT - len(suffix)
        return encoded[:budget * 2].decode("utf-16-le", errors="ignore") + suffix

    def _current_question(self, payload: dict[str, object]) -> dict[str, object] | None:
        event_id = str(payload.get("event_id") or "")
        current = self.state.pending_question(event_id)
        if (
            current is None
            or current.get("session_id") != payload.get("session_id")
            or int(current.get("index") or 0) != int(payload.get("index") or 0)
            or time.time() > float(current.get("expires_at") or 0)
            or (self.config.decisions_dir / f"{event_id}.json").is_file()
        ):
            return None
        return current

    def _remember_question_route(self, message_id: int, payload: dict[str, object]) -> None:
        self._card_moved(str(payload.get("event_id") or ""), message_id)
        session_id = str(payload.get("session_id") or "")
        self.state.remember_route(message_id, session_id)
        self.state.set_setting(
            f"hook_reply:{message_id}",
            json.dumps({key: payload.get(key) for key in ("session_id", "event_id", "index")}),
        )

    def _question_view(
        self, payload: dict[str, object]
    ) -> tuple[str, InlineKeyboardMarkup]:
        questions = payload.get("questions") or []
        session_id = str(payload.get("session_id") or "")
        index = int(payload.get("index") or 0)
        if not isinstance(questions, list) or index >= len(questions):
            raise ValueError(tr('bridge.question.invalid_payload'))
        question = questions[index]
        if not isinstance(question, dict):
            raise TypeError(tr('bridge.question.invalid_record'))
        text = str(question.get("question") or tr('bridge.question.choose_option'))
        header = str(question.get("header") or tr('bridge.question.ordinal', index=index + 1))
        rows: list[list[InlineKeyboardButton]] = []
        group_id = f"question:{payload.get('event_id')}:{index}"
        payload["_action_group"] = group_id
        options = question.get("options") or []
        if isinstance(options, list):
            for option in options[:8]:
                if not isinstance(option, dict):
                    continue
                label = str(option.get("label") or "").strip()
                if not label:
                    continue
                action_payload = dict(payload)
                action_payload["answer"] = label
                token = self.state.create_action(
                    "question_answer", action_payload, ttl=330, group_id=group_id
                )
                rows.append(
                    [InlineKeyboardButton(label[:50], callback_data=f"action:{token}",
                                          **self._button_style(session_id, self._choice_style(label)))]
                )
        custom_token = self.state.create_action(
            "question_custom", payload, ttl=330, group_id=group_id
        )
        cancel_token = self.state.create_action(
            "question_cancel", payload, ttl=330, group_id=group_id
        )
        rows.append(
            [
                InlineKeyboardButton(
                    tr('bridge.question.text_button'), callback_data=f"action:{custom_token}",
                        **self._button_style(session_id, "primary")
                ),
                InlineKeyboardButton(tr('bridge.action.cancel'), callback_data=f"action:{cancel_token}",
                    **self._button_style(session_id, "danger")),
            ]
        )
        if question.get("multiSelect"):
            text = tr('bridge.question.multiple', text=text)
        return self._hook_text(f"{header}\n\n{text}"), InlineKeyboardMarkup(rows)

    def _stage_tmux_question(self, payload: dict[str, object]) -> None:
        event_id = str(payload.get("event_id") or "")
        if not EVENT_ID_RE.fullmatch(event_id):
            raise ValueError(tr('bridge.question.invalid_id'))
        destination = self.config.questions_dir / f"{event_id}.json"
        try:
            if json.loads(destination.read_text(encoding="utf-8")) == payload:
                return
        except (OSError, ValueError):
            pass
        temporary = self.config.questions_dir / f".{event_id}.{uuid.uuid4().hex}.tmp"
        with temporary.open("x", encoding="utf-8") as stream:
            json.dump(payload, stream, ensure_ascii=False)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.chmod(0o600)
        os.replace(temporary, destination)

    def _question_card_sent(self, payload: dict[str, object]) -> None:
        current = self._current_question(payload)
        if current is not None:
            current.pop("_card_pending", None)
            self.state.set_pending_question(current, activate=False)

    async def _retry_question_cards(self, application: Any) -> None:
        if self.muted() or self.state.owner_chat() is None:
            return
        for payload in self.state.pending_questions():
            if not await self._eligible_session(str(payload.get("session_id") or "")):
                continue
            if not payload.get("_card_pending") or self._current_question(payload) is None:
                continue
            event_id = str(payload["event_id"])
            if self.event_retry_after.get(event_id, 0) > time.monotonic():
                continue
            try:
                text, keyboard = self._question_view(payload)
                sent = await self._send_background_message(application.bot, _mode="immediate",
                    _session_id=str(payload.get("session_id") or ""), chat_id=self.state.owner_chat(), text=text, reply_markup=keyboard,
                )
                self._remember_question_route(sent.message_id, payload)
                self._question_card_sent(payload)
                self.state.mark_event_delivered(event_id)
            except TelegramError as exc:
                delay = getattr(exc, "retry_after", 2)
                seconds = delay.total_seconds() if hasattr(delay, "total_seconds") else float(delay)
                self.event_retry_after[event_id] = time.monotonic() + max(2, seconds)
                logger.warning("Question card delivery deferred: %s", type(exc).__name__)

    async def _ensure_question_popups(self) -> None:
        for payload in self.state.pending_questions():
            event_id = str(payload.get("event_id") or "")
            session_id = str(payload.get("session_id") or "")
            if not await self._eligible_session(session_id):
                continue
            if not EVENT_ID_RE.fullmatch(event_id) or not re.fullmatch(
                r"s-[A-Za-z0-9._-]+", session_id
            ):
                continue
            if time.time() > float(payload.get("expires_at") or 0):
                continue
            if (self.config.decisions_dir / f"{event_id}.json").is_file():
                self.state.invalidate_action_group(
                    str(payload.get("_action_group") or "")
                )
                self.state.clear_pending_question(event_id)
                (self.config.questions_dir / f"{event_id}.json").unlink(
                    missing_ok=True
                )
                continue
            try:
                await self.starling.show_question(session_id, event_id)
            except StarlingError:
                # No attached tmux client is normal. The next watcher pass
                # retries, so attaching while a question waits opens it then.
                logger.debug("tmux question popup not shown", exc_info=True)

    def _question_payload_from_event(
        self, event_id: str, event: dict[str, Any], title: str
    ) -> dict[str, object] | None:
        pending = self.state.pending_question(event_id)
        if pending is not None:
            return pending
        tool_input = event.get("tool_input") or {}
        questions = tool_input.get("questions") if isinstance(tool_input, dict) else None
        if (
            not isinstance(questions, list)
            or not questions
            or not all(isinstance(question, dict) for question in questions[:4])
        ):
            return None
        return {
            "event_id": event_id,
            "session_id": str(event.get("_kzc_id") or ""),
            "title": title,
            "questions": questions[:4],
            "index": 0,
            "answers": {},
            "expires_at": permission_deadline(event),
        }

    async def _process_muted_question_events(self) -> None:
        """In /off mode ingest only AskUserQuestion, without Telegram output."""
        for path in sorted(self.config.events_dir.glob("*.json")):
            event_id = path.stem
            if not EVENT_ID_RE.fullmatch(event_id):
                path.unlink(missing_ok=True)
                continue
            event = load_event(path)
            if event is None or str(event.get("_bridge_event_id")) != event_id:
                path.unlink(missing_ok=True)
                continue
            if not (
                event.get("hook_event_name") == "PreToolUse"
                and event.get("tool_name") == "AskUserQuestion"
            ):
                if str(event.get("hook_event_name") or "") in {
                    "PermissionRequest",
                    "PermissionDenied",
                    "Elicitation",
                }:
                    write_decision(self.config.decisions_dir, event_id, "deny")
                path.unlink(missing_ok=True)
                continue
            title = str(event.get("_kzc_id") or BRIDGE_NAME)
            payload = self._question_payload_from_event(event_id, event, title)
            if payload is None:
                write_decision(self.config.decisions_dir, event_id, "deny")
            else:
                self._question_view(payload)  # establish action group for parity
                self.state.set_pending_question(
                    payload, activate=self.state.pending_question() is None
                )
                self._stage_tmux_question(payload)
            self.state.mark_event_delivered(event_id)
            path.unlink(missing_ok=True)

    async def _advance_question(
        self, update: Update, payload: dict[str, object], answer: str
    ) -> bool:
        reply_session_id = str(payload.get("session_id") or payload.get("kzc_id") or "")
        current = self._current_question(payload)
        if current is None:
            await self._reply_ephemeral(update, tr('bridge.question.expired'), session_id=str(payload.get("session_id") or ""))
            return True
        payload = current
        questions = payload.get("questions") or []
        index = int(payload.get("index") or 0)
        if not isinstance(questions, list) or index >= len(questions) or not answer:
            await self._session_reply(update, reply_session_id, tr('bridge.question.unrecognized'))
            return False
        question = questions[index]
        if not isinstance(question, dict):
            await self._session_reply(update, reply_session_id, tr('bridge.question.invalid'))
            return False
        answers = payload.get("answers") or {}
        if not isinstance(answers, dict):
            answers = {}
        answers[str(question.get("question") or f"question-{index + 1}")] = answer
        next_payload = dict(payload)
        next_payload["answers"] = answers
        input_id = getattr(update, "_input_id", None)
        if input_id is not None:
            next_payload["_input_ids"] = [*(payload.get("_input_ids") or []), input_id]
        next_payload["index"] = index + 1
        if index + 1 >= len(questions):
            return await self._finish_question(update, next_payload, allow=True)
        text, keyboard = self._question_view(next_payload)
        active = self.state.pending_question()
        activate = active is None or active.get("event_id") == payload.get("event_id")
        next_payload["_card_pending"] = True
        self.state.set_pending_question(next_payload, activate=activate, input_id=input_id)
        self.state.invalidate_action_group(str(payload.get("_action_group") or ""))
        self._stage_tmux_question(next_payload)
        sent = await self._session_reply(update, reply_session_id, text, reply_markup=keyboard)
        if sent is not None:
            self._remember_question_route(sent.message_id, next_payload)
            self._question_card_sent(next_payload)
        return True

    async def _finish_question(
        self, update: Update, payload: dict[str, object], *, allow: bool
    ) -> bool:
        reply_session_id = str(payload.get("session_id") or payload.get("kzc_id") or "")
        event_id = str(payload.get("event_id") or "")
        try:
            won = write_decision(
                self.config.decisions_dir,
                event_id,
                "allow" if allow else "deny",
                content={"answers": payload.get("answers") or {}},
                input_ids=payload.get("_input_ids"),
            )
            self.state.invalidate_action_group(str(payload.get("_action_group") or ""))
            self._card_answered(str(payload.get("event_id") or ""))
            self.state.clear_pending_question(str(payload.get("event_id") or ""))
            (self.config.questions_dir / f"{event_id}.json").unlink(missing_ok=True)
            await self._session_reply(update, reply_session_id,
                (tr('bridge.question.answered') if allow else tr('bridge.question.cancelled'))
                if won
                else tr('bridge.question.answered_tmux')
            )
        except (OSError, ValueError) as exc:
            if getattr(update, "_quiet_errors", False):
                logger.warning("Question decision retry deferred: %s", exc)
            else:
                await self._session_reply(update, reply_session_id, tr('bridge.question.send_failed', exc=exc))
            return False
        return True

    async def cancel(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        if not self._pending_text_questions():
            session_id = self._reply_target(update) or self._topic_target(update) or self.state.active_session()
            if session_id and self.state.has_pending_attachments(session_id):
                self.work_cards.record_owner_message(session_id)
                await self._attachment_action(update, "attachment_clear", {"session_id": session_id})
                return
            await update.effective_message.reply_text(tr('bridge.question.none'))
            return
        route = await self._capture_text_route(update)
        if route["kind"] == "ambiguous":
            await update.effective_message.reply_text(
                tr('bridge.question.cancel_which')
            )
            return
        if route["kind"] == "stale":
            await update.effective_message.reply_text(
                tr('bridge.question.cancel_outdated')
            )
            return
        if route["kind"] != "question":
            await update.effective_message.reply_text(tr('bridge.question.none_session'))
            return
        self.work_cards.record_owner_message(route["payload"]["session_id"])
        pending = self._current_question(route["payload"])
        if pending is None:
            await update.effective_message.reply_text(tr('bridge.question.none_card'))
            return
        if pending.get("kind") == "elicitation":
            await self._finish_elicitation(update, pending, allow=False)
        else:
            await self._finish_question(update, pending, allow=False)

    async def _finish_elicitation(
        self,
        update: Update,
        payload: dict[str, object],
        *,
        allow: bool,
        content: dict[str, object] | None = None,
    ) -> bool:
        reply_session_id = str(payload.get("session_id") or payload.get("kzc_id") or "")
        if time.time() > float(payload.get("expires_at") or 0):
            self.state.clear_pending_question(str(payload.get("event_id") or ""))
            await self._session_reply(update, reply_session_id, tr('bridge.mcp.expired'))
            return True
        try:
            won = write_decision(
                self.config.decisions_dir,
                str(payload.get("event_id") or ""),
                "allow" if allow else "deny",
                content=content or {},
                input_ids=[update._input_id] if getattr(update, "_input_id", None) is not None else None,
            )
            self.state.invalidate_action_group(str(payload.get("_action_group") or ""))
            self._card_answered(str(payload.get("event_id") or ""))
            self.state.clear_pending_question(str(payload.get("event_id") or ""))
            event_id = str(payload.get("event_id") or "")
            (self.config.questions_dir / f"{event_id}.json").unlink(missing_ok=True)
            await self._session_reply(update, reply_session_id,
                (tr('bridge.mcp.answered') if allow else tr('bridge.mcp.denied'))
                if won
                else tr('bridge.mcp.answered_elsewhere')
            )
        except (OSError, ValueError) as exc:
            if getattr(update, "_quiet_errors", False):
                logger.warning("MCP decision retry deferred: %s", exc)
            else:
                await self._session_reply(update, reply_session_id, tr('bridge.mcp.send_failed', exc=exc))
            return False
        return True

    async def display_recovery(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        args = context.args or []
        mode = self.state.get_setting("display_recovery") or "off"
        if args in (["on"], ["off"]) and args[0] != mode:
            self.state.set_setting("display_recovery", args[0])
            self.state.set_setting("display_discard_before", str(time.time()))
        await self._reply_general(update, self._display_status())

    def _display_status(self) -> str:
        mode = self.state.get_setting("display_recovery") or "off"
        return tr("bridge.display.status", mode=mode,
                  count=self.state.get_setting("display_mismatches") or "0")

    def _settings_keyboard(self) -> InlineKeyboardMarkup:
        rows = []
        for key, enabled in (("live", self.state.work_view_enabled()),
                             ("topics", self.topics.enabled),
                             ("sidebar", self.topics.enabled and self.topics.sidebar),
                             ("keyboard", self.state.session_keyboard_enabled())):
            prefix = "✅" if enabled else "⬜"
            action = f"{key}:{int(not enabled)}"
            if key == "sidebar" and not self.topics.enabled:
                prefix += " 🔒"
                action = "unavailable"
            rows.append([InlineKeyboardButton(f"{prefix} {tr('bridge.settings.' + key)}",
                                              callback_data="settings:" + action)])
        return InlineKeyboardMarkup(rows)

    async def _cloud_settings_request(self, method: str, data: dict) -> Any:
        # The local Bot API may predate setMySettings and its getMe fields.
        url = f"{CLOUD_BOT_API_ORIGIN}/bot{self.config.telegram_bot_token}/{method}"
        response = await self.outbound.call(self._rich_client().post, url, json=data)
        response.raise_for_status()
        payload = response.json()
        if not isinstance(payload, dict) or payload.get("ok") is not True:
            raise ValueError("Telegram settings request failed")
        return payload.get("result")

    async def settings(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        self.remember_chat(update)
        try:
            await self.topics.cloud_settings(self._cloud_settings_request)
            text = tr("bridge.settings.title")
        except Exception:
            text = tr("bridge.settings.cloud_error")
        await update.effective_message.reply_text(text, reply_markup=self._settings_keyboard())

    async def _settings_callback(self, update: Update, action: str) -> None:
        query = update.callback_query
        key, _, value = action.partition(":")
        enabled = value == "1"
        async with self.session_locks["settings"]:
            # Older messages have no explicit target. Refresh their buttons safely.
            if value in {"0", "1"}:
                if key == "live" and enabled != self.state.work_view_enabled():
                    self.state.set_work_view(enabled)
                elif key == "keyboard" and enabled != self.state.session_keyboard_enabled():
                    self.state.set_setting("session_keyboard_enabled", value)
                    await self._sync_session_keyboard(update.effective_message.get_bot())
                elif ((key == "topics" and enabled != self.topics.enabled)
                      or (key == "sidebar" and self.topics.enabled and enabled != self.topics.sidebar)):
                    field = "has_topics_enabled" if key == "topics" else "has_topic_sidebar"
                    changes = {field: enabled, "allows_users_to_create_topics": False}
                    try:
                        await self.topics.cloud_settings(self._cloud_settings_request, changes)
                    except Exception:
                        await self._answer_callback(query, tr("bridge.settings.cloud_error"))
                        return
            await self._answer_callback(query)
            await self._edit_callback(query, tr("bridge.settings.title"), self._settings_keyboard())

    async def work_view(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        self.remember_chat(update)
        args = [arg.lower() for arg in context.args or ()]
        if args not in ([], ["on"], ["off"]):
            await update.effective_message.reply_text(tr("bridge.work_view.usage"))
            return
        enabled = args == ["on"] if args else not self.state.work_view_enabled()
        self.state.set_work_view(enabled)
        await update.effective_message.reply_text(tr("bridge.work_view.all_on" if enabled
                                                    else "bridge.work_view.all_off"))

    async def status(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        self.remember_chat(update)
        selected = self.state.active_session()
        # Keep a stopped recipient visible while it still owns a queue.
        if (selected and not self._topic_target(update) and not _user_reply(update.effective_message)
                and self._attachment_waiting(selected)):
            session_id = selected
            self.work_cards.record_owner_message(session_id)
        else:
            session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr('bridge.session.select_first'))
            return
        try:
            info = await self.starling.inspect(session_id)
        except (StarlingError, OSError) as exc:
            overview = tr('bridge.session.error', exc=_redact_secrets(str(exc), self.config.telegram_bot_token))
            info = None
        else:
            overview = self._status_overview(session_id, info)
        sessions = {str(row["id"]): row for row in self.active_sessions_cache if row.get("id")}
        if info:
            sessions[session_id] = {**info, "id": session_id}
        for sid, row in sessions.items():
            icon, status = self._activity_label(row)
            overview += f"\n{icon} {row.get('title') or sid} · {status}"
        text, keyboard = self._queue_diagnostic(session_id, info)
        if text != tr("bridge.queue.diagnostic.empty"):
            overview += f"\n\n{text}"
        await self._reply_session(update, session_id, overview, reply_markup=keyboard)

    def _status_overview(self, session_id: str, info: dict) -> str:
        claude = info.get("claude") or {}
        snapshot = self._snapshot_for_info(info)
        context_line = ""
        if snapshot is not None:
            percentage = context_percentage(snapshot)
            if percentage is not None:
                context_line = tr('bridge.status.context', percentage=percentage)
        tui = info.get("tui") if isinstance(info.get("tui"), dict) else {}
        tui_line = ""
        if tui.get("class"):
            hint = f" ({tui.get('hint')})" if tui.get("hint") else ""
            tui_line = tr('bridge.status.tui', tui_class=tui['class'], hint=hint)
        return tr(
            'bridge.status.overview',
            title=info.get('title', session_id),
            service=info.get('serviceState', 'unknown'),
            claude=claude.get('status', tr('bridge.status.not_running')),
            memory=int(info.get('memoryBytes') or 0) // 1024 // 1024,
            workdir=info.get('workdir', ''),
            context_line=context_line,
            tui_line=tui_line,
        )

    def _snapshot_for_info(self, info: dict[str, Any]) -> dict[str, Any] | None:
        claude = info.get("claude") or {}
        if not isinstance(claude, dict):
            return None
        claude_session_id = str(claude.get("sessionId") or "")
        return load_snapshot(self.config.status_dir, claude_session_id)

    def _remember_session_info(self, info: dict[str, Any]) -> None:
        session_id = str(info.get("id") or "")
        claude = info.get("claude") or {}
        if not session_id or not isinstance(claude, dict):
            return
        transcript = str(claude.get("transcript") or "")
        claude_session_id = str(claude.get("sessionId") or "")
        if transcript and self._safe_transcript(Path(transcript)):
            self.state.set_setting(f"transcript:{session_id}", transcript)
        if UUID_RE.fullmatch(claude_session_id):
            self.state.set_setting(f"claude_uuid:{session_id}", claude_session_id)
        title = str(info.get("title") or "")
        if title and self.state.get_setting(f"title:{session_id}") != title:
            self.state.set_setting(f"title:{session_id}", title)

    def _safe_transcript(self, path: Path, *, session_id: str = "") -> bool:
        try:
            resolved = path.expanduser().resolve()
            configured_root = self.config.claude_projects_dir.expanduser()
            snapshot = getattr(self, "transcript_root_snapshot", None)
            root = snapshot[1] if snapshot and snapshot[0] == str(configured_root) else configured_root.resolve()
            owner = self.owner_transcript_paths.get(session_id) if session_id else None
            if owner and owner[0] == str(path) and owner[2] != str(resolved):
                return False  # A mid-poll symlink swap needs a fresh owner snapshot.
            return (
                resolved.is_relative_to(root)
                and UUID_RE.fullmatch(resolved.stem) is not None
                and resolved.suffix == ".jsonl"
            )
        except OSError:
            return False

    def _transcript_for_info(self, info: dict[str, Any]) -> Path | None:
        self._remember_session_info(info)
        session_id = str(info.get("id") or "")
        claude = info.get("claude") or {}
        raw = str(claude.get("transcript") or "") if isinstance(claude, dict) else ""
        if not raw and session_id:
            raw = self.state.get_setting(f"transcript:{session_id}") or ""
        if not raw:
            return None
        path = Path(raw)
        return path if self._safe_transcript(path) and path.is_file() else None

    @staticmethod
    def _control_from_transcript(
        path: Path, offset: int, *, reject_multiple: bool = False,
    ) -> tuple[str, str] | None:
        """Structurally read the first complete slash-command record after offset.

        Command name and arguments must occur in the same JSONL user record.
        Unknown slash commands are returned too, so a future/stale autocomplete
        entry can never disappear merely because it is outside our allowlist.
        """
        try:
            size = path.stat().st_size
            if size < offset:
                raise ValueError(tr('bridge.audit.truncated_control'))
            with path.open("rb") as stream:
                stream.seek(offset)
                appended = stream.read()
        except OSError:
            return None
        # Claude may still be appending the last record. Only complete lines
        # are eligible; malformed complete JSONL is a hard audit failure.
        complete = appended.splitlines(keepends=True)
        if complete and not complete[-1].endswith((b"\n", b"\r")):
            complete.pop()
        first: tuple[str, str] | None = None
        for raw_line in complete:
            if not raw_line.strip():
                continue
            try:
                record = json.loads(raw_line)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError(tr('bridge.audit.invalid_control')) from exc
            if not isinstance(record, dict) or record.get("type") != "user":
                continue
            message = record.get("message")
            content = message.get("content") if isinstance(message, dict) else record.get("content")
            texts: list[str] = []
            if isinstance(content, str):
                texts.append(content)
            elif isinstance(content, list):
                for block in content:
                    if isinstance(block, str):
                        texts.append(block)
                    elif isinstance(block, dict) and isinstance(block.get("text"), str):
                        texts.append(block["text"])
            for text in texts:
                names = re.findall(
                    r"<command-name>\s*/([^<\s]+)\s*</command-name>", text
                )
                if not names:
                    continue
                if len(names) != 1:
                    raise ValueError(tr('bridge.audit.ambiguous_command'))
                args = re.findall(
                    r"<command-args>(.*?)</command-args>", text, re.DOTALL
                )
                if len(args) > 1:
                    raise ValueError(tr('bridge.audit.ambiguous_arguments'))
                actual = names[0], html.unescape(args[0]).strip() if args else ""
                if not reject_multiple:
                    return actual
                if first is not None:
                    raise ValueError(
                        tr('bridge.audit.multiple_commands', first=first[0], actual=actual[0])
                    )
                first = actual
        return first

    @staticmethod
    def _model_result_from_transcript(
        path: Path, offset: int, kind: str = "model"
    ) -> str | None:
        """Read Claude's structural local-command result after an exact offset."""
        try:
            size = path.stat().st_size
            if size < offset:
                raise ValueError(tr('bridge.audit.truncated_model'))
            with path.open("rb") as stream:
                stream.seek(offset)
                appended = stream.read()
        except OSError:
            return None
        complete = appended.splitlines(keepends=True)
        if complete and not complete[-1].endswith((b"\n", b"\r")):
            complete.pop()
        latest: str | None = None
        for raw_line in complete:
            if not raw_line.strip():
                continue
            try:
                record = json.loads(raw_line)
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise ValueError(tr('bridge.audit.invalid_result')) from exc
            if not isinstance(record, dict) or record.get("type") != "user":
                continue
            message = record.get("message")
            content = message.get("content") if isinstance(message, dict) else None
            texts: list[str] = []
            if isinstance(content, str):
                texts.append(content)
            elif isinstance(content, list):
                for block in content:
                    if isinstance(block, str):
                        texts.append(block)
                    elif isinstance(block, dict) and isinstance(block.get("text"), str):
                        texts.append(block["text"])
            for text in texts:
                matches = re.findall(
                    r"<local-command-stdout>(.*?)</local-command-stdout>",
                    text,
                    re.DOTALL,
                )
                if len(matches) > 1:
                    raise ValueError(tr('bridge.audit.ambiguous_result'))
                if not matches:
                    continue
                value = ANSI_SGR_RE.sub("", html.unescape(matches[0])).strip()
                if any(
                    marker in value
                    for marker in (
                        "Set model to" if kind == "model" else "Set effort level to",
                        "Kept model as",
                        "You don't have usage credits",
                        "not available",
                        "unavailable",
                    )
                ):
                    latest = value
        return latest

    async def _verify_model_card_command(
        self,
        path: Path,
        offset: int,
        requested_value: str,
        expected_target: str,
        *,
        exact_request: bool,
        allow_missing: bool = False,
    ) -> tuple[str, str] | None:
        """Bind a model-confirmation card to the command recorded after it."""
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            try:
                actual = await asyncio.to_thread(
                    self._control_from_transcript, path, offset
                )
            except ValueError as exc:
                raise StarlingError(tr('bridge.audit.corrupt', exc=exc)) from exc
            if actual is None:
                if allow_missing:
                    return None
                await asyncio.sleep(0.1)
                continue
            if actual[0] != "model":
                raise StarlingError(tr('bridge.audit.unexpected_model_command', actual=actual[0]))
            if exact_request:
                matches = actual[1] == requested_value.strip()
            else:
                matches = self._model_result_matches(
                    f"Set model to {expected_target}", actual[1]
                )
            if not matches:
                raise StarlingError(tr('bridge.audit.wrong_model'))
            return actual
        raise StarlingError(tr('bridge.audit.no_model_record'))

    async def _wait_model_transcript_result(
        self, path: Path, offset: int, expected_target: str,
        *, session_id: str | None = None, previous_pane: str | None = None,
        previous_capture: float | None = None, sent_at: float | None = None,
        previous_model: str | None = None,
        requested_value: str | None = None, exact_request: bool = False,
        require_audit: bool = False,
    ) -> tuple[bool, str]:
        if session_id is not None:
            return await self._wait_control_result(
                session_id, "model", expected_target,
                transcript=path, transcript_offset=offset,
                previous_pane=previous_pane, previous_capture=previous_capture,
                sent_at=sent_at, exact_display=True, previous_model=previous_model,
                requested_value=requested_value, exact_request=exact_request,
                require_audit=require_audit,
            )
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            try:
                line = await asyncio.to_thread(
                    self._model_result_from_transcript, path, offset
                )
            except ValueError as exc:
                raise StarlingError(tr('bridge.audit.corrupt', exc=exc)) from exc
            if line is None:
                await asyncio.sleep(0.1)
                continue
            result_target = self._model_target_from_result(line)
            if result_target is not None:
                if result_target.casefold() != expected_target.casefold():
                    return False, tr('bridge.model.unconfirmed')
                suffix = (
                    tr('bridge.model.saved_default')
                    if "saved as your default" in line
                    else ""
                )
                return True, tr('bridge.model.success', line=line, suffix=suffix)
            if "Kept model as" in line:
                return False, tr('bridge.model.unchanged')
            return False, self._control_failure_reason(line)
        return False, tr('bridge.model.missing_result')

    @staticmethod
    def _model_target_from_result(line: str) -> str | None:
        prefix = "Set model to "
        if not line.startswith(prefix):
            return None
        target = line[len(prefix) :]
        suffix = " and saved as your default for new sessions"
        if target.endswith(suffix):
            target = target[: -len(suffix)]
        target = Bridge._normalize_control_value(target)
        return target or None

    async def _verify_submitted_control(
        self,
        path: Path | None,
        offset: int,
        expected_kind: str,
        expected_value: str,
        session_id: str,
        *,
        sent_at: float | None = None,
    ) -> tuple[str, str]:
        if path is None:
            raise StarlingError(tr('bridge.audit.no_transcript'))
        # 07.12: Claude Code writes the /compact record only after compaction
        # ends, so a 5 s wait told the owner "outcome unknown" next to a live
        # compaction card. A PreCompact hook fired after the send proves the
        # command was taken; wait a little longer for it, still bounded.
        proves_start = expected_kind == "compact" and sent_at is not None
        deadline = time.monotonic() + (30.0 if proves_start else 5.0)
        while time.monotonic() < deadline:
            if proves_start and self._compact_started_since(session_id, sent_at):
                logger.info("Telegram control audit: /compact in %s proven by PreCompact", session_id)
                return (expected_kind, expected_value.strip())
            try:
                actual = await asyncio.to_thread(
                    self._control_from_transcript, path, offset
                )
            except ValueError as exc:
                raise StarlingError(tr('bridge.audit.corrupt', exc=exc)) from exc
            if actual is not None:
                logger.info(
                    "Telegram control audit: requested=/%s %s actual=/%s %s transcript=%s",
                    expected_kind,
                    expected_value,
                    actual[0],
                    actual[1],
                    path,
                )
                if actual != (expected_kind, expected_value.strip()):
                    if actual[0] == "compact":
                        self.state.set_setting(
                            f"compact_pending:{session_id}", str(time.time())
                        )
                    logger.critical(
                        "Telegram control mismatch: requested=/%s %s actual=/%s %s",
                        expected_kind,
                        expected_value,
                        actual[0],
                        actual[1],
                    )
                    raise StarlingError(tr('bridge.audit.command_mismatch', expected_kind=expected_kind, actual=actual[0]))
                return actual
            await asyncio.sleep(0.1)
        logger.error(
            "Telegram control audit record was not observed: requested=/%s %s transcript=%s",
            expected_kind,
            expected_value,
            path,
        )
        raise StarlingError(tr('bridge.audit.no_record'))

    async def history(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self.allowed(update):
            return
        session_id = await self._resolve_target(update)
        if not session_id:
            await update.effective_message.reply_text(tr('bridge.session.select_first'))
            return
        full = bool(context.args and context.args[0].lower() == "full")
        await self._show_history(update, session_id, page=0, full=full)

    async def _show_history(
        self, update: Update, session_id: str, *, page: int, full: bool
    ) -> None:
        message = update.effective_message
        for item in self.state.deliveries(session_id):
            if item["status"] == "unknown":
                await self._session_reply(update, session_id,
                    _unknown_delivery_text(item["payload"]),
                    reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(
                        tr('bridge.history.show_again'), callback_data=f"delivery:{item['id']}"
                    )]]),
                )
        try:
            info = await self.starling.inspect(session_id)
        except StarlingError as exc:
            await self._session_reply(update, session_id, tr('bridge.history.open_failed', exc=exc))
            return
        title = str(info.get("title") or session_id)
        transcript = self._transcript_for_info(info)
        if transcript is None:
            await self._session_reply(update, session_id,
                tr('bridge.history.transcript_missing', title=title)
            )
            return
        page_data = await asyncio.to_thread(
            conversation_page, transcript, page=page, page_size=6, full=full
        )
        snapshot = self._snapshot_for_info(info)
        status = tr('bridge.history.busy') if str((info.get("claude") or {}).get("status") or "") == "busy" else (
            tr('bridge.history.idle') if info.get("active") else tr('bridge.history.stopped')
        )
        percentage = context_percentage(snapshot) if snapshot else None
        meta = tr('bridge.history.state', title=title, status=status)
        if snapshot is not None:
            meta += tr('bridge.history.model_effort', model=model_name(snapshot), effort=effort_level(snapshot))
        if percentage is not None:
            meta += tr('bridge.history.context', percentage=percentage)
        meta += tr('bridge.history.page', page=page + 1, full=tr('bridge.history.full') if full else '')
        blocks = [meta]
        for entry in page_data.entries:
            label = tr('bridge.history.you') if entry.role == "user" else "Claude"
            blocks.append(tr("history_entry", icon="👤" if entry.role == "user" else "🤖", label=label, text=entry.text))
        if not page_data.entries:
            blocks.append(tr('bridge.history.empty'))
        body = redact("\n\n".join(blocks))
        for message_id in await self._send_rich_markdown(
            update.get_bot(), message.chat_id, body, session_id=session_id
        ):
            self.state.remember_route(message_id, session_id)

        group_id = f"history:{session_id}:{page}:{uuid.uuid4().hex}"
        rows: list[list[InlineKeyboardButton]] = []
        navigation: list[InlineKeyboardButton] = []
        if page_data.has_older:
            token = self.state.create_action(
                "history",
                {"session_id": session_id, "page": page + 1, "full": full},
                group_id=group_id,
            )
            navigation.append(InlineKeyboardButton(tr('bridge.history.older'), callback_data=f"action:{token}"))
        if page_data.has_newer:
            token = self.state.create_action(
                "history",
                {"session_id": session_id, "page": page - 1, "full": full},
                group_id=group_id,
            )
            navigation.append(InlineKeyboardButton(tr('bridge.history.newer'), callback_data=f"action:{token}"))
        if navigation:
            rows.append(navigation)
        rows.append(
            [
                InlineKeyboardButton(tr('bridge.history.screen'), callback_data=f"capture:{session_id}"),
            ]
        )
        if not info.get("active"):
            claude = info.get("claude") or {}
            resume_uuid = (
                str(claude.get("sessionId") or "")
                if isinstance(claude, dict)
                else ""
            )
            resume_uuid = resume_uuid or (
                self.state.get_setting(f"claude_uuid:{session_id}") or ""
            )
            source = str(info.get("workdir") or info.get("source") or "")
            if UUID_RE.fullmatch(resume_uuid) and source:
                resume_token = self.state.create_action(
                    "resume",
                    {
                        "project": str(info.get("project") or Path(source).name),
                        "path": source,
                        "uuid": resume_uuid,
                    },
                    group_id=group_id,
                )
                rows.append(
                    [
                        InlineKeyboardButton(
                            tr('bridge.history.resume'),
                            callback_data=f"action:{resume_token}",
                        )
                    ]
                )
        controls = await self._session_reply(update, session_id,
            tr('bridge.history.controls'), reply_markup=InlineKeyboardMarkup(rows)
        )
        self.state.remember_route(controls.message_id, session_id)

    async def context_info(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        del context
        if not self.allowed(update):
            return
        session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr('bridge.session.select_first'))
            return
        try:
            info = await self.starling.inspect(session_id)
        except StarlingError as exc:
            await self._reply_session(update, session_id, tr('bridge.session.error', exc=exc))
            return
        snapshot = self._snapshot_for_info(info)
        if snapshot is None:
            await self._reply_session(update, session_id,
                tr('bridge.context.no_data')
            )
            return
        await self._reply_session(update, session_id,
            format_context(snapshot, str(info.get("title") or session_id))
        )

    async def model(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self.allowed(update):
            return
        if not context.args:
            target = await self._resolve_target(update)
            self._background_control(self._control_picker(update, "model", session_id=target))
            return
        value = " ".join(context.args).strip()
        if not MODEL_RE.fullmatch(value):
            await update.effective_message.reply_text(
                tr('bridge.model.usage')
            )
            return
        await self._queue_control_command(update, "model", value)

    async def effort(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self.allowed(update):
            return
        if not context.args:
            target = await self._resolve_target(update)
            self._background_control(self._control_picker(update, "effort", session_id=target))
            return
        value = " ".join(context.args).strip().lower()
        if value not in EFFORT_LEVELS:
            await update.effective_message.reply_text(
                tr('bridge.effort.usage')
            )
            return
        await self._queue_control_command(update, "effort", value)

    async def compact(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self.allowed(update):
            return
        instructions = " ".join(context.args).strip()
        if len(instructions) > 3000:
            await update.effective_message.reply_text(
                tr('bridge.compact.too_long')
            )
            return
        await self._queue_control_command(
            update, "compact", instructions, command="/compact"
        )

    async def _control_picker(self, update: Update, kind: str, *, session_id: str | None = None) -> None:
        if not session_id:
            await self._session_reply(update, session_id, tr('bridge.session.select_first'))
            return
        try:
            info = await self.starling.inspect(session_id)
        except StarlingError as exc:
            await self._session_reply(update, session_id, tr('bridge.session.error', exc=exc))
            return
        snapshot = self._snapshot_for_info(info)
        if kind == "model":
            values = MODEL_SHORTCUTS
            current = model_name(snapshot) if snapshot else tr('bridge.model.unknown')
            prompt = (
                tr('bridge.model.picker', current=current)
            )
        else:
            values = EFFORT_LEVELS
            current = effort_level(snapshot) if snapshot else tr('bridge.effort.unknown')
            prompt = tr('bridge.effort.picker', current=current)
        group_id = f"{kind}:{session_id}:{uuid.uuid4().hex}"
        rows: list[list[InlineKeyboardButton]] = []
        for index in range(0, len(values), 2):
            row: list[InlineKeyboardButton] = []
            for value in values[index : index + 2]:
                token = self.state.create_action(
                    "control",
                    {"kind": kind, "value": value, "session_id": session_id},
                    ttl=600,
                    group_id=group_id,
                )
                row.append(
                    InlineKeyboardButton(value, callback_data=f"action:{token}")
                )
            rows.append(row)
        await self._session_reply(update, session_id,
            prompt, reply_markup=InlineKeyboardMarkup(rows)
        )

    def _model_switch_target(self, info: dict[str, Any], value: str) -> str:
        tui = info.get("tui") if isinstance(info.get("tui"), dict) else {}
        if (
            str(tui.get("class") or "") != "model-switch-choice"
            or str(tui.get("hint") or "") != "history-reread"
        ):
            raise StarlingError(tr('bridge.model.dialog_missing'))
        target = str(tui.get("target") or "")
        if not MODEL_SWITCH_TARGET_RE.fullmatch(target):
            raise StarlingError(tr('bridge.model.unsafe_target'))
        if value and not self._model_result_matches(f"Set model to {target}", value):
            raise StarlingError(tr('bridge.model.wrong_target'))
        return target

    def _model_switch_markup(
        self, payload: dict[str, object]
    ) -> InlineKeyboardMarkup:
        session_id = str(payload["session_id"])
        target = str(payload["expected_target"])
        group_id = f"model-switch:{session_id}:{uuid.uuid4().hex}"
        group_key = f"model_switch_action_group:{session_id}"
        previous_group = self.state.get_setting(group_key) or ""
        if previous_group:
            self.state.invalidate_action_group(previous_group)
        self.state.set_setting(group_key, group_id)

        def button(label: str, choice: str) -> InlineKeyboardButton:
            token = self.state.create_action(
                "model_switch_choice",
                {**payload, "choice": choice},
                ttl=300,
                group_id=group_id,
            )
            return InlineKeyboardButton(label[:60], callback_data=f"action:{token}",
                                        **self._button_style(session_id, "success" if choice == "yes" else "danger"))

        return InlineKeyboardMarkup(
            [
                [button(tr('bridge.model.switch_button', target=target), "yes")],
                [button(tr('bridge.model.keep_button'), "no")],
            ]
        )

    def _claim_model_switch_alert(self, session_id: str, target: str) -> bool:
        token = f"model-switch-choice:history-reread:{target}"
        key = f"tui_alert:{session_id}"
        timestamp_key = f"model_switch_alert_at:{session_id}"
        try:
            sent_at = float(self.state.get_setting(timestamp_key) or "0")
        except ValueError:
            sent_at = 0.0
        now = time.time()
        # There is no await between the read and write, so the single bridge
        # event loop makes this a compare-and-set for the command handler and
        # watcher. Two simultaneously valid cards could otherwise each carry
        # a different one-shot action group for the same modal.
        if self.state.get_setting(key) == token and now - sent_at < 300:
            return False
        self.state.set_setting(key, token)
        self.state.set_setting(timestamp_key, str(now))
        return True

    async def _reply_model_switch_choice(
        self,
        update: Update,
        info: dict[str, Any],
        value: str,
        *,
        transcript: Path | None = None,
        transcript_offset: int | None = None,
        previous_capture: float | None = None,
        busy: bool = False,
    ) -> None:
        session_id = str(info.get("id") or "")
        if not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id):
            raise StarlingError(tr('bridge.model.invalid_session'))
        target = self._model_switch_target(info, value)
        title = str(info.get("title") or session_id)
        if not self._claim_model_switch_alert(session_id, target):
            return
        payload: dict[str, object] = {
            "session_id": session_id,
            "title": title,
            "expected_target": target,
            "requested_value": value,
            "requested_exact": True,
            "busy": busy,
        }
        if transcript is not None and transcript_offset is not None:
            payload["transcript"] = str(transcript)
            payload["transcript_offset"] = transcript_offset
        if previous_capture is not None:
            payload["previous_capture"] = previous_capture
        try:
            await self._session_reply(update, session_id,
                (
                    tr('bridge.model.confirm_card', title=title, target=target)
                ),
                reply_markup=self._model_switch_markup(payload),
            )
        except BaseException:
            self.state.set_setting(f"tui_alert:{session_id}", "")
            raise

    async def _verify_model_submission_or_confirmation(
        self,
        update: Update,
        info: dict[str, Any],
        path: Path,
        offset: int,
        value: str,
        previous_capture: float | None,
    ) -> bool:
        """Return True when /model is durably waiting for a Telegram choice."""
        deadline = time.monotonic() + 5.0
        session_id = str(info.get("id") or "")
        while time.monotonic() < deadline:
            try:
                actual = await asyncio.to_thread(
                    self._control_from_transcript, path, offset
                )
            except ValueError as exc:
                raise StarlingError(tr('bridge.audit.corrupt', exc=exc)) from exc
            if actual is not None:
                if actual != ("model", value.strip()):
                    raise StarlingError(tr('bridge.audit.unexpected_model_command', actual=actual[0]))
                return False
            try:
                current = await self.starling.inspect(session_id)
            except StarlingError:
                await asyncio.sleep(0.1)
                continue
            tui = current.get("tui") if isinstance(current.get("tui"), dict) else {}
            if str(tui.get("class") or "") != "model-switch-choice":
                await asyncio.sleep(0.1)
                continue
            # Once the exact modal exists, a target mismatch is a hard
            # refusal rather than something to hide behind the 5s timeout.
            self._model_switch_target(current, value)
            await self._reply_model_switch_choice(
                update,
                current,
                value,
                transcript=path,
                transcript_offset=offset,
                previous_capture=previous_capture,
            )
            return True
        raise StarlingError(tr('bridge.model.no_dialog'))

    async def _queue_control_command(
        self, update: Update, kind: str, value: str, *,
        command: str | None = None, session_id: str | None = None,
    ) -> None:
        target = session_id or await self._resolve_target(update)
        if not target:
            await update.effective_message.reply_text(tr('bridge.session.select_first'))
            return
        self.remember_chat(update)
        # Same durable FIFO as prompts: a command cannot overtake a voice,
        # file download, or the preceding text, and never holds intake on starling.
        message = update.effective_message
        update_id = getattr(update, "update_id", None)
        if getattr(update, "callback_query", None) is not None:
            update_id = None  # callback dispatch already owns this update
        title = self._session_title(target)
        item = self.state.claim_attachment(
            update_id, target, "", f"/{kind}",
            json.dumps({"kind": kind, "value": value, "command": command}),
            None if getattr(update, "callback_query", None) is not None else getattr(message, "message_id", None),
            file_id=None, kind="control", title=title,
            input_in_session_topic=self._topic_target(update) == target,
        )
        if item is None:
            await message.reply_text(tr('bridge.control.already_accepted'))
            return
        bot = message.get_bot() if hasattr(message, "get_bot") else getattr(update, "get_bot", lambda: None)()
        if bot is not None:
            self._schedule_attachment_queue(SimpleNamespace(bot=bot), session_id=target, wake=True)
        self._background_receipt(update, target, title)

    async def _control_left_composer_ready(self, session_id: str) -> bool:
        """After a submitted command: no dialog is open and the composer takes input."""
        try:
            info = await self.starling.inspect(session_id)
        except Exception:
            return False
        tui = info.get("tui") if isinstance(info, dict) and isinstance(info.get("tui"), dict) else {}
        return tui.get("class") == "ready"

    async def _report_linked_control(self, bot: Any, session_id: str, kind: str, value: str, answer: dict) -> None:
        name, phase = f"{kind} {value}".strip(), answer.get("phase")
        if phase == "done" and kind == "compact":
            return  # Pre/PostCompact hooks draw the compaction card with its numbers.
        result = _redact_secrets(str(answer.get("text") or ""), self.config.telegram_bot_token).strip()
        reason = str(answer.get("reason") or "")
        text = (tr('bridge.control.link_done', command=name, result=f": {result[:300]}" if result else "")
                if phase == "done" else tr('bridge.control.link_failed', command=name, reason=reason[:300]))
        try:
            await self._session_send(bot, session_id, bot.send_message, chat_id=self.state.owner_chat(), text=text)
        except TelegramError:
            logger.warning("Control notice failed in %s", session_id, exc_info=True)

    async def _deliver_linked_control(self, delivery: dict, bot: Any) -> bool:
        """Run the command inside Claude Code. False: this session has no link."""
        session_id, delivery_id = delivery["session_id"], delivery["id"]
        fast = getattr(self.starling, "fast", None)
        link = await asyncio.to_thread(fast.link, session_id) if hasattr(fast, "link") else None
        if link is None:
            return False
        try:
            payload = json.loads(delivery["prompt"])
            kind, value = str(payload["kind"]), str(payload.get("value") or "")
        except (ValueError, KeyError, TypeError, AttributeError):
            return False
        if kind not in {"model", "effort", "compact"}:
            return False

        def wait(reason: str) -> None:
            self.state.defer_control_delivery(delivery_id, reason, delay=2)
            self.state.let_messages_pass(delivery_id)

        if delivery.get("conversation") and link.conversation != delivery["conversation"]:
            self.state.defer_control_delivery(delivery_id, tr('bridge.queue.session_changed'), delay=3)
            return True
        if self._compact_in_progress(session_id):
            wait(tr('bridge.control.compacting'))
            return True
        if kind == "compact" and link.running:
            wait(tr('bridge.control.waits_for_idle'))
            if not delivery["attempts"]:
                # Once, at the start of the wait: silence looks like a lost command.
                try:
                    await self._session_send(bot, session_id, bot.send_message, chat_id=self.state.owner_chat(),
                                             text=tr('bridge.control.waits_for_idle'))
                except TelegramError:
                    logger.warning("Control notice failed in %s", session_id, exc_info=True)
            return True
        info = (self.live_owners or {}).get(session_id) or {}
        before = self._snapshot_for_info(info) if info else None
        async with self.session_locks[session_id]:
            if self.muted() or not self.state.attachment_delivery_pending(session_id, delivery_id):
                if self.muted():
                    self.state.defer_control_delivery(delivery_id, tr('bridge.control.paused'))
                return True
            if not self.state.start_attachment_delivery(delivery_id):
                return True
        started = time.time()
        if kind == "compact":
            percentage = context_percentage(before) if before else None
            if percentage is not None:
                self.state.set_setting(f"compact_before:{session_id}", str(percentage))
            self.state.set_setting(f"compact_pending:{session_id}", str(started))
        try:
            answer = await asyncio.to_thread(link.request, delivery_id, kind, value=value)
            if answer["phase"] == "started":
                answer = await asyncio.to_thread(
                    link.finish, delivery_id, COMPACT_SECONDS if kind == "compact" else CONTROL_SECONDS)
        except (LinkLost, OSError):
            answer = {}
        phase, reason = answer.get("phase"), str(answer.get("reason") or "")
        if kind == "compact" and phase in {"refused", "failed"}:
            self.state.set_setting(f"compact_pending:{session_id}", "0")
        if phase == "refused" and reason in {"busy", "dialog", "conversation", "expired", "silent"}:
            wait(tr('bridge.control.waits_for_idle') if reason in {"busy", "dialog"}
                 else tr('transport.link_refused', reason=reason))
            return True
        if phase not in {"done", "refused", "failed"}:
            self.state.finish_attachment_delivery(
                delivery_id, tr('bridge.control.check_context'), session_id=session_id, uncertain=True)
            return True
        # The saved result goes only after the queue has recorded it.
        self.state.finish_attachment_delivery(delivery_id, session_id=session_id)
        link.forget(delivery_id)
        logger.info("Command /%s in %s: %s in %.2fs", kind, session_id, phase, time.time() - started)
        await self._report_linked_control(bot, session_id, kind, value, answer)
        return True

    async def _deliver_control(self, delivery: dict, bot: Any) -> None:
        if await self._deliver_linked_control(delivery, bot):
            return
        chat_id = self.state.owner_chat()
        notifications = []

        async def direct_reply(text: str, **kwargs: Any) -> Any:
            return await self._session_send(bot, delivery["session_id"], bot.send_message, chat_id=chat_id, text=text, **kwargs)

        async def reply_text(text: str, **kwargs: Any) -> None:
            # Result and model-choice notices run only after the journal closes.
            async def notify() -> None:
                await self._session_send(bot, delivery["session_id"], bot.send_message, chat_id=chat_id, text=text, **kwargs)
            notifications.append(notify)

        update = SimpleNamespace(
            effective_message=SimpleNamespace(reply_text=reply_text, get_bot=lambda: bot),
            effective_chat=SimpleNamespace(id=chat_id),
            _control_delivery_id=delivery["id"],
            _control_notifications=notifications,
            _control_direct_reply=direct_reply,
            _quiet_errors=any(item["attempts"] > 1 for item in self.state.attachment_items(session_id=delivery["session_id"])
                              if item["delivery_id"] == delivery["id"]),
        )
        try:
            control_kind = str(json.loads(delivery["prompt"]).get("kind") or "command")
        except (ValueError, AttributeError):
            control_kind = "command"
        try:
            payload = json.loads(delivery["prompt"])
            success = await self._execute_control_command(
                update, payload["kind"], payload["value"], command=payload.get("command"),
                session_id=delivery["session_id"], _send_locked=True,
            )
        except Exception as exc:
            # Unexpected local errors before send remain provably unsent. Once
            # the helper has run, retain uncertainty without stranding inserting.
            success = False
            update._control_error = _redact_secrets(str(exc), self.config.telegram_bot_token)
            logger.warning("Control execution failed for delivery %s", delivery["id"], exc_info=True)
        if not (getattr(update, "_control_cancelled", False) or getattr(update, "_control_failed", False)):
            if not success and not getattr(update, "_control_send_attempted", False):
                if not getattr(update, "_control_deferred", False):
                    self.state.defer_control_delivery(
                        delivery["id"], str(getattr(update, "_control_error", "")),
                    )
            elif (not success and getattr(update, "_control_submitted", False)
                    and control_kind != "compact"
                    and await self._control_left_composer_ready(delivery["session_id"])):
                # 26.11: /model ran ("Set model to `Opus 5.5`") but its proof
                # failed, and the unknown outcome held the owner's messages.
                # Submitted, no dialog left open, composer ready: resending
                # would change nothing, so the queue goes on. The owner always
                # gets this notice, also when retries are quiet.
                detail = str(getattr(update, "_control_error", "") or tr('bridge.control.unconfirmed'))
                logger.warning("Control /%s in %s submitted but not confirmed: %s",
                               control_kind, delivery["session_id"], detail)
                self.state.finish_attachment_delivery(delivery["id"], session_id=delivery["session_id"])
                notifications.append(lambda: self._session_send(bot, delivery["session_id"], bot.send_message, chat_id=chat_id, text=(
                    tr('bridge.control.unconfirmed_notice', control_kind=control_kind, detail=detail))))
            else:
                self.state.finish_attachment_delivery(
                    delivery["id"], None if success else tr('bridge.control.check_context'),
                    session_id=delivery["session_id"], uncertain=not success,
                )
        for notify in notifications:
            try:
                await notify()
            except TelegramError:
                # Delivery truth is already committed; Telegram cannot undo it.
                logger.warning("Control notice failed for delivery %s", delivery["id"], exc_info=True)

    async def _execute_control_command(
        self,
        update: Update,
        kind: str,
        value: str,
        *,
        command: str | None = None,
        session_id: str | None = None,
        _send_locked: bool = False,
    ) -> bool:
        target = session_id or await self._resolve_target(update)
        if not target:
            await self._session_reply(update, target, tr('bridge.session.select_first'))
            return False
        try:
            async with AsyncExitStack() as locks:
                if not _send_locked:
                    await locks.enter_async_context(self.attachment_send_locks[target])
                info = (
                    await self._inspect_idle_stable(target)
                    if kind == "compact" else await self._inspect_ready(target)
                )
                cursor = self.state.cursor(target)
                if kind == "compact" and cursor is not None and cursor.get("pending"):
                    raise StarlingError(tr('bridge.control.pending_reply'))
                if self._compact_in_progress(target):
                    raise StarlingError(tr('bridge.control.compacting'))
                previous_pane = (
                    await self.starling.capture(target, 45) if kind != "compact" else ""
                )
                busy = (
                    not claude_is_free(info.get("claude"))
                    or bool(cursor and cursor.get("pending"))
                    or self._tui_looks_busy(previous_pane)
                )
                before = self._snapshot_for_info(info)
                before_pct = context_percentage(before) if before else None
                raw_effort = before.get("effort") if before else None
                previous_effort = raw_effort.get("level") if isinstance(raw_effort, dict) else None
                if command is None:
                    command = f"/{kind}"
                payload = command if not value else f"{command} {value}"
                transcript = self._transcript_for_info(info)
                if transcript is None and kind == "compact":
                    raise StarlingError(tr('bridge.control.no_transcript'))
                transcript_offset = transcript.stat().st_size if transcript else 0
                if kind == "compact":
                    self.state.set_setting(f"compact_pending:{target}", str(time.time()))
                submitted = False
                try:
                    sent_at = time.time()
                    try:
                        delivery_id = getattr(update, "_control_delivery_id", None)
                        if delivery_id is not None:
                            async with self.session_locks[target]:
                                if self.muted() or not self.state.attachment_delivery_pending(target, delivery_id):
                                    update._control_cancelled = True
                                    # Clear/reassign already owns this row; /off
                                    # retains it as provably unsent for /on.
                                    if self.muted():
                                        self.state.defer_control_delivery(delivery_id, tr('bridge.control.paused'))
                                    if kind == "compact":
                                        self.state.set_setting(f"compact_pending:{target}", "0")
                                    return False
                                if not self.state.start_attachment_delivery(delivery_id):
                                    update._control_cancelled = True
                                    if kind == "compact":
                                        self.state.set_setting(f"compact_pending:{target}", "0")
                                    return False
                        update._control_send_attempted = True
                        try:
                            await self.starling.send_control(target, payload)
                        except (StarlingControlNotSent, StarlingSpawnError):
                            # The helper checked the actual composer under its
                            # send lock and refused before inserting anything.
                            # Keep FIFO waiting for a modal/draft to disappear.
                            update._control_send_attempted = False
                            raise
                    finally:
                        self.tui_gate_requested.add(target)
                    submitted = True
                    # The helper typed and submitted the command and the
                    # composer is free: only Claude's result is left to prove.
                    update._control_submitted = True
                    if kind == "compact":
                        await self._verify_submitted_control(
                            transcript, transcript_offset, kind, value, target,
                            sent_at=sent_at,
                        )
                except (StarlingError, OSError):
                    # Once Enter was sent, /compact may be executing even if
                    # its audit record is late or malformed. Keep the guard
                    # until PostCompact/StopFailure/stale expiry resolves it.
                    if kind == "compact" and not submitted:
                        self.state.set_setting(f"compact_pending:{target}", "0")
                    raise
                if kind == "compact":
                    # Pre/PostCompact may finish while control audit awaits JSONL.
                    # A late /compact acknowledgement must not restart its card.
                    if self.state.get_setting(f"compact_pending:{target}") == "0":
                        return True
                    if before_pct is not None:
                        self.state.set_setting(f"compact_before:{target}", str(before_pct))
                    async def notify_compact() -> None:
                        await self._compact_message(update.effective_message.get_bot(), target,
                                                    str(info.get("title") or target), before_pct,
                                                    request_started_at=sent_at)
                    notifications = getattr(update, "_control_notifications", None)
                    if notifications is None:
                        await notify_compact()
                    else:
                        notifications.append(notify_compact)
                    return True
                async def offer_confirmation(_: str) -> None:
                    current = await self.starling.inspect(target)
                    self._model_switch_target(current, value)
                    notifications = getattr(update, "_control_notifications", None)
                    notice_update = update
                    if notifications is not None:
                        notice_update = SimpleNamespace(effective_message=SimpleNamespace(
                            reply_text=update._control_direct_reply,
                        ))
                    async def notify_choice() -> None:
                        # Defer the claim together with the network operation:
                        # its existing failure handler must release tui_alert.
                        await self._reply_model_switch_choice(
                            notice_update, current, value,
                            transcript=transcript,
                            transcript_offset=transcript_offset,
                            previous_capture=captured_at(before) if before else None,
                            busy=busy,
                        )
                    if notifications is None:
                        await notify_choice()
                    else:
                        notifications.append(notify_choice)

                success, result = await self._wait_control_result(
                    target,
                    kind,
                    value,
                    on_confirmation=offer_confirmation,
                    transcript=transcript, transcript_offset=transcript_offset,
                    previous_pane=previous_pane,
                    previous_capture=captured_at(before) if before else None,
                    sent_at=sent_at,
                    previous_model=model_name(before) if before else None,
                    previous_effort=previous_effort, require_audit=not busy,
                )
                if result == MODEL_CONFIRMATION_PENDING:
                    return True
                if not success:
                    raise StarlingError(result)
                if kind == "model":
                    verified = await self._verify_model_snapshot(
                        target, value, captured_at(before) if before else None
                    )
                    if verified is False:
                        detail = tr('bridge.model.status_detail')
                        raise StarlingError(tr('bridge.model.unknown_state', detail=detail))
                    if busy:
                        result = tr('bridge.model.next_reply', result=result)
                audited = await self._audit_control_result(
                    target, kind, value, transcript, transcript_offset,
                )
                if not busy and not audited:
                    raise StarlingError(tr('bridge.audit.no_command'))
            await self._session_reply(update, target, result)
            return True
        except (StarlingError, OSError) as exc:
            detail = str(exc)
            update._control_error = detail
            delivery_id = getattr(update, "_control_delivery_id", None)
            if delivery_id is not None and not getattr(update, "_control_send_attempted", False):
                # Persist the proof before Telegram I/O: notification failure
                # or cancellation must not turn a safe retry into uncertain.
                if isinstance(exc, StarlingControlRejected):
                    self.state.finish_attachment_delivery(delivery_id, detail, permanent=True)
                    update._control_failed = True
                else:
                    if isinstance(exc, StarlingControlNotSent) and "modal dialog" in detail:
                        detail = tr('bridge.control.retry_when_free')
                    else:
                        detail = tr('bridge.control.retrying', detail=detail)
                    self.state.defer_control_delivery(
                        delivery_id, detail, blocked=self._delivery_needs_owner(exc),
                    )
                    update._control_deferred = True
                # The durable summary is the single notice, and retries its
                # Telegram delivery if needed. Do not also send a plain reply.
                return False
            if not getattr(update, "_quiet_errors", False):
                try:
                    await self._session_reply(update, target,
                        detail if tr('bridge.audit.unknown_marker') in detail.casefold()
                        else tr('bridge.control.confirm_failed', kind=kind, detail=detail)
                    )
                except TelegramError:
                    if delivery_id is None:
                        raise
                    # The queue summary retains the failure for the owner.
                    logger.warning("Control failure notice failed for delivery %s",
                                   delivery_id, exc_info=True)
            return False

    async def _inspect_idle_stable(self, session_id: str) -> dict[str, Any]:
        first = await self._inspect_ready(session_id)
        first_claude = first.get("claude") or {}
        if not claude_is_free(first_claude):
            raise StarlingError(tr('bridge.control.busy'))
        # A terminal prompt can arrive independently from Telegram between the
        # first registry read and send. Re-read after a short quiet window and
        # require the same process/session to still be idle.
        await asyncio.sleep(0.4)
        second = await self._inspect_ready(session_id)
        second_claude = second.get("claude") or {}
        identity = (
            str(first_claude.get("pid") or ""),
            str(first_claude.get("sessionId") or ""),
        )
        second_identity = (
            str(second_claude.get("pid") or ""),
            str(second_claude.get("sessionId") or ""),
        )
        if identity != second_identity or not claude_is_free(second_claude):
            raise StarlingError(tr('bridge.control.state_changed'))
        pane = await self.starling.capture(session_id, 14)
        if self._tui_looks_busy(pane):
            raise StarlingError(tr('bridge.control.tui_busy'))
        return second

    @staticmethod
    def _tui_looks_busy(pane: str) -> bool:
        tail = "\n".join(pane.splitlines()[-14:])
        if re.search(r"[✢✻✶✽✺✹✸✷].*\(\d+[smh]", tail):
            return True
        lowered = tail.lower()
        return any(
            marker in lowered
            for marker in (
                "esc to interrupt",
                "running tool",
                "crystallizing…",
                "thinking…",
                "working…",
            )
        )

    def _compact_started_since(self, session_id: str, sent_at: float) -> bool:
        """A PreCompact hook arrived for this session after the given send."""
        try:
            started = float(self.state.get_setting(f"compact_started:{session_id}") or "0")
        except ValueError:
            return False
        return started > 0 and started >= sent_at - 1.0

    def _compact_in_progress(self, session_id: str) -> bool:
        raw = self.state.get_setting(f"compact_pending:{session_id}")
        try:
            started_at = float(raw or "0")
        except ValueError:
            started_at = 0.0
        if started_at <= 0:
            return False
        # A missing PostCompact hook must not lock a session forever.
        if time.time() - started_at > 1800:
            self.state.set_setting(f"compact_pending:{session_id}", "0")
            return False
        return not self._announced_compaction_is_off(session_id)

    @staticmethod
    def _normalize_control_value(value: str) -> str:
        return value.strip().strip("`\"'“”‘’«»").strip()

    @staticmethod
    def _effort_target_from_result(line: str) -> str | None:
        match = re.fullmatch(
            r"Set effort level to ([^()\r\n]+?)"
            r"(?: and saved as your default for new sessions|"
            r" \(saved as your default for new sessions\): [^\r\n]+)?",
            line.strip().removeprefix("⎿").strip(), re.IGNORECASE,
        )
        target = Bridge._normalize_control_value(match[1]).casefold() if match else None
        return target if target in EFFORT_LEVELS else None

    @staticmethod
    def _control_notice(line: str, kind: str) -> str | None:
        prefix = "Set model to " if kind == "model" else "Set effort level to "
        # Remove only known TUI decoration and a neighbouring status column.
        line = line.strip().removeprefix("⎿").strip().split(" | ", 1)[0].rstrip()
        if kind == "failure":
            return line if (
                line.startswith(("You don't have usage credits", "Kept model as "))
                or re.fullmatch(r"(?:Opus|Fable|Sonnet|Haiku)[^|]* (?:is not available|is unavailable)(?: on your plan)?[.!]?", line)
            ) else None
        if not line.startswith(prefix):
            return None
        target = line[len(prefix):].removesuffix(" and saved as your default for new sessions")
        target = Bridge._normalize_control_value(target)
        valid = (Bridge._model_identity(target) is not None if kind == "model"
                 else Bridge._effort_target_from_result(line) is not None)
        return line if valid else None

    @staticmethod
    def _control_result_lines(pane: str, kind: str) -> list[str]:
        """Read only the contiguous notification block just above the composer."""
        lines = ANSI_SGR_RE.sub("", pane).splitlines()
        composers = [i for i, line in enumerate(lines) if re.fullmatch(r"❯\s*", line)]
        if not composers:
            return []
        index = composers[-1] - 1
        # A composer has a ruler above it. Without it, prose/picker rows are
        # indistinguishable from a prompt, so the screen is not evidence.
        while index >= 0 and not lines[index].strip():
            index -= 1
        # Named sessions carry their title inside the rule: "──── name ─".
        if index < 0 or not re.fullmatch(r"[─━-]{3,}(?:[ \t]+\S.*?[ \t]+[─━-]+)?", lines[index].strip()):
            return []
        ruler_width = len(lines[index].strip())
        index -= 1
        if kind == "effort":
            while index >= 0 and (not lines[index].strip() or re.fullmatch(
                r"\s*[◐◑●○]\s+(?:low|medium|high|max)\s+·\s+/effort\s*", lines[index]
            )):
                index -= 1
            if index >= 0:
                raw = lines[index]
                notice = Bridge._control_notice(raw, kind)
                level = Bridge._effort_target_from_result(notice) if notice else None
                previous = next((line.strip() for line in reversed(lines[:index]) if line.strip()), "")
                # Busy notices are right-aligned; idle replies immediately follow
                # their explicit slash-command echo. Neither accepts body prose.
                if level and "(saved as your default for new sessions): " in notice and (
                    (len(raw) - len(raw.lstrip()) >= 20
                     and abs(len(raw.rstrip()) - ruler_width) <= 2)
                    or previous == f"❯ /effort {level}"
                ):
                    return [notice]
        result = []
        while index >= 0:
            line = lines[index]
            if not line.strip():
                if result:
                    break
                index -= 1
                continue
            notice = Bridge._control_notice(line, kind)
            if notice is None:
                break
            result.append(notice)
            index -= 1
        preceding = lines[:index + 1]
        nonempty = [i for i, raw in enumerate(preceding) if raw.strip()]
        spinners = [i for i, raw in enumerate(preceding)
                    if re.match(r"\s*[✢✻✶✽✺✹✸✷]", raw)]
        answers = [i for i, raw in enumerate(preceding)
                   if re.match(r"\s*[⏺●]", raw)]
        # Busy UI separates answer text from notices. Without that boundary,
        # any preceding prose makes bare trailing notices ambiguous.
        if nonempty and (not spinners or (answers and answers[-1] > spinners[-1])):
            return []
        if spinners and any(
            raw.strip() and not any(Bridge._control_notice(raw, item)
                                   for item in ("model", "effort", "failure"))
            for raw in preceding[spinners[-1] + 1:]
        ):
            return []
        return list(reversed(result))

    async def _audit_control_result(
        self, session_id: str, kind: str, value: str,
        transcript: Path | None, offset: int, *,
        requested_value: str | None = None, exact_request: bool = True,
    ) -> bool:
        """Re-read the audit at each evidence boundary, including before reply."""
        if transcript is None:
            return False
        try:
            actual = await asyncio.to_thread(
                self._control_from_transcript, transcript, offset, reject_multiple=True,
            )
        except ValueError as exc:
            if "/compact" in str(exc):
                self.state.set_setting(f"compact_pending:{session_id}", str(time.time()))
            raise StarlingError(tr('bridge.audit.corrupt_unknown', exc=exc)) from exc
        if actual is None:
            return False
        if actual[0] != kind:
            if actual[0] == "compact":
                self.state.set_setting(f"compact_pending:{session_id}", str(time.time()))
            raise StarlingError(tr('bridge.audit.unexpected_command', kind=kind, actual=actual[0]))
        expected = requested_value if requested_value is not None else value
        matches = (self._model_result_matches(f"Set model to {value}", actual[1])
                   if kind == "model" and not exact_request else actual[1] == expected.strip())
        if not matches:
            raise StarlingError(tr('bridge.audit.value_mismatch'))
        return True

    def _control_result_message(
        self, line: str, kind: str, value: str, *, exact_display: bool = False
    ) -> tuple[bool, str]:
        if kind == "model":
            target = self._model_target_from_result(line)
            matches = (
                target is not None and target.casefold() == value.casefold().strip()
                if exact_display else self._model_result_matches(line, value)
            )
            if not matches:
                return False, tr('bridge.model.unconfirmed')
            suffix = (
                tr('bridge.model.saved_default')
                if "saved as your default" in line else ""
            )
            return True, tr('bridge.model.success', line=line, suffix=suffix)
        target = self._effort_target_from_result(line)
        if target != value.casefold().strip():
            return False, tr('bridge.effort.mismatch')
        return True, tr('bridge.effort.selected', value=value)

    async def _wait_control_result(
        self, session_id: str, kind: str, value: str, *,
        on_confirmation: Callable[[str], Awaitable[None]] | None = None,
        transcript: Path | None = None, transcript_offset: int = 0,
        previous_pane: str | None = None, previous_capture: float | None = None,
        sent_at: float | None = None, previous_model: str | None = None,
        exact_display: bool = False, requested_value: str | None = None,
        exact_request: bool = True, require_audit: bool = False,
        previous_effort: str | None = None,
    ) -> tuple[bool, str]:
        marker = f"/{kind}" if not value else f"/{kind} {value}"
        deadline = time.monotonic() + 15
        previous_lines = self._control_result_lines(previous_pane or "", kind)
        pending: tuple[bool, str] | None = None

        async def audited() -> bool:
            found = await self._audit_control_result(
                session_id, kind, value, transcript, transcript_offset,
                requested_value=requested_value, exact_request=exact_request,
            )
            return found or not require_audit

        while time.monotonic() < deadline:
            await audited()
            line = None
            if transcript is not None:
                try:
                    line = await asyncio.to_thread(
                        self._model_result_from_transcript, transcript, transcript_offset, kind
                    )
                except ValueError as exc:
                    raise StarlingError(tr('bridge.audit.corrupt', exc=exc)) from exc
            if line is not None:
                if line.startswith(("Set model to ", "Set effort level to ")):
                    pending = self._control_result_message(line, kind, value, exact_display=exact_display)
                elif "Kept model as" in line:
                    return False, tr('bridge.model.unchanged')
                else:
                    return False, self._control_failure_reason(line)
                if await audited():
                    return pending

            pane = await self.starling.capture(session_id, 45)
            section = pane.rsplit(marker, 1)[-1] if marker in pane else pane
            # Only legacy callers rely on command echoes. Real commands pin
            # their pre-send screen and accept the bounded notification area.
            if previous_pane is None:
                lines = [notice for raw in section.splitlines()
                         if (notice := self._control_notice(raw, kind))] if marker in pane else []
            else:
                current_lines = self._control_result_lines(pane, kind)
                remaining = list(previous_lines)
                lines = []
                for notice in current_lines:
                    if notice in remaining:
                        remaining.remove(notice)
                    else:
                        lines.append(notice)
                # Keep the pre-send counts: a transient unreadable/redrawn
                # composer must not turn a restored old notice into evidence.
            if lines:
                results = [self._control_result_message(notice, kind, value, exact_display=exact_display)
                           for notice in lines]
                if all(item[0] for item in results):
                    pending = results[-1]
                elif any(item[0] for item in results):
                    return False, tr('bridge.model.conflicting_notices')
                else:
                    pending = results[-1]
                if await audited():
                    return pending

            failure_lines = section.splitlines()
            if previous_pane is not None:
                before_lines = self._control_result_lines(previous_pane, "failure")
                failure_lines = self._control_result_lines(pane, "failure")
                failure_lines = [raw for raw in failure_lines if raw not in before_lines]
            elif marker not in pane:
                failure_lines = []
            failure_section = "\n".join(failure_lines)
            unavailable = ("You don't have usage credits", "not available on your plan",
                           "is not available", "is unavailable")
            if any(pattern in failure_section for pattern in unavailable):
                if previous_pane is None:
                    await self.starling.key(session_id, "Escape")
                return False, self._control_failure_reason(failure_section)
            if "Kept model as" in failure_section:
                return False, tr('bridge.model.unchanged')

            if sent_at is not None:
                info = await self.starling.inspect(session_id)
                tui = info.get("tui") if isinstance(info.get("tui"), dict) else {}
                if kind == "model" and tui.get("class") == "model-switch-choice":
                    self._model_switch_target(info, value)
                    if on_confirmation is not None:
                        await audited()
                        await on_confirmation(pane)
                        return False, MODEL_CONFIRMATION_PENDING
                    await asyncio.sleep(0.4)
                    continue
                snapshot = self._snapshot_for_info(info)
                stamp = captured_at(snapshot) if snapshot else None
                effective = model_name(snapshot) if snapshot else tr('bridge.model.unknown')
                # A timestamp refresh alone is never proof. The name must
                # change from a known previous model after submission.
                fresh = stamp is not None and stamp >= int(sent_at) and (
                    previous_capture is None or stamp >= previous_capture
                )
                previous_identity = self._model_identity(previous_model or "")
                effective_identity = self._model_identity(effective)
                if (kind == "model" and fresh and previous_identity is not None
                        and effective_identity is not None
                        and previous_identity != effective_identity
                        and value.casefold().strip() != "auto"):
                    matched, result = self._control_result_message(
                        f"Set model to {effective}", kind, value, exact_display=exact_display,
                    )
                    if matched:
                        pending = True, result
                if kind == "effort" and fresh and previous_effort in EFFORT_LEVELS:
                    # The raw session field is reliable; _kzc_snapshot.effort
                    # can be inherited from global settings and is not proof.
                    raw_effort = snapshot.get("effort") if snapshot else None
                    effective_effort = raw_effort.get("level") if isinstance(raw_effort, dict) else None
                    if effective_effort == value and effective_effort != previous_effort:
                        pending = self._control_result_message(f"Set effort level to {value}", kind, value)
            if pending is not None and await audited():
                return pending
            modal = self._last_modal_block(section)
            if kind == "model" and self._is_model_confirmation(modal, value):
                if on_confirmation is not None:
                    await audited()
                    await on_confirmation(modal)
                    return False, MODEL_CONFIRMATION_PENDING
                return False, tr('bridge.model.wait_confirmation')
            await asyncio.sleep(0.4)
        return False, tr('bridge.control.timeout')

    @staticmethod
    def _last_modal_block(section: str) -> str:
        """Return only the most recent small TUI block around selectable rows."""
        lines = section.splitlines()[-24:]
        choice_indexes = [
            index
            for index, line in enumerate(lines)
            if re.search(r"(?:❯|^\s*[>●○])", line)
            or re.search(r"^\s*\d+[.)]\s+", line)
        ]
        if not choice_indexes:
            return ""
        group = [choice_indexes[-1]]
        for index in reversed(choice_indexes[:-1]):
            if group[0] - index <= 2:
                group.insert(0, index)
            else:
                break
        previous_choices = [index for index in choice_indexes if index < group[0]]
        start = max(0, group[0] - 8)
        if previous_choices:
            start = max(start, previous_choices[-1] + 1)
        end = min(len(lines), group[-1] + 5)
        return "\n".join(lines[start:end])

    @staticmethod
    def _model_identity(value: str) -> tuple[str, tuple[int, ...], str, str] | None:
        """Parse whole model identities, never substring-match alias/version tokens."""
        value = Bridge._normalize_control_value(value).casefold()
        value = value.removesuffix(" (default)")
        aliases = {"opus": "opus", "fable": "fable", "sonnet": "sonnet",
                   "haiku": "haiku", "auto": "auto"}
        if value in aliases:
            return aliases[value], (), "", ""
        # Context variants occur in display names and in explicit model IDs.
        context = ""
        variant = re.search(r"(?:\[|\(|[- ])(1m|200k)(?: context)?[\])]?\Z", value)
        if variant:
            context = variant[1]
            value = value[:variant.start()].rstrip()
        release = ""
        dated = re.search(r"-(\d{8})\Z", value)
        if dated:
            release = dated[1]
            value = value[:dated.start()]
        match = re.fullmatch(
            r"(?:claude[- ])?(opus|fable|sonnet|haiku)(?:[- ](\d+(?:[.-]\d+)*))?",
            value,
        )
        if match is None:
            return None
        version = tuple(int(part) for part in re.split(r"[.-]", match[2])) if match[2] else ()
        return match[1], version, context, release

    @staticmethod
    def _model_result_matches(line: str, value: str) -> bool:
        target = Bridge._model_target_from_result(line)
        expected = Bridge._model_identity(value)
        actual = Bridge._model_identity(target) if target else None
        if expected is None or actual is None or expected[0] != actual[0]:
            return False
        # auto is a selection mode; a concrete automatic selection is not proof.
        if expected[0] == "auto":
            return actual == expected
        if expected[1] and expected[1] != actual[1]:
            return False
        if expected[2] != actual[2]:
            return False
        return not expected[3] or expected[3] == actual[3]

    async def _verify_model_snapshot(
        self,
        session_id: str,
        value: str,
        previous_capture: float | None,
        *,
        exact_display: bool = False,
    ) -> bool | None:
        """Confirm the effective model from the structured statusline snapshot."""
        deadline = time.monotonic() + 8.0
        observed_mismatch = False
        while time.monotonic() < deadline:
            try:
                info = await self.starling.inspect(session_id)
            except StarlingError:
                await asyncio.sleep(0.25)
                continue
            snapshot = self._snapshot_for_info(info)
            if snapshot is None:
                await asyncio.sleep(0.25)
                continue
            stamp = captured_at(snapshot)
            effective = model_name(snapshot)
            if exact_display and effective.casefold() == value.casefold().strip():
                return True
            if (
                not exact_display
                and value.lower().strip() == "auto"
                and effective != tr('bridge.model.unknown')
            ):
                return True
            if not exact_display and self._model_result_matches(
                f"Set model to {effective}", value
            ):
                return True
            # A slash command often does not trigger a new statusline render
            # until the next turn. A mismatching snapshot captured no later
            # than the pre-command one is stale, not evidence of failure.
            if previous_capture is not None and (
                stamp is None or stamp <= previous_capture
            ):
                await asyncio.sleep(0.25)
                continue
            observed_mismatch = True
            await asyncio.sleep(0.25)
        return False if observed_mismatch else None

    @staticmethod
    def _choice_lines(section: str) -> list[str]:
        return [
            line
            for line in section.splitlines()
            if re.search(r"(?:❯|^\s*[>●○])", line)
            or re.search(r"^\s*\d+[.)]\s+", line)
        ]

    @staticmethod
    def _is_affirmative_model_choice(line: str) -> bool:
        lowered = line.lower()
        if re.search(r"\b(no|cancel|keep|stay)\b", lowered):
            return False
        if "default" in lowered or "always" in lowered:
            return False
        return "switch to" in lowered or bool(
            re.search(r"\b(yes|continue|confirm)\b", lowered)
        )

    @classmethod
    def _is_model_confirmation(cls, section: str, value: str) -> bool:
        lowered = section.lower()
        choices = cls._choice_lines(section)
        if not choices or not any(
            cls._is_affirmative_model_choice(line) for line in choices
        ):
            return False
        # Legacy picker: "Switch to ..." + "Enter to confirm".
        if "switch to" in lowered and "enter to confirm" in lowered:
            return True
        # Newer Claude Code asks again when prior output must be re-read
        # without cached context. Keep the matcher structural and conservative
        # so an unrelated Yes/No dialog can never receive Enter.
        history_markers = (
            "re-read",
            "reread",
            "full history",
            "entire history",
            "full conversation",
            "entire conversation",
            "cached context",
            "without cache",
            "prior output",
        )
        # This helper is reached only while handling the exact `/model <value>`
        # command marker. Claude's wording does not always repeat either the
        # target alias or the word "model", so requiring either would leave the
        # newer confirmation stuck. The history warning plus a unique
        # affirmative choice is the stable, sufficiently narrow signature.
        del value
        return any(marker in lowered for marker in history_markers)

    @staticmethod
    def _control_failure_reason(section: str) -> str:
        if "You don't have usage credits" in section:
            return tr('bridge.model.no_credits')
        for line in section.splitlines():
            stripped = line.strip(" ⎿")
            if "not available" in stripped or "unavailable" in stripped:
                return stripped[:500]
        return tr('bridge.model.unavailable')

    async def _display_health(self, sessions: list[dict]) -> str:
        parsed = await asyncio.to_thread(parser_self_check)
        lines = [tr("bridge.display.parser_ok" if parsed else "bridge.display.parser_failed")]
        owners = {str(item["id"]): item for item in sessions if item.get("active")}
        for session, current, busy in self.display_monitor.live_sessions(owners):
            lines.append(tr("bridge.display.version", session=session, version=current.version,
                            missing=current.missing(time.monotonic(), busy), threshold=MISSING_TURNS,
                            tools=current.missing_tools(time.monotonic(), busy)))
        if len(lines) == 1:
            lines.append(tr("bridge.display.version_pending"))
        return "\n".join(lines)

    async def _watch_display_version(self, application: Application) -> None:
        owners = self.live_owners
        if not owners or self.registry_suspended or not self.registry_available:
            return
        if not self.display_monitor.sessions:
            return
        for session, current, busy in self.display_monitor.live_sessions(owners):
            if not current.changed_version:
                continue
            unresolved = {tool: prompt for prompt, (tool, _) in current.tool_turns.items()
                          if prompt not in current.parsed_tools}
            if unresolved:
                events = await asyncio.to_thread(read_work_events, self.config.data_dir / "activity-tools",
                                                 session, current.generation, since=self.started_at)
                for event in events:
                    prompt = unresolved.pop(event.get("tool_use_id"), None)
                    if prompt is not None:
                        current.parsed_tools.append(prompt)
            now = time.monotonic()
            missing_display = self.display_monitor.seen_frames and current.missing(now, busy) >= MISSING_TURNS
            missing_tools = current.missing_tools(now, busy) >= MISSING_TURNS
            if not missing_display and not missing_tools:
                continue
            key = "display_version_warned:" + current.version
            if self.state.get_setting(key) or self.muted() or self.state.owner_chat() is None:
                continue
            if not await self._reserve_outgoing(application.bot, mode="try"):
                return
            # Telegram may accept a send even if the response times out.
            # Persist the attempt first to prevent duplicate upgrade alerts.
            self.state.set_setting(key, "1")
            await application.bot.send_message(chat_id=self.state.owner_chat(),
                text=tr("bridge.display.tool_warning" if missing_tools and not missing_display else
                        "bridge.display.upgrade_warning", version=current.version))

    async def health(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        try:
            sessions = await self.starling.list_sessions()
            active = [item for item in sessions if item.get("active")]
            busy = [
                item
                for item in active
                if str((item.get("claude") or {}).get("status")) == "busy"
            ]
            disk = shutil.disk_usage(self.config.workspaces_dir)
            pending_events = len(list(self.config.events_dir.glob("*.json")))
            await self._reply_general(update,
                tr(
                    'bridge.health.overview',
                    bridge_name=BRIDGE_NAME,
                    active=len(active),
                    busy=len(busy),
                    disk=disk.free // 1024 // 1024 // 1024,
                    pending_events=pending_events,
                    muted=tr('bridge.health.off') if self.muted() else tr('bridge.health.on'),
                    limit=self.config.max_attachment_bytes // 1024 // 1024,
                    api=self.config.telegram_api_base or tr('bridge.health.cloud'),
                    voice=self.config.groq_model if self.whisper else tr('bridge.health.no_voice'),
                ) + "\n" + self._display_status() + "\n" + await self._display_health(sessions)
            )
        except (StarlingError, OSError) as exc:
            await self._reply_general(update, tr('bridge.health.failed', exc=exc))

    async def help(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        await self._reply_general(update,
            tr('bridge.help.commands', bridge_name=BRIDGE_NAME, note=f"{HELP_NOTE}\n\n" if HELP_NOTE else "")
        )

    async def interrupt(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        del context
        if not self.allowed(update):
            return
        session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr('bridge.session.select_first'))
            return
        self._background_control(self._interrupt_session(update, session_id))

    async def _wait_terminal_control(
        self, update: Update, session_id: str, operation: Awaitable[None],
    ) -> None:
        task = asyncio.create_task(operation)
        notice = None
        try:
            _, pending = await asyncio.wait({task}, timeout=0.5)
            if pending:
                try:
                    notice = await self._reply_session(
                        update, session_id, tr('bridge.control.key_queued'),
                    )
                except TelegramError:
                    logger.debug("Unable to show terminal wait notice", exc_info=True)
            await task
        finally:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)
            if notice is not None:
                try:
                    await update.get_bot().delete_message(
                        chat_id=update.effective_chat.id, message_id=notice.message_id,
                    )
                except TelegramError:
                    logger.debug("Unable to remove terminal wait notice", exc_info=True)

    async def _interrupt_session(self, update: Update, session_id: str) -> None:
        try:
            # starling serializes physical terminal writes. Waiting for the current
            # atomic paste must not hold admission or the session-selection lock.
            await self._reply_session(update, session_id, await self._stop_turn(
                session_id, lambda: self._apply_interrupt(session_id, self._wait_terminal_control(
                    update, session_id, self.starling.interrupt(session_id)))))
        except StarlingError as exc:
            await self._reply_session(update, session_id, tr('bridge.control.interrupt_failed', exc=exc))

    async def _apply_interrupt(self, session_id, operation):
        await operation
        async with self.session_locks[session_id]:
            cursor = self.state.cursor(session_id)
            if cursor is not None:
                self.state.save_cursor(
                    session_id,
                    claude_session_id=cursor.get("claude_session_id"),  # type: ignore[arg-type]
                    transcript_path=cursor.get("transcript_path"),  # type: ignore[arg-type]
                    byte_offset=int(cursor.get("byte_offset", 0)),
                    last_status="interrupted",
                    pending=False,
                )

    async def _watch_drafts(self, application):
        while True:
            try:
                draft_session = await self.work_cards.tick(application.bot)
                await self._send_typing_status(application, self.active_sessions_cache, draft_session)
            except Exception as exc:
                logger.debug("Draft observer deferred: %s", type(exc).__name__)
            await asyncio.sleep(1)

    async def capture(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        """/cap: the terminal tail with its keys in one message that redraws itself."""
        del context
        if not self.allowed(update):
            return
        session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr('bridge.session.select_first'))
            return
        await self._capture_session(update, session_id)

    async def _capture_session(self, update: Update, session_id: str) -> None:
        try:
            info = await self.starling.inspect(session_id)
            if not info.get("active"):
                raise StarlingError(tr('bridge.session.stopped_detail'))
            pane = await self.starling.capture(session_id, SCREEN_CAPTURE_LINES)
        except (StarlingError, OSError) as exc:
            await self._reply_session(update, session_id, tr('bridge.capture.failed', exc=exc))
            return
        await self._reply_session(
            update, session_id, self._screen_text(pane), parse_mode=ParseMode.HTML,
            reply_markup=self._screen_keyboard(session_id),
        )

    keys = capture

    @staticmethod
    def _screen_text(pane: str) -> str:
        text = pane or tr('bridge.capture.empty')
        if len(text) > SCREEN_MAX_CHARS:
            # The prompt and any open dialog are at the bottom of the pane.
            text = "…\n" + text[-SCREEN_MAX_CHARS:]
        return f"<pre>{html.escape(text)}</pre>"

    def _screen_keyboard(self, session_id: str) -> InlineKeyboardMarkup:
        # One group per drawn screen: pressing any key spends the whole set,
        # so a stale screen can never press a key twice or in another session.
        group_id = f"tui-screen:{session_id}:{uuid.uuid4().hex}"

        def button(label: str, **extra: object) -> InlineKeyboardButton:
            token = self.state.create_action(
                "tui_screen", {"session_id": session_id, **extra},
                ttl=SCREEN_BUTTON_TTL, group_id=group_id,
            )
            style = {"Enter": "success", "Escape": "danger"}.get(extra.get("key"))
            if not extra:
                style = "primary"
            return InlineKeyboardButton(label, callback_data=f"action:{token}",
                                        **(self._button_style(session_id, style) if style else {}))

        def key(name: str) -> InlineKeyboardButton:
            return button(TUI_KEY_LABELS[name], key=name)

        return InlineKeyboardMarkup([
            [key("Up"), key("Enter"), key("Escape")],
            [key("Down"), key("Tab")],
            [key("1"), key("2"), key("3"), key("4"), key("5")],
            [key("6"), key("7"), key("8"), key("9")],
            [button(tr('bridge.screen.refresh')), button(tr('bridge.screen.close'), close=True)],
        ])

    async def _screen_callback(self, update: Update, payload: dict) -> None:
        query = update.callback_query
        session_id = str(payload.get("session_id") or "")
        key = payload.get("key")
        if not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id) or (
                key is not None and key not in TUI_KEY_LABELS):
            await update.effective_message.reply_text(tr('bridge.control.invalid_key'))
            return
        if payload.get("close"):
            # 08.12 owner: "close" removes the whole screen, not only its keys.
            # Telegram refuses deleting old messages; then drop the keys.
            try:
                await query.message.delete()
                return
            except TelegramError:
                pass
            try:
                await query.edit_message_reply_markup(reply_markup=None)
            except BadRequest:
                pass
            return
        before = None
        try:
            info = await self.starling.inspect(session_id)
            if not info.get("active"):
                raise StarlingError(tr('bridge.session.already_stopped'))
            if key is not None:
                before = await self.starling.capture(session_id, SCREEN_CAPTURE_LINES)
                await self._wait_terminal_control(update, session_id, self.starling.key(session_id, str(key)))
                await asyncio.sleep(SCREEN_REDRAW_DELAY)
            pane = await self.starling.capture(session_id, SCREEN_CAPTURE_LINES)
            if key is not None and pane == before:
                # A slow redraw: look once more before showing the old screen.
                await asyncio.sleep(SCREEN_REDRAW_DELAY)
                pane = await self.starling.capture(session_id, SCREEN_CAPTURE_LINES)
        except (StarlingError, OSError) as exc:
            await self._reply_session(update, session_id, tr('bridge.capture.failed', exc=exc))
            try:
                await query.edit_message_reply_markup(reply_markup=None)
            except BadRequest:
                pass
            return
        try:
            await query.edit_message_text(
                self._screen_text(pane), parse_mode=ParseMode.HTML,
                reply_markup=self._screen_keyboard(session_id),
            )
        except BadRequest as exc:
            if "not modified" not in str(exc).lower():
                raise
            # Same screen: still hand back fresh keys, the old set is spent.
            await query.edit_message_reply_markup(reply_markup=self._screen_keyboard(session_id))

    async def unreadable(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        """Сообщение дошло, но читать в нём нечего.

        Так бывает, когда Telegram отдаёт сообщение без поля текста — например
        с разметкой, которую не понимает промежуточный сервер Bot API. Раньше
        такое просто исчезало: ни в диалоге, ни в журнале. Молчащий отказ хуже
        отказа: отправитель считает, что сообщение доставлено.
        """
        del context
        if not self.allowed(update):
            return
        message = update.effective_message
        if message is None:
            return
        rich = self._rich_message_text(message)
        if rich:
            self.remember_chat(update)
            await self._handle_user_text(update, rich)
            return
        logger.warning(
            "НЕЧИТАЕМОЕ id=%s поля=%s",
            update.update_id,
            sorted(k for k in message.to_dict() if k not in ("message_id", "date", "chat", "from")),
        )
        await self._reply_general(update,
            tr('bridge.message.unreadable')
        )

    @staticmethod
    def _rich_message_text(message: Any) -> str:
        """Текст сообщения нового формата Bot API 10 (поле ``rich_message``).

        Мост сам отправляет rich-разметку через ``sendRichMessage``, но на
        приёме библиотека 22.8 такого поля ещё не знает и кладёт его в
        ``api_kwargs``, оставляя ``message.text`` пустым. Без этого разбора
        любое сообщение с заголовком приходило пустой оболочкой.
        """
        raw = None
        try:
            raw = (message.api_kwargs or {}).get("rich_message")
        except Exception:  # pragma: no cover - защита от смены модели данных
            raw = None
        if raw is None:
            try:
                raw = message.to_dict().get("rich_message")
            except Exception:  # pragma: no cover
                return ""
        if isinstance(raw, str):
            return raw.strip()
        if isinstance(raw, dict):
            for key in ("markdown", "text", "caption", "content"):
                value = raw.get(key)
                if isinstance(value, str) and value.strip():
                    return value.strip()
            if "blocks" in raw:
                # Содержимое в журнал не пишем: это личная переписка.
                flat = _flatten_rich(raw["blocks"])
                if flat:
                    return flat
            logger.warning("rich_message незнакомого вида: поля=%s", sorted(raw))
        return ""

    async def text(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        del context
        if not self.allowed(update):
            return
        self.remember_chat(update)
        message = update.effective_message
        raw_text = message.text or ""
        text = raw_text if raw_text.strip() else self._rich_message_text(message)
        if not text:
            # Never a silent exit: the owner must learn the message was empty.
            await self.unreadable(update, SimpleNamespace())
            return
        await self._handle_user_text(update, text)
        update_id = getattr(update, "update_id", None)
        if update_id is not None and not self.state.update_processed(update_id):
            self.state.claim_update(update_id)

    def _session_title(self, session_id: str) -> str:
        observed = next((info.get("title") for info in self.active_sessions_cache
                         if info.get("id") == session_id), None)
        return self.state.session_title(session_id, str(observed) if observed else None)

    async def _capture_text_route(self, update: Update) -> dict[str, Any]:
        message = update.effective_message
        reply = _user_reply(message)
        pending = self._pending_text_questions()
        topic_session = self._topic_target(update)
        if reply is not None:
            binding = self.state.get_setting(f"hook_reply:{reply.message_id}")
            if binding:
                origin, current = None, None
                try:
                    origin = json.loads(binding)
                    current = self._current_question(origin) if isinstance(origin, dict) else None
                except (ValueError, TypeError):
                    pass
                if current is not None:
                    return {"kind": "question", "payload": current}
                # Preserve the original question even after closure. A bare
                # yes/1 must never become an ordinary prompt or a newer answer.
                if isinstance(origin, dict) and origin.get("session_id"):
                    return {"kind": "question", "payload": origin}
            session_id = self._reply_target(update) or topic_session
            if session_id:
                candidates = [item for item in pending if item.get("session_id") == session_id]
                if len(candidates) == 1:
                    return {"kind": "question", "payload": candidates[0]}
                if len(candidates) > 1:
                    return {"kind": "ambiguous", "questions": candidates}
                return {"kind": "session", "session_id": session_id, "switch_active": False,
                        "unlinked_reply": self.state.route_for_message(reply.message_id) is None}
            # Legacy/expired/foreign Replies follow the selected recipient at
            # admission, retaining the quote. A later route cannot retarget it.
            return {"kind": "session", "session_id": await self._live_target(),
                    "switch_active": False, "unlinked_reply": True}
        if topic_session:
            pending = [item for item in pending if item.get("session_id") == topic_session]
            if not pending:
                return {"kind": "session", "session_id": topic_session, "switch_active": False}
        if len(pending) > 1:
            return {"kind": "ambiguous", "questions": pending}
        if pending:
            return {"kind": "question", "payload": pending[0]}
        return {"kind": "session", "session_id": await self._live_target(),
                "switch_active": True, "unlinked_reply": reply is not None}

    @staticmethod
    def _forward_note(message: Any) -> str:
        """Name the author of a forwarded message, as far as Telegram reveals it."""
        origin = getattr(message, "forward_origin", None)
        if origin is None:
            return ""
        user = getattr(origin, "sender_user", None)
        chat = getattr(origin, "sender_chat", None) or getattr(origin, "chat", None)
        name = (
            getattr(user, "full_name", None)
            or getattr(origin, "sender_user_name", None)
            or getattr(chat, "title", None)
            or getattr(origin, "author_signature", None)
            or ""
        )
        name = " ".join(str(name).split())[:100]
        return tr('bridge.forward.author', name=name) if name else tr('bridge.forward.hidden')

    def _unlinked_reply_note(self, message: Any) -> str:
        """Keep "this answers that picture" when a forwarded dialog replies to itself."""
        reply = _user_reply(message)
        if reply is None:
            return ""
        item = self.state.attachment_for_message(reply.message_id)
        if item is not None and item.get("path"):
            return tr('bridge.reply.path', item=item['path'])
        quoted = " ".join(str(getattr(reply, "text", None) or getattr(reply, "caption", None) or "").split())
        return tr('bridge.reply.quote', quoted=quoted[:200]) if quoted else tr('bridge.reply.no_text')

    async def _handle_user_text(
        self, update: Update, text: str, *, route: dict[str, Any] | None = None
    ) -> None:
        message = update.effective_message
        # Reserved keyboard labels are actions in every text ingress, including
        # rich messages and Reply. They must never become prompts or answers.
        if await self._session_key_pressed(update, text):
            return
        text = text.strip()
        if self.muted():
            await message.reply_text(tr('bridge.message.bridge_off'))
            return
        route = await self._capture_text_route(update) if route is None else route
        if route["kind"] == "ambiguous":
            titles = ", ".join(str(item.get("title") or item.get("session_id") or "Claude")
                               for item in route["questions"])
            await message.reply_text(self._hook_text(
                tr('bridge.question.which', titles=titles)
            ))
            return
        if route["kind"] == "stale":
            await message.reply_text(tr('bridge.question.unmatched'))
            return
        if route["kind"] == "question":
            if not route.get("_durable"):
                # Text answers also own a durable intent before writing the
                # decision file; a disk error or restart must retain the answer.
                captured = {**route, "chat_id": getattr(getattr(update, "effective_chat", None), "id", None)}
                item = self.state.claim_attachment(
                    getattr(update, "update_id", None), str(route["payload"]["session_id"]),
                    "", tr("input.text"), text, getattr(message, "message_id", None),
                    file_id=None, kind="text", question_route=captured, inbox_only=True,
                )
                if item is None:
                    return
                self.work_cards.record_owner_message(item["session_id"])
                earlier = self.state.pending_question_inputs(str(route["payload"]["session_id"]))
                if earlier and earlier[0]["id"] != item["id"]:
                    # A voice already owns this question's earlier FIFO slot.
                    # Keep text admission fast, but never answer past its STT.
                    bot = message.get_bot() if hasattr(message, "get_bot") else None
                    if bot is not None:
                        self._schedule_attachment_queue(SimpleNamespace(bot=bot), session_id=item["session_id"], wake=True)
                    return
                captured["_durable"] = True
                durable_update = SimpleNamespace(effective_message=message,
                    effective_chat=getattr(update, "effective_chat", None), _input_id=item["id"])
                await self._handle_user_text(durable_update, text, route=captured)
                self._settle_question_input(item, captured)
                return
            # Voice recognition may have taken minutes; never retarget its answer.
            pending_question = self._current_question(route["payload"])
            if pending_question is None:
                await message.reply_text(
                    tr("question.closed_saved")
                )
                return
            if pending_question.get("kind") == "elicitation":
                try:
                    content = json.loads(text)
                except json.JSONDecodeError:
                    route["_invalid"] = True
                    await message.reply_text(tr("question.json_invalid"))
                    return
                if not isinstance(content, dict):
                    route["_invalid"] = True
                    await message.reply_text(tr("question.json_required"))
                    return
                await self._finish_elicitation(update, pending_question, allow=True, content=content)
            else:
                await self._advance_question(update, pending_question, text)
            return
        session_id = route.get("session_id")
        if not session_id:
            self.state.claim_attachment(
                getattr(update, "update_id", None), "", "", tr("input.text"),
                self._forward_note(message) + (self._unlinked_reply_note(message) if route.get("unlinked_reply") else "") + text,
                getattr(message, "message_id", None), file_id=None, kind="text", inbox_only=True,
            )
            await message.reply_text(
                tr("input.no_sessions")
            )
            return
        text = (self._forward_note(message)
                + (self._unlinked_reply_note(message) if route.get("unlinked_reply") else "") + text)
        await self._route_prompt(update, session_id, text,
                                 switch_active=bool(route.get("switch_active")))

    async def voice(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if not self.allowed(update):
            return
        update_id = getattr(update, "update_id", None)
        def claim_refused() -> None:
            # A refused voice must not come back later, maybe to another recipient.
            if update_id is not None:
                self.state.claim_update(update_id)
        if self.muted():
            claim_refused()
            await update.effective_message.reply_text(tr("bridge.enable_first"))
            return
        self.remember_chat(update)
        message = update.effective_message
        # Only a recorded voice message is transcribed. An audio file the
        # owner attaches as a file is delivered as that file (owner, 05.12).
        voice = message.voice
        if voice is None:
            return
        if self.whisper is None:
            if update_id is None or self.state.claim_update(update_id):
                await message.reply_text(tr("voice.no_stt"))
            return
        suffix = Path(str(getattr(voice, "file_name", "") or "")).suffix.lower()
        if suffix not in AUDIO_TYPES:
            # An unnamed track still declares its type; a wrong label makes
            # the provider refuse a recording it could have transcribed.
            declared = str(getattr(voice, "mime_type", "") or "").lower()
            suffix = next((name for name, kind in AUDIO_TYPES.items() if kind == declared), ".ogg")
        spoken_caption = str(getattr(message, "caption", "") or "").strip()
        route = await self._capture_text_route(update)
        if route["kind"] in {"ambiguous", "stale"}:
            claim_refused()
            await self._handle_user_text(update, "", route=route)
            return
        session_id = str(route.get("session_id") or (route.get("payload") or {}).get("session_id") or "")
        title = self._session_title(session_id)
        question_route = None
        if route["kind"] == "question":
            question_route = {**route, "chat_id": getattr(update.effective_chat, "id", None)}
        item = self.state.claim_attachment(
            getattr(update, "update_id", None), session_id,
            str(self.config.inbox_dir / f"voice-{uuid.uuid4().hex}{suffix}"), tr("input.voice"),
            self._forward_note(message) + (self._unlinked_reply_note(message) if route.get("unlinked_reply") else "")
            + (spoken_caption + "\n" if spoken_caption else ""),
            getattr(message, "message_id", None), file_id=voice.file_id, kind="text",
            question_route=question_route, inbox_only=question_route is not None or not session_id,
            input_in_session_topic=self._topic_target(update) == session_id,
            title=title,
            reply_to_message_id=route.get("reply_to_message_id"),
        )
        if item is not None:
            if session_id:
                self.work_cards.record_owner_message(session_id)
            if (voice.duration or 0) > self.config.max_voice_seconds or (voice.file_size or 0) > self.config.max_voice_bytes:
                self.state.finish_attachment_download(item["id"], tr("voice.limit"), permanent=True)
            if question_route is None:
                if not session_id:
                    await message.reply_text(
                        tr("voice.no_sessions")
                    )
                self._remember_queued_signal(update)
                if session_id:
                    self._background_receipt(update, session_id, title)
            self._schedule_attachment_queue(SimpleNamespace(bot=context.bot), session_id=session_id, wake=True)

    def _question_input_applied(self, item: dict, route: dict) -> bool:
        event_id = str(route["payload"].get("event_id") or "")
        for pending in self.state.pending_questions():
            if pending.get("event_id") == event_id and item["id"] in (pending.get("_input_ids") or []):
                return True
        if not re.fullmatch(r"[A-Za-z0-9_-]+", event_id):
            return False
        try:
            receipt = json.loads((self.config.decisions_dir / f"{event_id}.json").read_text())
        except (OSError, ValueError):
            return False
        return item["id"] in (receipt.get("input_ids") or [])

    def _settle_question_input(self, item: dict, route: dict) -> bool:
        if route.get("_invalid"):
            self.state.fail_question_input(item["id"], tr("question.json_error"))
            return True
        if self._question_input_applied(item, route):
            self.state.finish_question_input(item["id"])
            return True
        if self._current_question(route["payload"]) is None:
            self.state.release_question_input(item["id"])
            return True
        self.state.defer_question_input(item["id"], time.time() + 5)
        return False

    async def _deliver_question_inputs(self, bot: Any, session_id: str) -> None:
        # Answers must bypass prompts waiting on that very question. Only inputs
        # explicitly bound to an event/index may take this control path.
        async with self.question_input_locks[session_id]:
            for item in self.state.pending_question_inputs(session_id):
                if item["download_status"] != "ready" or item["next_download_at"] > time.time():
                    break
                route = json.loads(item["question_route"])
                if self._current_question(route["payload"]) is None:
                    if self._question_input_applied(item, route):
                        self.state.finish_question_input(item["id"])
                    else:
                        chat_id = route.get("chat_id") or self.state.owner_chat()
                        # Commit before notification: a Telegram timeout may
                        # mean it was delivered. Do not repeat that notice or
                        # block later answers; the text and reason stay /queue.
                        self.state.release_question_input(item["id"])
                        try:
                            await self._session_send(bot, session_id, bot.send_message, chat_id=chat_id, text=(
                                tr("question.closed_saved")
                            ))
                        except TelegramError:
                            logger.warning("Closed question notice failed for input %s; answer saved in queue",
                                           item["id"], exc_info=True)
                    continue
                chat_id = route.get("chat_id") or self.state.owner_chat()
                async def reply_text(text: str, **kwargs: Any) -> Any:
                    return await self._session_send(bot, session_id, bot.send_message, chat_id=chat_id, text=text, **kwargs)
                update = SimpleNamespace(
                    effective_message=SimpleNamespace(
                        message_id=item["telegram_message_id"], reply_text=reply_text,
                        get_bot=lambda: bot, reply_to_message=None,
                    ), effective_chat=SimpleNamespace(id=chat_id),
                    _quiet_errors=bool(item["attempts"]), _input_id=item["id"],
                )
                route["_durable"] = True
                await self._handle_user_text(update, item["caption"], route=route)
                if not self._settle_question_input(item, route):
                    break

    def _incoming_topic(self, update: Update) -> dict | None:
        thread_id = getattr(getattr(update, "effective_message", None), "message_thread_id", None)
        chat = getattr(update, "effective_chat", None)
        if isinstance(thread_id, int) and chat is not None:
            return self.topics.lookup(chat.id, thread_id)
        return None

    def _topic_target(self, update: Update) -> str | None:
        topic = self._incoming_topic(update)
        return topic["session_id"] if topic else None

    async def _resolve_target(self, update: Update) -> str | None:
        # Control commands still require an unambiguous Reply target. Ordinary
        # message intake separately retains unknown Replies with the recipient.
        if _user_reply(update.effective_message) is not None:
            routed = self._reply_target(update) or self._topic_target(update)
            if routed is None:
                await update.effective_message.reply_text(
                    tr("reply.unknown_target")
                )
        else:
            routed = self._topic_target(update) or await self._live_target()
        if routed and not getattr(update, "callback_query", None):
            self.work_cards.record_owner_message(routed)
        return routed

    def _reply_target(self, update: Update) -> str | None:
        reply = _user_reply(update.effective_message)
        if reply is not None:
            message_id = reply.message_id
            routed = self.state.route_for_message(message_id)
            if routed is not None:
                return routed
            incoming = self.state.attachment_for_message(message_id)
            return str(incoming["session_id"]) if incoming and incoming["session_id"] else None
        return None

    def _tui_controls_keyboard(
        self, session_id: str, waiting: dict[str, object] | None = None,
    ) -> InlineKeyboardMarkup:
        group_id = (self._waiting_action_group(session_id) if waiting else
                    f"tui-key:{session_id}:{uuid.uuid4().hex}")

        def button(key: str) -> InlineKeyboardButton:
            token = self.state.create_action(
                "tui_key",
                {**(waiting or {}), "session_id": session_id, "key": key},
                ttl=300,
                group_id=group_id,
            )
            style = {"Enter": "success", "Escape": "danger"}.get(key)
            return InlineKeyboardButton(
                TUI_KEY_LABELS[key], callback_data=f"action:{token}",
                **(self._button_style(session_id, style) if style else {}),
            )

        return InlineKeyboardMarkup(
            [
                [button("Up"), button("Enter"), button("Escape")],
                [button("Down"), button("Tab")],
                [button("1"), button("2"), button("3"), button("4"), button("5")],
                [button("6"), button("7"), button("8"), button("9")],
            ]
        )

    @staticmethod
    def _prompt_delivery_id(update: Update, session_id: str) -> str:
        """Bind one Telegram message to one durable starling delivery receipt.

        Telegram can redeliver an update after a poller restart or a lost
        acknowledgement.  Reusing this identifier lets starling return the exact
        prior receipt instead of pasting the same owner prompt twice.  Tests
        and non-Telegram callers without message identity get a fresh nonce.
        """
        message = getattr(update, "effective_message", None)
        chat = getattr(update, "effective_chat", None)
        chat_id = getattr(chat, "id", None)
        message_id = getattr(message, "message_id", None)
        update_id = getattr(update, "update_id", None)
        if chat_id is None and message_id is None and update_id is None:
            source = f"telegram-v1\0{session_id}\0{uuid.uuid4().hex}"
        else:
            source = (
                f"telegram-v1\0{session_id}\0{chat_id}\0"
                f"{message_id}\0{update_id}"
            )
        return hashlib.sha256(source.encode("utf-8")).hexdigest()

    async def _queue_prompt_behind_attachments(
        self, update: Update, session_id: str, text: str, *, switch_active: bool,
    ) -> bool:
        if not self.state.has_pending_attachments(session_id):
            return False
        await self._enqueue_prompt(update, session_id, text, switch_active=switch_active)
        return True

    async def _enqueue_prompt(
        self, update: Update, session_id: str, text: str, *, switch_active: bool,
    ) -> None:
        # No I/O before the recipient, bytes and update claim are durable. The
        # selected session may change while the worker waits for a human draft.
        title = self._session_title(session_id)
        update_id = getattr(update, "update_id", None)
        if (getattr(update, "callback_query", None)
                or str(getattr(update.effective_message, "text", "") or "").startswith("/")):
            # The control update was claimed by guard. Its generated prompt is
            # still deduplicated by the originating Telegram message identity.
            update_id = None
        item = self.state.claim_attachment(
            update_id, session_id, "", tr("input.text"), text,
            getattr(update.effective_message, "message_id", None),
            file_id=None, kind="text", title=title,
            input_in_session_topic=self._topic_target(update) == session_id,
        )
        if item is None:
            if getattr(update, "callback_query", None) is not None:
                await self._session_reply(update, session_id,
                    tr("input.already_accepted")
                )
            return
        if not getattr(update, "callback_query", None):
            self.work_cards.record_owner_message(session_id)
        if switch_active:
            self.state.set_active_session(session_id)
        self._remember_queued_signal(update)
        message = update.effective_message
        bot = message.get_bot() if hasattr(message, "get_bot") else getattr(update, "get_bot", lambda: None)()
        if bot is not None:
            self._schedule_attachment_queue(SimpleNamespace(bot=bot), session_id=session_id, wake=True)
        self._background_receipt(update, session_id, title)

    def _background_receipt(self, update: Update, session_id: str, title: str) -> None:
        # Advisory Telegram receipts cannot block the next admission. Delivery
        # ownership is already in SQLite even if this UI task is interrupted.
        task = asyncio.create_task(self._delivery_receipt(update, session_id, title, queued=True))
        self.receipt_tasks.add(task)
        task.add_done_callback(self.receipt_tasks.discard)
        task.add_done_callback(self._attachment_task_finished)

    async def _route_prompt(
        self, update: Update, session_id: str, text: str, *,
        switch_active: bool = True, ack_label: str | None = None,
    ) -> None:
        await self._enqueue_prompt(update, session_id, text, switch_active=switch_active)

    def _restore_cursor(
        self, session_id: str, previous: dict[str, object] | None
    ) -> None:
        current = previous or self.state.cursor(session_id)
        if current is None:
            return
        self.state.save_cursor(
            session_id,
            claude_session_id=current.get("claude_session_id"),  # type: ignore[arg-type]
            transcript_path=current.get("transcript_path"),  # type: ignore[arg-type]
            byte_offset=int(current.get("byte_offset", 0)),
            last_status=current.get("last_status"),  # type: ignore[arg-type]
            pending=bool(previous and previous.get("pending")),
        )

    async def _inspect_ready(self, session_id: str) -> dict[str, Any]:
        info: dict[str, Any] = {}
        deadline = time.monotonic() + 45.0
        delay = 0.25
        while True:
            info = await self.starling.inspect(session_id)
            if not info.get("active"):
                return info
            claude = info.get("claude") or {}
            claude_session_id = str(claude.get("sessionId") or "")
            if claude_session_id and claude.get("transcript"):
                return info
            if UUID_RE.fullmatch(claude_session_id):
                return info
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(delay, remaining))
            delay = min(delay * 1.5, 2.0)
        raise StarlingError(tr("session.start_timeout"))

    async def _session_reply(self, update: Update, session_id: str | None, text: str, **kwargs: Any) -> Any:
        if session_id and self.topics.enabled and hasattr(update, "get_bot"):
            bot = update.get_bot()
            return await self._session_send(bot, session_id, bot.send_message,
                                            chat_id=update.effective_chat.id, text=text, **kwargs)
        sent = await update.effective_message.reply_text(text, **kwargs)
        return self._record_session_message(session_id, sent)

    async def _reply_session(
        self, update: Update, session_id: str, text: str, **kwargs: Any
    ) -> Any:
        sent = await self._session_reply(update, session_id, text, **kwargs)
        if sent is not None and session_id:
            self.state.remember_route(sent.message_id, session_id)
        return sent

    async def _reply_long(self, update: Update, session_id: str, text: str) -> None:
        for chunk in split_text(text):
            await self._reply_session(update, session_id, chunk)

    def _enqueue_text(self, session_id: str, title: str, text: str, source_key: str, *,
                      source: dict | None = None, stopped_final: dict | None = None) -> str:
        body = text if self.state.active_session() == session_id else tr("session_reply", title=title, text=text)
        return self._enqueue_delivery(
            session_id, source_key,
            {**({"stopped_final": stopped_final} if stopped_final else {}),
             "heading": redact(tr("session_reply", title=title, text="")) if body != text else "",
             "parts": [{"kind": "rich", "text": chunk, "status": "pending"}
                       for chunk in split_rich_text(redact(body))]}, source=source,
        )

    async def send_session_text(
        self, application: Application, session_id: str, title: str, text: str,
        *, source_key: str | None = None, source: dict | None = None,
    ) -> None:
        if self.state.owner_chat() is None:
            return
        if source_key is None:
            cursor = self.state.cursor(session_id) or {}
            source_key = "text:" + hashlib.sha256(
                json.dumps([cursor, text], sort_keys=True).encode()
            ).hexdigest()
        self._enqueue_text(session_id, title, text, source_key, source=source)
        await self._drain_deliveries(application, session_id)

    async def _unknown_notice(
        self, bot: Any, chat_id: int, item: dict, *, mode: OutgoingMode,
    ) -> None:
        if item["notice"] == "sent" or not item["session_id"]:
            return
        payload = item["payload"]
        if time.time() < float(payload.get("notice_retry_at", 0)):
            return
        if not await self._reserve_outgoing(bot, session_id=item["session_id"], mode=mode):
            return
        # Persist the retry deadline before dispatch, including process death
        # during send. Repeating this recovery button never replays the answer.
        payload["notice_retry_at"] = time.time() + 30.0
        self.state.update_delivery(item["id"], payload=payload, notice="sending")
        try:
            sent = await self._session_send(bot, item["session_id"], bot.send_message,
                chat_id=chat_id,
                text=_unknown_delivery_text(payload),
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(
                    tr("delivery.retry"), callback_data=f"delivery:{item['id']}"
                ), InlineKeyboardButton(tr("delivery.skip"), callback_data=f"delivery-skip:{item['id']}")]]),
            )
            self.state.remember_route(sent.message_id, item["session_id"])
            self.state.update_delivery(item["id"], notice="sent")
        except RetryAfter as exc:
            delay = exc.retry_after
            seconds = delay.total_seconds() if hasattr(delay, "total_seconds") else float(delay)
            payload["notice_retry_at"] = time.time() + max(30.0, seconds)
            self.state.update_delivery(item["id"], payload=payload, notice="unknown")
        except TelegramError:
            self.state.update_delivery(item["id"], notice="unknown")
        except Exception:
            self.state.update_delivery(item["id"], notice="unknown")
            raise

    async def _failed_delivery_notice(
        self, bot: Any, chat_id: int, item: dict, *, mode: OutgoingMode,
    ) -> None:
        if item.get("notice") == "sent":
            return
        failed = next((part for part in item["payload"]["parts"] if part.get("status") == "failed"), {})
        name = str(failed.get("filename") or tr("media.default_name"))
        try:
            sent = await self._send_background_message(bot, _session_id=item["session_id"], _mode=mode,
                chat_id=chat_id,
                text=tr("delivery.file_failed", name=name),
                reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(
                    tr("delivery.retry"), callback_data=f"delivery:{item['id']}"
                )]]),
            )
            self.state.remember_route(sent.message_id, item["session_id"])
            self.state.update_delivery(item["id"], notice="sent")
        except TelegramError:
            logger.warning("File failure notice deferred")

    async def _deliver_item(
        self, bot: Any, chat_id: int, delivery_id: str, *, explicit: bool = False,
        mode: OutgoingMode = "paced",
    ) -> bool:
        item = self.state.delivery(delivery_id)
        if item is None or item["status"] in {"sent", "cancelled"}:
            return True
        if not explicit and self.registry_suspended:
            return False
        source = item["payload"].get("source")
        if not explicit and source is None and self._source(item["session_id"])["transcript_path"]:
            self.state.update_delivery(delivery_id, status="cancelled")
            return True
        if source is not None and not self._source_allowed(item["session_id"], source):
            self.state.update_delivery(delivery_id, status="cancelled")
            return True
        if not explicit:
            if self.muted():
                return False
            if item["payload"].get("stopped_final"):
                if not self._stopped_final_allowed(item):
                    return False
            elif not await self._eligible_session(item["session_id"]):
                return False
        if item["status"] == "failed":
            await self._failed_delivery_notice(bot, chat_id, item, mode=mode)
            return True
        payload = item["payload"]
        parts = payload["parts"]
        session_id = item["session_id"]
        retired = False

        def still_eligible() -> bool:
            nonlocal retired
            latest = self.state.delivery(delivery_id)
            if latest is None or latest["status"] == "cancelled":
                retired = True
                return False
            if self.muted() or self.registry_suspended:
                return False
            if source is not None and not self._source_allowed(session_id, source):
                self.state.update_delivery(delivery_id, status="cancelled")
                retired = True
                return False
            if payload.get("stopped_final"):
                return self._stopped_final_allowed(latest)
            return session_id in (self.live_owners or {})

        async def send_rich(*, chat_id, text, **thread):
            markdown = _rich_safe_markdown(text)
            data = {"chat_id": chat_id, **thread, "rich_message": {"markdown": markdown}}
            if not self.config.telegram_api_base:
                return await bot._post("sendRichMessage", data=data)

            async def cloud_send():
                try:
                    receipt = await _cloud_send_rich_message(
                        self.config.telegram_bot_token, chat_id, markdown, client=self._rich_client(), **thread)
                except _CloudRichUnavailable as exc:
                    raise BadRequest("cloud rich transport unavailable") from exc
                return {"message_id": receipt}

            return await self.outbound.process_request(cloud_send, (), {}, "sendRichMessage", data, None)

        index = 0
        while index < len(parts):
            latest = self.state.delivery(delivery_id)
            if latest is None or latest["status"] == "cancelled":
                return True
            if not explicit and self.registry_suspended:
                return False
            if source is not None and not self._source_allowed(item["session_id"], source):
                self.state.update_delivery(delivery_id, status="cancelled")
                return True
            part = parts[index]
            if part["status"] == "sent":
                index += 1
                continue
            if (delivery_id, index) in self.pending_acks:
                await self._commit_part_receipt(delivery_id, index, chat_id, part["kind"])
                payload = self.state.delivery(delivery_id)["payload"]
                parts = payload["parts"]
                index += 1
                continue
            if part["status"] in {"unknown", "sending"}:
                part["status"] = "unknown"
                self.state.update_delivery(delivery_id, payload=payload, status="unknown")
                await self._unknown_notice(bot, chat_id, self.state.delivery(delivery_id), mode=mode)
                return False
            kind = part["kind"]
            post = getattr(bot, "_post", None)
            if kind == "rich" and not self.config.telegram_api_base and not callable(post):
                parts[index:index + 1] = [
                    {"kind": "plain", "text": chunk, "status": "pending"}
                    for chunk in split_text(part["text"])
                ]
                self.state.update_delivery(delivery_id, payload=payload)
                continue
            if not explicit and not await self._reserve_outgoing(
                bot, session_id=session_id, mode=mode, can_send=still_eligible,
            ):
                return retired
            part["status"] = "sending"
            self.state.update_delivery(delivery_id, payload=payload)
            try:
                if kind == "rich":
                    result = await self._session_send(bot, session_id, send_rich, chat_id=chat_id, journaled=True, text_limit=30_000,
                                                      heading=payload.get("heading", "") if index == 0 else "", text=part["text"])
                    message_id = result.get("message_id") if isinstance(result, dict) else None
                    if message_id is None:
                        raise NetworkError("sendRichMessage returned no receipt")
                    message_id = MessageLedger._positive_id(message_id)
                    if message_id is None:
                        raise NetworkError("sendRichMessage returned an invalid receipt")
                elif kind == "display_document":
                    sent = await self._session_send(bot, session_id, bot.send_document, chat_id=chat_id,
                                                   journaled=True, heading=payload.get("heading", "") if index == 0 else "", document=part["text"].encode(),
                                                   filename="Claude.txt", caption=part["caption"])
                    message_id = sent.message_id
                elif kind == "file":
                    staged = Path(part["path"])
                    if (not staged.resolve().is_relative_to((self.config.outbox_dir / "files").resolve())
                            or not staged.is_file()
                            or staged.stat().st_size > self.config.max_attachment_bytes):
                        raise OSError(errno.EINVAL, "queued Claude file is unavailable or exceeds attachment limit")
                    sent = await self._send_file(bot, chat_id, Path(part["path"]),
                                                filename=part["filename"], caption=part["caption"], session_id=session_id, journaled=True)
                    message_id = sent.message_id
                else:
                    sent = await self._session_send(bot, session_id, bot.send_message, chat_id=chat_id, journaled=True,
                                                    heading=payload.get("heading", "") if index == 0 else "", text=part["text"])
                    message_id = sent.message_id
            except (_CloudRichUnavailable, BadRequest, InvalidToken) as exc:
                if kind == "rich" and (
                    not isinstance(exc, InvalidToken) or "method not found" in str(exc).lower()
                ):
                    logger.warning("Rich message for %s sent as plain text: %s",
                                   item["session_id"], _redact_secrets(str(exc), self.config.telegram_bot_token))
                    parts[index:index + 1] = [
                        {"kind": "plain", "text": chunk, "status": "pending"}
                        for chunk in split_text(part["text"])
                    ]
                    self.state.update_delivery(delivery_id, payload=payload)
                    continue
                if kind == "file" and isinstance(exc, BadRequest):
                    part["status"] = "failed"
                    self.state.update_delivery(delivery_id, payload=payload, status="failed", notice="")
                    await self._failed_delivery_notice(bot, chat_id, self.state.delivery(delivery_id), mode=mode)
                    return True
                part["status"] = "pending"
                self.state.update_delivery(delivery_id, payload=payload)
                raise
            except OSError as exc:
                if kind == "file" and exc.errno in {
                    errno.ENOENT, errno.EINVAL, errno.EFBIG, errno.ENAMETOOLONG,
                    errno.EACCES, errno.EPERM, errno.ENOTDIR, errno.EISDIR,
                }:
                    part["status"] = "failed"
                    self.state.update_delivery(delivery_id, payload=payload, status="failed", notice="")
                    await self._failed_delivery_notice(bot, chat_id, self.state.delivery(delivery_id), mode=mode)
                    return True
                part["status"] = "pending"
                self.state.update_delivery(delivery_id, payload=payload)
                raise
            except NetworkError:
                part["status"] = "unknown"
                self.state.update_delivery(delivery_id, payload=payload, status="unknown")
                await self._unknown_notice(bot, chat_id, self.state.delivery(delivery_id), mode=mode)
                return False
            except asyncio.CancelledError:
                # Keep sending persisted: startup turns it into unknown.
                raise
            except Exception:
                part["status"] = "pending"
                self.state.update_delivery(delivery_id, payload=payload)
                raise
            # Later work-card edits must preserve the body Telegram actually
            # displayed, including whether the session heading was needed.
            displayed = getattr(sent, "text", None) if kind == "plain" and self.topics.enabled else None
            self.pending_acks[delivery_id, index] = (int(message_id), displayed if isinstance(displayed, str) else None)
            await self._commit_part_receipt(delivery_id, index, chat_id, kind)
            payload = self.state.delivery(delivery_id)["payload"]
            parts = payload["parts"]
            index += 1
        self.state.complete_delivery(delivery_id, payload.get("event_id"))
        self._settle_watermark(item["session_id"], payload.get("source") or {})
        if payload.get("event_id"):
            Path(payload["event_path"]).unlink(missing_ok=True)
            Path(parts[0]["path"]).unlink(missing_ok=True)
        return True

    async def _commit_part_receipt(self, delivery_id: str, index: int, chat_id: int, kind: str) -> None:
        # Leave "sending" durable until SQLite commits. A restart without
        # this in-memory receipt still recovers as unknown, never pending.
        message_id, displayed = self.pending_acks[delivery_id, index]
        self.state.delivery_ack(delivery_id, index, message_id, displayed_text=displayed)
        del self.pending_acks[delivery_id, index]
        if kind == "rich":
            # Cloud rich sends bypass PTB's result boundary. A secondary
            # ledger failure must never reset the journaled part.
            await self.message_ledger.run(self.message_ledger.observe_result,
                "sendRichMessage", {"chat_id": chat_id}, {"message_id": message_id})

    async def _drain_file_queue(self, application: Application, session_id: str) -> None:
        try:
            await self._drain_deliveries(application, session_id)
        except Exception:
            self.session_failures[session_id] += 1
            delay = min(300, 2 ** min(self.session_failures[session_id], 8))
            self.session_retry_after[session_id] = time.monotonic() + delay
            logger.exception("File delivery failed for %s; retry in %ss", session_id, delay)
        finally:
            self.file_drains.pop(session_id, None)

    async def _drain_deliveries(self, application: Application, session_id: str) -> None:
        worker = self.file_drains.get(session_id)
        if worker is not None and worker is not asyncio.current_task():
            return
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        if self.unverified_finals and self.registry_available and not self.registry_suspended:
            await self._verify_restored_finals(session_id)
        if not await self._eligible_session(session_id) and not any(
                self._stopped_final_allowed(item) for item in self.state.deliveries(session_id)):
            return
        lock = self.delivery_locks[session_id]
        # The same session lock protects owner actions such as selecting a
        # session or muting. Let the unlocked drain do any pacing waits.
        mode = "try" if self.session_locks[session_id].locked() else "paced"
        if mode == "try" and lock.locked():
            return
        async with lock:
            # Eligibility checks and lock contention can both yield. Another
            # drain may have transferred this session to a worker meanwhile.
            if self.file_drains.get(session_id) is not worker:
                return
            for item in self.state.deliveries(session_id):
                if item["id"] in self.direct_deliveries:
                    continue
                # During watch, hand the whole remainder to one worker. All
                # entry points share this check and the same delivery lock.
                if (self.hook_watcher is not None and worker is None and any(
                        part.get("kind") in {"file", "display_document"} and part.get("status") == "pending"
                        for part in item["payload"].get("parts", []))):
                    self.file_drains[session_id] = asyncio.create_task(
                        self._drain_file_queue(application, session_id))
                    return
                if not await self._deliver_item(application.bot, chat_id, item["id"], mode=mode):
                    # An uncertain send waits for the owner's card; it must not
                    # hold back the answers queued after it.
                    if (self.state.delivery(item["id"]) or {}).get("status") == "unknown":
                        continue
                    break

    async def _send_rich_markdown(self, bot: Any, chat_id: int, markdown: str,
                                  *, session_id: str = "") -> list[int]:
        # Also keep receipts for direct callers; session responses use the queue.
        key = "direct:" + uuid.uuid4().hex
        delivery_id = self.state.enqueue_delivery(session_id, key, {"parts": [
            {"kind": "rich", "text": part, "status": "pending"}
            for part in split_rich_text(markdown)
        ]})
        # This command owns a fresh record. Protect it from the registry and
        # watcher while it sends without joining the background session queue.
        self.direct_deliveries.add(delivery_id)
        try:
            await self._deliver_item(bot, chat_id, delivery_id, explicit=True, mode="try")
        finally:
            self.direct_deliveries.discard(delivery_id)
        return [part["message_id"] for part in self.state.delivery(delivery_id)["payload"]["parts"]
                if part.get("message_id") is not None]

    def _transcript_work_signature(self, sessions: list[dict[str, Any]]) -> tuple:
        values = []
        for info in sessions:
            claude = info.get("claude") or {}
            path = str(claude.get("transcript") or "")
            values.append((str(info.get("id") or ""), str(info.get("title") or ""),
                           str(claude.get("sessionId") or ""), path,
                           str(claude.get("status") or ""),
                           self._path_signature(Path(path), content=True) if path else ()))
        return tuple(values)

    def _context_work_signature(self, sessions: list[dict[str, Any]]) -> tuple:
        return tuple((str(info.get("id") or ""),
                      str((info.get("claude") or {}).get("sessionId") or ""),
                      self._path_signature(self.config.status_dir.expanduser() /
                          (str((info.get("claude") or {}).get("sessionId") or "") + ".json")))
                     for info in sessions)

    def _watch_phase_needed(self, name: str, sessions: list[dict[str, Any]]) -> bool:
        # Check just before the phase: earlier phases can enqueue work during
        # this same pass. Pending work always keeps its existing retry/deadline
        # cadence, even if no filesystem bytes changed.
        if name == "_watch_once":
            signature = self._transcript_work_signature(sessions)
            return (signature != self.watcher_signatures.get(name)
                    or time.monotonic() - getattr(self, "watcher_transcripts_at", 0) >= 30
                    or bool(self.session_retry_after)
                    or any(row.get("pending") for row in self.state.cursors().values())
                    or self.state.has_outgoing_work())
        if name == "_process_display_stops":
            return any((self.config.data_dir / "activity").glob("*.stop.json"))
        if name == "_process_events":
            return any(self.config.events_dir.glob("*.json"))
        if name == "_process_outbox":
            return (any((self.config.outbox_dir / "pending").glob("*.json"))
                    or self.state.has_outgoing_work())
        if name == "_sync_delivery_signals":
            return self.state.delivery_signals_due()
        if name in {"_retry_question_cards", "_ensure_question_popups"}:
            return bool(self.state.pending_questions())
        if name == "schedule_attachment_queue":
            return (bool(self.state.pending_attachment_sessions())
                    or bool(self.state.queued_attachment_sessions())
                    or bool(self.state.attachment_batches(dirty_only=True))
                    or time.time() >= self.attachment_prune_at)
        if name == "_watch_context_thresholds":
            return self._context_work_signature(sessions) != self.watcher_signatures.get(name)
        return True

    def _prune_decisions(self) -> None:
        pending_receipts = self.state.pending_question_receipts()
        for decision in self.config.decisions_dir.glob("*.json"):
            try:
                if decision.stem not in pending_receipts and time.time() - decision.stat().st_mtime > 3600:
                    decision.unlink(missing_ok=True)
            except OSError:
                # A concurrent hook can consume/remove an expired decision.
                logger.debug("Decision cleanup deferred", exc_info=True)

    async def watch(self, application: Application) -> None:
        # These cards unblock Claude and can arrive during a long pacing wait.
        self.hook_progress = time.monotonic()
        self.hook_watcher = asyncio.create_task(self._watch_interactive_events(application))
        heartbeat = asyncio.create_task(self._watch_heartbeat())
        drafts = asyncio.create_task(self._watch_drafts(application))
        try:
            await self._watch_sessions(application)
        finally:
            tasks = [self.hook_watcher, heartbeat, drafts, *self.file_drains.values()]
            self.hook_watcher = None
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            self.file_drains.clear()

    async def _watch_heartbeat(self) -> None:
        while True:
            try:
                self.refresh_heartbeat()
            except OSError:
                logger.exception("Hook heartbeat update failed")
            await asyncio.sleep(15)

    async def _watch_interactive_events(self, application: Application) -> None:
        while True:
            try:
                if not self.muted():
                    await self._process_events(application, interactive_only=True)
                    if self.live_owners is not None:
                        await self._retry_question_cards(application)
                    await self._settle_cards(application.bot)
                self.hook_progress = time.monotonic()
            except Exception:
                logger.exception("Interactive hook watcher iteration failed")
            await asyncio.sleep(self.config.poll_seconds)

    async def _watch_sessions(self, application: Application) -> None:
        while True:
            try:
                await self.topics.refresh(application.bot)
                if time.monotonic() >= self.activity_prune_at:
                    self.activity_prune_at = time.monotonic() + 60
                    for spool in ("activity", "activity-tools"):
                        await asyncio.to_thread(expire_activity, self.config.data_dir / spool, time.time())
                await self._delete_expired_messages(application.bot)
                expired = self.state.sweep_expired_questions()
                if expired:
                    logger.info("Removed %d expired pending questions", len(expired))
                    for event_id in expired:
                        (self.config.questions_dir / f"{event_id}.json").unlink(
                            missing_ok=True
                        )
                self._prune_decisions()
                now = time.monotonic()
                # Hooks present now force a fresh ownership poll.
                hook_paths = tuple(self.config.events_dir.glob("*.json"))
                sessions = await self._poll_live_owners(hook_events=bool(hook_paths))
                for info in sessions:
                    if (info.get("claude") or {}).get("status") == "busy":
                        self.session_stopped_at.pop(str(info["id"]), None)
                if self.muted():
                    await self._process_muted_question_events()
                    await self._ensure_question_popups()
                    await asyncio.sleep(self.config.poll_seconds)
                    continue
                # Deliver saved responses before optional UI/housekeeping work.
                # A broken hook, typing call or attachment queue cannot starve them.
                async def schedule_attachment_queue() -> None:
                    # Delivery runs in per-session background tasks.
                    self._wake_recovered_attachment_queues(application)
                    self._schedule_attachment_queue(application)

                phases = [
                    (self._sync_delivery_signals, (application.bot,)),
                    (self._watch_once, (application, sessions)),
                    (self._process_outbox, (application, sessions)),
                    (schedule_attachment_queue, ()),
                    # Late hooks are processed in this pass, as before: deferring a
                    # Stop lets _watch_once settle the turn first and lose its final.
                    (self._process_events, (application, sessions, None, False)),
                    (self._process_display_stops, (application, sessions)),
                    (self._watch_display_version, (application,)),
                    (self._ensure_question_popups, ()),
                    (self._watch_tui_gates, (application, sessions)),
                    (self._watch_context_thresholds, (application, sessions)),
                    (self._watch_limits, (application, sessions)),
                    (self._sync_session_keyboard, (application.bot,)),
                    (self._sync_session_topics, (application.bot, sessions)),
                    (self._watch_hook_drift, (application, now)),
                ]
                for phase, args in phases:
                    try:
                        if not self._watch_phase_needed(phase.__name__, sessions):
                            if phase.__name__ == "_watch_once":
                                self.pass_sends.clear()
                            continue
                        # Pin before awaiting; a concurrent new write must be
                        # noticed next pass, not accidentally acknowledged here.
                        transcript_signature = (self._transcript_work_signature(sessions)
                                                if phase.__name__ == "_watch_once" else None)
                        context_signature = (self._context_work_signature(sessions)
                                             if phase.__name__ == "_watch_context_thresholds" else None)
                        await phase(*args)
                        if transcript_signature is not None:
                            self.watcher_signatures["_watch_once"] = transcript_signature
                            self.watcher_transcripts_at = time.monotonic()
                        if context_signature is not None:
                            self.watcher_signatures["_watch_context_thresholds"] = context_signature
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("Watcher phase %s failed", phase.__name__)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Session watcher iteration failed")
            await asyncio.sleep(self.config.poll_seconds)

    async def _sync_session_topics(self, bot: Any, sessions: list[dict]) -> None:
        # Recheck draining sessions between full registry polls.
        # A missing row in the active list alone cannot prove termination.
        chat = self.state.owner_chat()
        if (not self.topics.enabled or chat is None or not self.registry_available
                or getattr(self, "registry_failures", 0)):
            return
        fresh = self.topic_registry_poll != self.registry_polled_at
        if not fresh and not self.topic_stop_deadlines:
            return
        self.topic_registry_poll = self.registry_polled_at
        live = {str(info["id"]) for info in sessions if info.get("active") and info.get("id")}
        if fresh:
            stopped = set()
            for sid in self.state.dismissed_topics(chat):
                if sid in live:
                    continue
                try:
                    if (await self.starling.inspect(sid)).get("active") is False:
                        stopped.add(sid)
                except StarlingError as exc:
                    if "not found" in str(exc).lower():
                        stopped.add(sid)
                except (OSError, ValueError):
                    pass
            self.state.end_dismissed_topics(chat, stopped)
            for sid in stopped:
                self.state.clear_setting(f"topic_wanted:{sid}")
            await self._hand_topics_to_successors(bot, chat, sessions)
        rows = self.state.topics(chat)
        mapped = {row["session_id"] for row in rows}
        self.startup_topics.intersection_update(mapped)
        for sid in self.topic_stop_deadlines.keys() - mapped:
            del self.topic_stop_deadlines[sid]
        for row in rows:
            sid = row["session_id"]
            if not fresh and sid not in self.topic_stop_deadlines:
                continue
            active = sid in live
            silent = False
            if active:
                self.startup_topics.discard(sid)
                self.topic_stop_deadlines.pop(sid, None)
            else:
                if row["status"] == "closed" and (row["retry_at"] is not None and time.time() < row["retry_at"]):
                    continue
                try:
                    info = await self.starling.inspect(sid)
                except StarlingError as exc:
                    # starling forgot a long-gone session: it is stopped for good.
                    if "not found" not in str(exc).lower():
                        continue
                    info = {"active": False}
                except (OSError, ValueError):
                    continue
                if info.get("active") is not False:
                    continue
                if self.state.topic_delivery_pending(sid):
                    now = time.monotonic()
                    if now < self.topic_stop_deadlines.setdefault(sid, now + 60):
                        continue
                silent = sid in self.startup_topics and row["created_at"] < self.started_at
            await self.topics.sync(bot, chat, sid, active=active, title=self._session_title(sid), silent=silent)
            if not active and (self.state.topic(chat, sid) or {}).get("status") in {"closed", "deleted"}:
                self.startup_topics.discard(sid)
                self.topic_stop_deadlines.pop(sid, None)

    async def _adopt_topic(self, chat: int, session_id: str) -> bool:
        """Before a resumed session's first message: take over its predecessor's topic."""
        info = (self.live_owners or {}).get(session_id)
        if not info:
            return False
        return await self._take_over_topics(chat, {session_id: info}, only=session_id)

    async def _hand_topics_to_successors(self, bot: Any, chat: int, sessions: list[dict]) -> None:
        """«Продолжить» on an interrupted topic: the new session talks in the same topic."""
        live = {str(info["id"]): info for info in sessions if info.get("active") and info.get("id")}
        await self._take_over_topics(chat, live)

    async def _take_over_topics(self, chat: int, live: dict[str, dict], *, only: str = "") -> bool:
        taken = False
        for row in self.state.topics(chat):
            old = row["session_id"]
            if row["status"] != "closed" or old in live:
                continue
            successor = self._resumed_successor(old, live)
            if successor is None or (only and str(successor["id"]) != only):
                continue
            new_id = str(successor["id"])
            # Under the old session's lock: its removal may be mid-delete.
            async with self.topics._lock(chat, old):
                if self.state.rebind_topic(row["attempt_id"], new_id):
                    self.state.set_setting(f"topic_wanted:{new_id}", "1")
                    logger.info("topic of %s continues with %s", old, new_id)
                    taken = True
        return taken

    async def _watch_hook_drift(self, application: Application, now: float) -> None:
        """Bounded read-only check every 15 minutes; same alert at most per 6h."""
        if project_family is None or os.environ.get("STARLING_HOOK_DRIFT", "1") == "0":
            return
        if now < self.hook_drift_next_check:
            return
        self.hook_drift_next_check = now + 900
        try:
            projects = project_family(
                self.config.workspaces_dir,
                self.config.workspaces_dir.parent / "worktrees",
            )
            if not projects:
                failures = [tr("hooks.missing_repos")]
            else:
                failures = await asyncio.to_thread(
                    check_hook_drift,
                    projects,
                    canonical_git_hook=Path(
                        "~/.local/libexec/git-pre-commit-build-hook"
                    ).expanduser(),
                    canonical_project_hook=Path(
                        "~/.local/libexec/pre-commit-check.sh"
                    ).expanduser(),
                )
        except (OSError, RuntimeError, subprocess.SubprocessError) as error:
            failures = [tr("hooks.verifier_failed", error_type=type(error).__name__)]
        signature = hashlib.sha256("\n".join(failures).encode()).hexdigest() if failures else ""
        previous = self.state.get_setting("hook_drift_signature") or ""
        try:
            last_alert = float(self.state.get_setting("hook_drift_last_alert") or "0")
        except ValueError:
            last_alert = 0.0
        wall_now = time.time()
        if not failures:
            if previous:
                chat_id = self.state.owner_chat()
                if chat_id is not None:
                    await self._send_background_message(application.bot,
                        chat_id=chat_id, text=tr("hooks.restored")
                    )
            self.state.set_setting("hook_drift_signature", "")
            self.state.set_setting("hook_drift_last_alert", "0")
            return
        if signature == previous and wall_now - last_alert < 21600:
            return
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        detail = "\n".join(f"• {item}" for item in failures[:12])
        if len(failures) > 12:
            detail += tr("hooks.more", count=len(failures) - 12)
        await self._send_background_message(application.bot,
            chat_id=chat_id,
            text=tr("hooks.drift", detail=detail),
        )
        # Persist only after Telegram accepted the alert. A failed send is retried
        # at the next bounded check instead of being silently suppressed.
        self.state.set_setting("hook_drift_signature", signature)
        self.state.set_setting("hook_drift_last_alert", str(wall_now))

    async def _send_file(
        self,
        bot: Any,
        chat_id: int,
        path: Path,
        *,
        filename: str,
        caption: str,
        session_id: str = "",
        journaled: bool = False,
    ) -> Any:
        media_type, _ = mimetypes.guess_type(filename)
        # 08.12: a local Bot API server answers only after it has uploaded the
        # whole file to Telegram; an 11 MB PDF outlived the default wait and the
        # owner got a false "not confirmed". Wait a minute plus 10 s per MB.
        wait = upload_timeout(path)
        if media_type and media_type.startswith("image/"):
            try:
                return await self._session_send(bot, session_id, bot.send_photo,
                    chat_id=chat_id, photo=path, caption=caption[:1024], journaled=journaled,
                    read_timeout=wait, write_timeout=wait,
                )
            except BadRequest:
                # Telegram does not accept every image encoding as a photo;
                # preserve delivery by falling back to a regular document.
                pass
        return await self._session_send(bot, session_id, bot.send_document,
            chat_id=chat_id,
            document=path, journaled=journaled,
            filename=filename,
            caption=caption[:1024],
            read_timeout=wait, write_timeout=wait,
        )

    def _ingest_outbox(self, *, session_id: str | None = None,
                       before: float | None = None, only_event: str | None = None) -> None:
        files_dir = (self.config.outbox_dir / "files").resolve()
        candidates = []
        for event_path in (self.config.outbox_dir / "pending").glob("*.json"):
            try:
                payload = json.loads(event_path.read_text(encoding="utf-8"))
                if not isinstance(payload, dict) or payload.get("id") != event_path.stem:
                    raise ValueError("invalid outbox payload")
                target = str(payload.get("session_id") or "")
                if target not in (self.live_owners or {}):
                    continue
                if self.session_retry_after.get(target, 0) > time.monotonic():
                    continue
                if session_id is not None and target != session_id:
                    continue
                created = float(payload.get("created_at") or event_path.stat().st_mtime)
                if (not payload.get("source") and created < max(self.started_at, self.outbox_cutovers.get(target, self.started_at))
                        and event_path.stem != only_event):
                    continue
                candidates.append((created, int(payload.get("sequence") or 0), event_path, payload))
            except (OSError, ValueError, TypeError):
                logger.warning("Cannot read outbox item %s; retaining for recovery", event_path)
        # Sequence is authoritative within a producer session, even if the wall
        # clock moved backwards. Legacy entries predate numbered publication.
        candidates.sort(key=lambda row: (
            str(row[3].get("session_id") or ""),
            1 if row[1] else 0, row[1] if row[1] else row[0], row[2].name,
        ))
        if only_event is not None:
            stop = next((index for index, row in enumerate(candidates)
                         if row[2].stem == only_event), None)
            if stop is None:
                return
            candidates = candidates[:stop + 1]
        blocked = set()
        for created, _, event_path, payload in candidates:
            target = str(payload.get("session_id") or "")
            if target in blocked:
                continue
            if before is not None and created > before:
                blocked.add(target)
                continue
            event_id = event_path.stem
            target = str(payload.get("session_id") or "")
            staged = Path(str(payload.get("path") or "")).resolve()
            if self.state.event_delivered(event_id):
                if staged.is_relative_to(files_dir):
                    staged.unlink(missing_ok=True)
                event_path.unlink(missing_ok=True)
                continue
            valid_id = bool(EVENT_ID_RE.fullmatch(event_id) or re.fullmatch(re.escape(target) + r"-\d{20}", event_id))
            if (not valid_id
                    or not re.fullmatch(r"s-[A-Za-z0-9._-]+", target)
                    or not staged.is_relative_to(files_dir)):
                logger.warning("Unsafe outbox item %s retained", event_id)
                continue
            filename = Path(str(payload.get("filename") or "file.bin")).name
            caption = str(payload.get("caption") or filename).strip() or filename
            if self.state.active_session() != target:
                caption = f"{target}\n{caption}"
            self._enqueue_delivery(target, "file:" + event_id, {
                "event_id": event_id, "event_path": str(event_path),
                "parts": [{"kind": "file", "path": str(staged), "filename": filename,
                           "caption": redact(caption), "status": "pending"}],
            }, source=payload.get("source") or self._source(target, created))

    async def _process_outbox(
        self, application: Application, sessions: list[dict[str, Any]]
    ) -> None:
        sessions = self._set_live_owners(sessions)
        if self.state.owner_chat() is None:
            return
        for info in sessions:
            await self._baseline_session(info)
        self._ingest_outbox()
        for session_id in self.state.outgoing_sessions():
            if self.session_retry_after.get(session_id, 0) > time.monotonic():
                continue
            try:
                await self._drain_deliveries(application, session_id)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.session_failures[session_id] += 1
                delay = min(300, 2 ** min(self.session_failures[session_id], 8))
                self.session_retry_after[session_id] = time.monotonic() + delay
                logger.exception("Outbox delivery failed for %s; retry in %ss", session_id, delay)

    async def _watch_context_thresholds(
        self, application: Application, sessions: list[dict[str, Any]]
    ) -> None:
        if self.state.owner_chat() is None:
            return
        for info in sessions:
            session_id = str(info.get("id") or "")
            if not session_id or not await self._eligible_session(session_id):
                continue
            snapshot = self._snapshot_for_info(info)
            percentage = context_percentage(snapshot) if snapshot else None
            band = context_band(percentage)
            key = f"context_band:{session_id}"
            previous_raw = self.state.get_setting(key)
            previous = int(previous_raw) if previous_raw and previous_raw.isdigit() else 0
            if band <= previous:
                if band == 0 and previous != 0:
                    self.state.set_setting(key, "0")
                continue
            title = str(info.get("title") or session_id)
            if band >= 95:
                advice = tr("context.auto_compact_soon")
            elif band >= 85:
                advice = tr("context.check_compact")
            else:
                advice = tr("context.filling")
            await self.send_session_text(
                application,
                session_id,
                title,
                tr("context.threshold", percentage=percentage, advice=advice),
            )
            self.state.set_setting(key, str(band))

    def _activity_thread(self, chat_id, session_id):
        row = self.state.topic(chat_id, session_id) if self.topics.enabled else None
        return row["thread_id"] if row and row["status"] == "open" else None

    async def _send_typing_status(
        self, application: Application, sessions: list[dict[str, Any]], draft_session: str | None = None,
    ) -> None:
        chat_id = self.state.owner_chat()
        if chat_id is None or self.muted() or not self.outbound.activity_available():
            return
        selected = self.state.active_session()
        now = time.monotonic()
        candidates = {}
        for info in sessions:
            sid = str(info.get("id") or "")
            if not sid or sid == draft_session or (sid != selected and not self.topics.enabled):
                continue
            thread = self._activity_thread(chat_id, sid)
            if thread is not None or sid == selected:
                candidates[chat_id, thread] = sid

        # Retain the last attempt for fairness across topics, and keep the
        # cooldown if a session disappears and returns between ticks.
        self.typing_sent_at = {key: stamp for key, stamp in self.typing_sent_at.items()
                               if key in candidates or now - stamp < 4}
        attempts = 0
        for key in sorted(candidates, key=lambda key: self.typing_sent_at.get(key, -math.inf)):
            now = time.monotonic()
            if now - self.typing_sent_at.get(key, -math.inf) < 4:
                break
            if self.muted() or chat_id != self.state.owner_chat():
                return
            sid = candidates[key]
            if not await self._eligible_session(sid):
                continue
            # The owner may have switched recipients or answered a question
            # while a previous topic's Telegram call was in flight.
            claude = self.live_owners[sid].get("claude") or {}
            pending = (self.state.cursor(sid) or {}).get("pending")
            if not pending and (sid in self.session_stopped_at or claude.get("status") != "busy"):
                continue
            if self._waiting_for_owner(sid, claude):
                continue
            if key[1] is None and sid != self.state.active_session():
                continue
            if attempts and self._activity_thread(chat_id, sid) != key[1]:
                continue
            address = {"message_thread_id": key[1]} if key[1] is not None else {}
            try:
                with self.outbound.activity_slot(consume=False):
                    self.typing_sent_at[key] = time.monotonic()
                    attempts += 1
                    await application.bot.send_chat_action(chat_id=chat_id, action="typing", **address)
            except ActivityFrameSkipped:
                return
            except Exception:
                # Ephemeral signals have no delivery receipt or topic lifecycle effects.
                pass
            if attempts == 8:
                break

    async def _process_events(
        self,
        application: Application,
        sessions: list[dict[str, Any]] | None = None,
        event_paths: tuple[Path, ...] | None = None,
        interactive_only: bool | None = None,
    ) -> None:
        if interactive_only is True:
            # Interactive hooks already have their own freshness checks. Use
            # the registry cache for titles without changing registry ownership.
            sessions = self.active_sessions_cache
        else:
            if sessions is None:
                sessions = await self._refresh_live_owners()
            sessions = self._set_live_owners(sessions)
        titles = {
            str(item.get("id")): str(item.get("title") or item.get("id"))
            for item in sessions
            if item.get("id")
        }
        def event_order(path: Path) -> tuple[int, str]:
            try:
                return path.stat().st_mtime_ns, path.name
            except OSError:
                return 0, path.name

        # UUID filenames are random; lexical order can process PostCompact
        # before PreCompact. Filesystem creation order preserves hook order.
        paths = self.config.events_dir.glob("*.json") if event_paths is None else event_paths
        for path in sorted(paths, key=event_order):
            if interactive_only is True and self.muted():
                return
            event_id = path.stem
            if self.event_retry_after.get(event_id, 0) > time.monotonic():
                continue
            if not EVENT_ID_RE.fullmatch(event_id):
                logger.warning("Removing hook event with invalid filename: %s", path)
                path.unlink(missing_ok=True)
                continue
            if self.state.event_delivered(event_id):
                path.unlink(missing_ok=True)
                continue
            event = load_event(path)
            if event is None or str(event.get("_bridge_event_id")) != event_id:
                logger.warning("Removing invalid hook event: %s", path)
                path.unlink(missing_ok=True)
                continue
            interactive = _interactive_hook(event)
            if interactive_only is not None and interactive != interactive_only:
                continue
            try:
                delivered = await self._handle_event(
                    application, event_id, event, titles=titles
                )
            except (BadRequest, Forbidden) as exc:
                # Invalid content/permissions will not heal with exponential retry.
                # Save refusal first, so a broken Telegram card cannot leave a hook waiting.
                if interactive:
                    write_decision(self.config.decisions_dir, event_id, "deny")
                    pending = self.state.pending_question(event_id)
                    if pending:
                        self.state.invalidate_action_group(str(pending.get("_action_group") or ""))
                    self.state.invalidate_action_group(f"permission:{event_id}")
                    self.state.clear_pending_question(event_id)
                    (self.config.questions_dir / f"{event_id}.json").unlink(missing_ok=True)
                logger.warning("Hook event %s permanently rejected by Telegram (%s)",
                               event_id, type(exc).__name__)
                try:
                    await self._send_background_message(application.bot, _mode="try",
                        chat_id=self.state.owner_chat(),
                        text=tr("hooks.request_rejected") if interactive else
                             tr("hooks.notification_rejected"),
                    )
                except TelegramError:
                    logger.debug("Unable to send hook delivery diagnostic", exc_info=True)
                delivered = True
            except Exception as exc:
                failures = self.event_failures[event_id] + 1
                self.event_failures[event_id] = failures
                retry_after = getattr(exc, "retry_after", None)
                if hasattr(retry_after, "total_seconds"):
                    retry_after = retry_after.total_seconds()
                try:
                    delay = float(retry_after) if retry_after else min(300, 2 ** min(failures, 8))
                except (TypeError, ValueError):
                    delay = min(300, 2 ** min(failures, 8))
                self.event_retry_after[event_id] = time.monotonic() + max(2, delay)
                logger.warning(
                    "Hook event %s delivery failed; retry in %.1fs",
                    event_id,
                    max(2, delay),
                    exc_info=True,
                )
                continue
            if delivered:
                self.event_failures.pop(event_id, None)
                self.event_retry_after.pop(event_id, None)
                self.state.mark_event_delivered(event_id)
                path.unlink(missing_ok=True)

    # Нажатие «Повторить точное действие» после 5-минутного окна хука всё ещё
    # полезно: мост сам выпишет разрешение и скажет Claude повторить дословно.
    LATE_RETRY_SECONDS = 25 * 60

    async def _tell_claude_to_retry(self, payload: dict[str, object], update: Update) -> bool:
        """Явное указание в сессию: повтори ровно это. Без него модель
        переформулирует вызов, ключ не совпадает, и разрешение пропадает."""
        kzc_id = str(payload.get("kzc_id") or "")
        instruction = str(payload.get("instruction") or "")
        if not kzc_id or not instruction:
            return False
        await self._enqueue_prompt(update, kzc_id, instruction, switch_active=False)
        return True

    async def _late_exact_retry(
        self, update: Update, payload: dict[str, object]
    ) -> bool:
        key = str(payload.get("approval_key") or "")
        event_id = str(payload.get("event_id") or "")
        completed_key = f"exact_retry_done:{event_id}"
        try:
            # Same lock as final hook read/timeout. A published allow alone is
            # not a grant; the receipt prevents reissuing a consumed approval.
            with decision_lock(self.config.decisions_dir, event_id):
                path = self.config.decisions_dir / f"{event_id}.json"
                original = load_event(path) or {}
                already_granted = bool(self.state.get_setting(completed_key)
                                       or original.get("granted") is True)
                uncertain = (original.get("status") == "grant_reserved"
                             or (original.get("decision") == "allow" and not original.get("status")))
                if not already_granted and not uncertain:
                    def save_receipt() -> None:
                        temporary = path.with_name(f".{event_id}.{uuid.uuid4().hex}.tmp")
                        try:
                            with temporary.open("x", encoding="utf-8") as stream:
                                json.dump(original, stream)
                                stream.flush()
                                os.fsync(stream.fileno())
                            temporary.chmod(0o600)
                            os.replace(temporary, path)
                        finally:
                            temporary.unlink(missing_ok=True)
                    # Reserve issuance before a consumable approval exists.
                    # A crash during publication is uncertain, never permission
                    # to issue a second grant from the same owner decision.
                    original.update(decision="allow", status="grant_reserved", granted=False)
                    save_receipt()
                    write_approval(self.config.data_dir / "approvals", key)
                    original.update(status="retry_granted", granted=True)
                    save_receipt()
                    self.state.set_setting(completed_key, "1")
                self.state.invalidate_action_group(f"permission:{event_id}")
            if uncertain:
                await self._session_reply(update, str(payload.get("session_id") or payload.get("kzc_id") or ""),
                    tr("permission.interrupted")
                )
                return True
            if already_granted:
                await self._session_reply(update, str(payload.get("session_id") or payload.get("kzc_id") or ""), tr("permission.already_granted"))
                return True
        except (OSError, ValueError) as exc:
            await self._session_reply(update, str(payload.get("session_id") or payload.get("kzc_id") or ""), tr("permission.grant_failed", exc=exc))
            return False
        told = await self._tell_claude_to_retry(payload, update)
        notice = await self._session_reply(update, str(payload.get("session_id") or payload.get("kzc_id") or ""),
            tr("permission.late_queued" if told else "permission.late_manual")
        )
        self._mark_dismissable(update, notice)
        return True

    def _permission_keyboard(
        self,
        event_id: str,
        event_name: str,
        expires_at: float,
        event: dict[str, Any] | None = None,
        *,
        retry_payload: dict[str, object] | None = None,
    ) -> InlineKeyboardMarkup:
        session_id = str((event or {}).get("_kzc_id") or (retry_payload or {}).get("kzc_id") or "")
        group_id = f"permission:{event_id}"
        late = event_name == "PermissionDenied"
        ttl_cap = 330 + (self.LATE_RETRY_SECONDS if late else 0)
        ttl = max(1, min(ttl_cap, int(expires_at - time.time()) + 31
                         + (self.LATE_RETRY_SECONDS if late else 0)))
        tokens: dict[str, str] = {}
        for decision in ("allow", "deny"):
            payload: dict[str, object] = {
                "event_id": event_id,
                "event_name": event_name,
                "kzc_id": session_id,
                "decision": decision,
                "expires_at": expires_at,
            }
            if late and event is not None:
                payload["kzc_id"] = str(event.get("_kzc_id") or "")
                payload["approval_key"] = approval_key(event)
                payload["instruction"] = retry_instruction(event)
            elif late and retry_payload is not None:
                for key in ("kzc_id", "approval_key", "instruction"):
                    if key in retry_payload:
                        payload[key] = retry_payload[key]
            tokens[decision] = self.state.create_action(
                "permission",
                payload,
                ttl=ttl,
                group_id=group_id,
            )
        if event_name != "PermissionDenied":
            allow_label = tr("permission.allow")
            deny_label = tr("permission.deny")
        else:
            allow_label = tr("permission.retry_exact")
            deny_label = tr("permission.skip_retry")
        return InlineKeyboardMarkup(
            [
                [
                    InlineKeyboardButton(
                        allow_label, callback_data=f"action:{tokens['allow']}",
                            **self._button_style(session_id, "success")
                    ),
                    InlineKeyboardButton(
                        deny_label, callback_data=f"action:{tokens['deny']}",
                            **self._button_style(session_id, "danger")
                    ),
                ]
            ]
        )

    async def _handle_event(
        self,
        application: Application,
        event_id: str,
        event: dict[str, Any],
        *,
        titles: dict[str, str],
    ) -> bool:
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return False
        event_name = str(event.get("hook_event_name") or "")
        session_id = str(event.get("_kzc_id") or "")
        if event_name == "Notification" and (event.get("notification_type") == "idle_prompt"
                or str(event.get("message") or "").startswith("Claude is waiting for your input")):
            return True
        interactive = _interactive_hook(event)
        if not interactive and not await self._eligible_session(session_id):
            return not self.registry_suspended and self.registry_available
        title = titles.get(session_id, session_id or BRIDGE_NAME)

        # Registry data (refreshed before event processing) wins over old hook
        # events, including after a restart. Historical transcript output keeps
        # its own checkpoint and cannot rotate/retire the current generation.
        current = next((item.get("claude") or {} for item in self.active_sessions_cache
                        if str(item.get("id") or "") == session_id), {})
        cursor = self.state.live_cursor(session_id) or self.state.cursor(session_id) or {}
        current_id = str(current.get("sessionId") or cursor.get("claude_session_id") or "")
        current_path = str(current.get("transcript") or cursor.get("transcript_path") or "")
        event_generation = str(event.get("session_id") or "")
        event_path = str(event.get("transcript_path") or "")
        admission_key = "stop_admission:" + event_id
        admission = (json.loads(self.state.get_setting(admission_key) or "null")
                     if event_name == "Stop" else None)
        retained_admission = bool(admission and admission["session_id"] == session_id
            and current_path and Path(admission["transcript_path"]).resolve() == Path(current_path).resolve()
            and (not event_path or event_path == admission["transcript_path"])
            and (not event_generation or event_generation == admission["claude_session_id"]))
        historical = bool(
            (event_generation and current_id and event_generation != current_id)
            or (event_path and current_path and event_path != current_path)
            or (event_generation and cursor.get("claude_session_id")
                and event_generation != cursor["claude_session_id"])
            or (event_path and cursor.get("transcript_path")
                and event_path != cursor["transcript_path"])
        )
        if historical and not interactive and not retained_admission:
            # Count only actual independent registry polls for disappearance.
            sessions = await self._refresh_live_owners()
            if not self.registry_available or self.registry_suspended:
                return False
            if not await self._eligible_session(session_id):
                return True
            current = next((item.get("claude") or {} for item in sessions
                            if str(item.get("id") or "") == session_id), {})
            current_id = str(current.get("sessionId") or current_id)
            current_path = str(current.get("transcript") or current_path)
            historical = bool(
                (event_generation and current_id and event_generation != current_id)
                or (event_path and current_path and event_path != current_path)
            )
        if historical and not interactive and not retained_admission:
            return True

        # Hook creation time controls hook freshness only. It is never a
        # transcript timestamp and cannot settle or outrun transcript output.
        event_stamp = _record_time({"timestamp": event.get("_created_at")}) if "_created_at" in event else 0.0
        event_source = self._source(session_id,
            transcript=event_path or current_path, claude_id=event_generation or current_id)
        event_source["origin"] = "hook"
        if retained_admission:
            event_source["admitted"] = True
        if not interactive and not retained_admission and event_stamp and (not math.isfinite(event_stamp)
                or time.time() - event_stamp > 600 or event_stamp > time.time() + 120):
            return True

        if event_name == "Stop":
            if not event_stamp and not retained_admission and session_id not in self.observed_transcripts:
                await self._baseline_session(self.live_owners[session_id])
                return True
            if not session_id:
                return True
            async with self.session_locks[session_id]:
                await self._baseline_session(self.live_owners[session_id])
                cursor = self.state.cursor(session_id)
                transcript = str(
                    event.get("transcript_path")
                    or (cursor or {}).get("transcript_path")
                    or ""
                )
                claude_session_id = str(
                    event.get("session_id")
                    or (cursor or {}).get("claude_session_id")
                    or ""
                )
                current_pending = float(self.state.get_setting("pending_started_at:" + session_id) or 0)
                owner_path = self.owner_transcript_paths.get(session_id)
                if owner_path and owner_path[0] == transcript:
                    try:
                        if str(Path(transcript).resolve()) != owner_path[2]:
                            return False  # Retry after a fresh ownership poll, before admission or fallback.
                    except OSError:
                        return False
                safe_transcript = bool(transcript and self._safe_transcript(Path(transcript), session_id=session_id))
                if admission is None:
                    old_offset = int((cursor or {}).get("byte_offset", 0))
                    if cursor and cursor.get("pending") and event_stamp and event_stamp < current_pending:
                        return True
                    hook_prompt = event.get("_transcript_prompt_end")
                    try:
                        generation = self.state.transcript_generation(session_id, transcript, claude_session_id)
                        if (safe_transcript and generation and int(generation.get("scan_offset") or 0)
                                < Path(transcript).stat().st_size - RECOVERY_WINDOW):
                            # A whole new turn may precede the bounded hook tail.
                            # Observe its prompt incrementally before admitting Stop.
                            await self._flush_live(application, session_id=session_id, title=title,
                                claude_session_id=claude_session_id, transcript=transcript, status="busy")
                        prompt_end = (await asyncio.to_thread(latest_user_prompt_end, Path(transcript),
                                                            max_bytes=RECOVERY_WINDOW)
                                      if safe_transcript else None)
                        if prompt_end is None:
                            generation = self.state.transcript_generation(session_id, transcript, claude_session_id)
                            prompt_end = (generation or {}).get("prompt_end")
                        if hook_prompt is not None:
                            if prompt_end is not None and int(hook_prompt) < prompt_end:
                                return True
                            if int(event.get("_transcript_size", old_offset)) < old_offset:
                                return True
                    except (OSError, ValueError, TypeError):
                        return True
                    if cursor and cursor.get("pending"):
                        # Admission belongs to this turn, even if another prompt
                        # arrives before its transcript row or fallback is ready.
                        admission = {"session_id": session_id, "transcript_path": transcript,
                            "claude_session_id": claude_session_id, "pending_started_at": current_pending,
                            "start_offset": old_offset, "prompt_end": prompt_end,
                            "accepted_at": time.time()}
                        self.state.set_setting(admission_key, json.dumps(admission))
                        event_source["admitted"] = True
                    self.session_stopped_at[session_id] = time.monotonic()
                else:
                    if (admission["session_id"] != session_id or admission["transcript_path"] != transcript
                            or admission["claude_session_id"] != claude_session_id):
                        return True
                    old_offset = int(admission["start_offset"])
                    prompt_end = admission["prompt_end"]
                pending_started = float(admission["pending_started_at"]) if admission else current_pending
                same_turn = bool(cursor and cursor.get("pending") and current_pending == pending_started
                    and cursor.get("claude_session_id") == claude_session_id
                    and cursor.get("transcript_path") == transcript)
                answer = str(event.get("last_assistant_message") or "").strip()
                if admission and not answer:
                    accepted_at = float(admission.get("accepted_at") or event_stamp or pending_started or time.time())
                    if not admission.get("accepted_at"):
                        admission["accepted_at"] = accepted_at
                        self.state.set_setting(admission_key, json.dumps(admission))
                    if not same_turn or time.time() - accepted_at >= 600:
                        # An empty Stop owns no fallback. Retiring it must not
                        # clear a later prompt's pending cursor or live coverage.
                        if same_turn:
                            self.state.save_cursor(session_id,
                                claude_session_id=cursor.get("claude_session_id"),
                                transcript_path=cursor.get("transcript_path"),
                                byte_offset=int(cursor.get("byte_offset", 0)),
                                last_status="idle", pending=False)
                            self._clear_live_coverage(session_id)
                            self.state.set_setting("stop_pending:" + session_id, "")
                        return True
                if safe_transcript:
                    await self._flush_live(
                        application,
                        session_id=session_id,
                        title=title,
                        claude_session_id=claude_session_id,
                        transcript=transcript,
                        status="busy",
                    )
                    if self.state.has_blocking_deliveries(session_id):
                        return False
                    cursor = self.state.cursor(session_id)
                record_uuid = str(event.get("_last_assistant_uuid") or "")
                matching_final, body = (await self._stop_reply_coverage(
                    session_id, event_source, prompt_end, old_offset, record_uuid, answer,
                    Path(transcript) if safe_transcript else None,
                ) if answer else (True, ""))
                if (
                    same_turn
                    and cursor is not None
                    and cursor.get("pending")
                    and matching_final
                    and (answer or safe_transcript and self._live_covered_pending(
                        session_id, claude_session_id, old_offset
                    ))
                ):
                    self.state.save_cursor(
                        session_id,
                        claude_session_id=claude_session_id or None,
                        transcript_path=transcript,
                        byte_offset=(Path(transcript).stat().st_size if safe_transcript
                                     else int(cursor.get("byte_offset", 0))),
                        last_status="idle",
                        pending=False,
                    )
                    self._clear_live_coverage(session_id)
                    self.state.set_setting("stop_pending:" + session_id, "")
                    return True
                if admission and matching_final and answer:
                    return True
                if admission is None and (cursor is None or not cursor.get("pending")):
                    return True
                answer = str(event.get("last_assistant_message") or "").strip()
                offset = max(old_offset, int((cursor or {}).get("byte_offset", 0))) if same_turn else old_offset
                if answer and event_stamp and time.time() - event_stamp > 600:
                    # The fallback recovers a final within seconds. A Stop kept
                    # alive for minutes by its admission must never resend an
                    # answer the transcript stream has long since delivered.
                    logger.info("Retiring stale Stop %s without fallback", event_id)
                    return True
                if answer:
                    if same_turn:
                        self.state.set_setting("stop_pending:" + session_id, str(pending_started))
                    wait_key = "stop_wait:" + event_id
                    first_seen = self.state.get_setting(wait_key)
                    if first_seen is None:
                        self.state.set_setting(wait_key, str(time.time()))
                        return False
                    if time.time() - float(first_seen) < 5:
                        return False
                    # Bind suppression to this prompt and exact text. The future
                    # assistant row may also carry files: only its text identity
                    # is consumed, never the entire turn or source timestamp.
                    fallback = {"event_id": event_id, "transcript_path": event_source["transcript_path"],
                        "claude_session_id": claude_session_id, "text": answer,
                        "start_offset": old_offset, "prompt_end": prompt_end,
                        "record_uuid": record_uuid}
                    fallbacks = json.loads(self.state.get_setting("stop_fallbacks:" + session_id) or "[]")
                    if not any(item["event_id"] == event_id for item in fallbacks):
                        fallbacks.append(fallback)
                    self.state.set_setting("stop_fallbacks:" + session_id, json.dumps(fallbacks[-128:]))
                    fallback_source = dict(event_source, origin="stop", reply_digest=text_digest(body),
                                           reply_normalized=normalize_reply(redact(body)),
                                           prompt_end=prompt_end, turn_id=str(event.get("turn_id") or ""))
                    self._enqueue_text(session_id, title, body, "hook:" + event_id, source=fallback_source)
                elif safe_transcript:
                    # The incremental scanner owns the still-unflushed final;
                    # rereading this turn cannot make an empty Stop authoritative.
                    return False
                else:
                    return False
            await self._drain_deliveries(application, session_id)
            async with self.session_locks[session_id]:
                if self.state.has_blocking_deliveries(session_id):
                    return False
                if (same_turn and self.state.cursor(session_id) == cursor
                        and float(self.state.get_setting("pending_started_at:" + session_id) or 0) == pending_started):
                    self.state.save_cursor(
                        session_id,
                        claude_session_id=str(event.get("session_id") or "") or None,
                        transcript_path=transcript or None,
                        byte_offset=offset,
                        last_status="idle",
                        pending=False,
                    )
                    self._clear_live_coverage(session_id)
                    self.state.set_setting("stop_pending:" + session_id, "")
            return True

        if event_name == "StopFailure":
            details = redact(
                str(event.get("error") or event.get("message") or tr("turn.api_error"))
            )[:1500]
            if session_id:
                async with self.session_locks[session_id]:
                    await self.send_session_text(
                        application,
                        session_id,
                        title,
                        tr("turn.failed", details=details), source=event_source,
                    )
                    cursor = self.state.cursor(session_id)
                    if cursor is not None:
                        self.state.save_cursor(
                            session_id,
                            claude_session_id=cursor.get("claude_session_id"),  # type: ignore[arg-type]
                            transcript_path=cursor.get("transcript_path"),  # type: ignore[arg-type]
                            byte_offset=int(cursor.get("byte_offset", 0)),
                            last_status="failed",
                            pending=False,
                        )
            else:
                await self.send_session_text(
                    application, session_id, title, tr("turn.failed", details=details), source=event_source
                )
            if session_id:
                self.state.set_setting(f"compact_pending:{session_id}", "0")
            return True

        if event_name in {"PreCompact", "PostCompact"} and event.get("agent_id"):
            # A helper compacts its own conversation under the session's id. The owner's
            # one did not change: no card, no held queue, no proof for a sent /compact.
            return True

        if event_name == "PreCompact":
            record = json.loads(self.state.get_setting(f"compact_message:{session_id}") or "{}")
            created_at = float(event.get("_created_at") or 0)
            if (record.get("pre_event_id") == event_id or
                    (record.get("completed") and created_at and
                     created_at <= float(record.get("post_created_at", 0)))):
                return True
            trigger = str(event.get("trigger") or "unknown")
            snapshot = load_snapshot(
                self.config.status_dir, str(event.get("session_id") or "")
            )
            before = context_percentage(snapshot) if snapshot else None
            if session_id and before is not None:
                self.state.set_setting(f"compact_before:{session_id}", str(before))
            if session_id:
                pending = str(time.time())
                self.state.set_setting(f"compact_pending:{session_id}", pending)
                self.state.set_setting(f"compact_started:{session_id}",
                                       str(created_at or time.time()))
                if trigger != "manual":
                    self.state.set_setting(f"compact_automatic:{session_id}", pending)
            # Claude Code announces an automatic compaction it may never make: the
            # owner hears of it from PostCompact, once the conversation did shrink.
            if trigger == "manual":
                await self._compact_message(application.bot, session_id, title, before,
                                            event_id=event_id, event_created_at=created_at or None)
            return True

        if event_name == "PostCompact":
            # 05.12: Claude records a queued /compact only once compaction ends,
            # minutes after the 5 s audit gave up, and the unknown outcome held
            # the owner's messages. PostCompact is the proof the audit lacked.
            if session_id and self._settle_compacted_controls(
                    session_id, float(event.get("_created_at") or time.time())):
                self._schedule_attachment_queue(application, session_id=session_id, wake=True)
            record = json.loads(self.state.get_setting(f"compact_message:{session_id}") or "{}")
            if record.get("post_event_id") == event_id:
                self.state.set_setting(f"context_band:{session_id}", "0")
                self.state.set_setting(f"compact_pending:{session_id}", "0")
                return True
            trigger = str(event.get("trigger") or "unknown")
            before_raw = self.state.get_setting(f"compact_before:{session_id}")
            before = int(before_raw) if before_raw and before_raw.isdigit() else None
            after: int | None = None
            claude_session_id = str(event.get("session_id") or "")
            deadline = time.monotonic() + 10
            while time.monotonic() < deadline:
                snapshot = load_snapshot(self.config.status_dir, claude_session_id)
                after = context_percentage(snapshot) if snapshot else None
                if after is not None and (before is None or after < before):
                    break
                await asyncio.sleep(0.5)
            await self._compact_message(application.bot, session_id, title, before,
                                        after=after, completed=True, automatic=trigger != "manual",
                                        event_id=event_id, event_created_at=float(event.get("_created_at") or time.time()))
            if session_id:
                self.state.set_setting(f"context_band:{session_id}", "0")
                self.state.set_setting(f"compact_pending:{session_id}", "0")
                # Messages held during the compaction go now.
                self._schedule_attachment_queue(application, session_id=session_id, wake=True)
            return True

        if event_name in {"PermissionDenied", "PermissionRequest"}:
            expires_at = permission_deadline(event)
            retry_until = expires_at + (self.LATE_RETRY_SECONDS if event_name == "PermissionDenied" else 0)
            if event_name == "PermissionDenied":
                title_suffix = (tr("permission.retry_available")
                                if time.time() < retry_until else tr("permission.retry_expired"))
            else:
                title_suffix = tr("permission.decision_required")
            keyboard = (
                self._permission_keyboard(event_id, event_name, expires_at, event)
                if time.time() < retry_until
                else None
            )
            sent = await self._send_background_message(application.bot, _mode="immediate",
                _session_id=session_id, chat_id=chat_id,
                text=self._hook_text(tr("permission.card", title=title, title_suffix=title_suffix, summary=permission_summary(event))),
                reply_markup=keyboard,
            )
            if session_id:
                self.state.remember_route(sent.message_id, session_id)
            self._card_opened(event, event_id, chat_id, sent.message_id, retry_until)
            return True

        if event_name == "PreToolUse" and event.get("tool_name") == "AskUserQuestion":
            if (self.config.decisions_dir / f"{event_id}.json").is_file():
                # tmux may have answered while an earlier Telegram delivery
                # failed. Never resurrect an already resolved question.
                self.state.clear_pending_question(event_id)
                (self.config.questions_dir / f"{event_id}.json").unlink(
                    missing_ok=True
                )
                return True
            payload = self._question_payload_from_event(event_id, event, title)
            if payload is None or time.time() > float(payload.get("expires_at") or 0):
                write_decision(self.config.decisions_dir, event_id, "deny")
                self.state.clear_pending_question(event_id)
                return True
            text, keyboard = self._question_view(payload)
            payload["_card_pending"] = True
            self.state.set_pending_question(
                payload, activate=self.state.pending_question() is None
            )
            self._stage_tmux_question(payload)
            sent = await self._send_background_message(application.bot, _mode="immediate",
                _session_id=session_id, chat_id=chat_id,
                text=self._hook_text(tr("question.card", title=title, text=text)),
                reply_markup=keyboard,
            )
            if session_id:
                self._remember_question_route(sent.message_id, payload)
            self._card_opened(event, event_id, chat_id, sent.message_id, permission_deadline(event))
            self._question_card_sent(payload)
            return True

        if event_name == "Elicitation":
            if (self.config.decisions_dir / f"{event_id}.json").is_file():
                self.state.clear_pending_question(event_id)
                return True
            expires_at = permission_deadline(event)
            if time.time() > expires_at:
                write_decision(self.config.decisions_dir, event_id, "deny")
                self.state.clear_pending_question(event_id)
                return True
            payload = self.state.pending_question(event_id) or {
                "kind": "elicitation",
                "event_id": event_id,
                "session_id": session_id,
                "title": title,
                "expires_at": expires_at,
            }
            group_id = f"elicitation:{event_id}"
            payload["_action_group"] = group_id
            reply_token = self.state.create_action(
                "elicitation_reply", payload, ttl=330, group_id=group_id
            )
            cancel_token = self.state.create_action(
                "elicitation_cancel", payload, ttl=330, group_id=group_id
            )
            self.state.set_pending_question(
                payload, activate=self.state.pending_question() is None
            )
            # Do not turn an untrusted MCP-provided URL into a trusted-looking
            # Telegram button. The textual request is enough for owner review.
            rows: list[list[InlineKeyboardButton]] = []
            rows.append(
                [
                    InlineKeyboardButton(
                        tr("mcp.answer_json"), callback_data=f"action:{reply_token}",
                            **self._button_style(session_id, "primary")
                    ),
                    InlineKeyboardButton(
                        tr("permission.deny"), callback_data=f"action:{cancel_token}",
                            **self._button_style(session_id, "danger")
                    ),
                ]
            )
            schema = redact(
                json.dumps(event.get("requested_schema") or {}, ensure_ascii=False)
            )[:1800]
            message = redact(str(event.get("message") or tr("mcp.request_default")))
            sent = await self._send_background_message(application.bot, _mode="immediate",
                _session_id=session_id, chat_id=chat_id,
                text=self._hook_text(tr("mcp.card", title=title, message=message, schema=schema)),
                reply_markup=InlineKeyboardMarkup(rows),
            )
            if session_id:
                self._remember_question_route(sent.message_id, payload)
            self._card_opened(event, event_id, chat_id, sent.message_id, expires_at)
            return True

        if event_name == "Notification":
            notification_type = str(event.get("notification_type") or event_name)
            message = redact(str(event.get("message") or event.get("prompt") or ""))
            if not message:
                return True
            if notification_type == "idle_prompt" or message.startswith(
                "Claude is waiting for your input"
            ):
                return True
            translated_type = {
                "permission_prompt": tr("notification.permission"),
                "auth_success": tr("notification.authorized"),
                "elicitation_dialog": tr("notification.elicitation"),
            }.get(notification_type, notification_type)
            await self.send_session_text(
                application,
                session_id,
                title,
                tr("notification.card", translated_type=translated_type, message=message[:2000]), source=event_source,
            )
            return True
        return True

    def _tui_alert_text(self, title: str, kind: str) -> str:
        if kind == "trust":
            return (
                tr("tui.trust", title=title, note=TRUST_NOTE)
            )
        return (
            tr("tui.no_hook", title=title)
        )

    TASKS_FOCUS_IDLE_SECONDS = 60
    TASKS_FOCUS_CARD_AFTER = 300

    async def _settle_tasks_focus(self, application: Application, session_id: str, socket: str) -> bool:
        """True when the owner needs the card; otherwise handled or left alone.

        27.11: the owner browses subagents in an attached tmux, so the focus
        sits in the task list often and on purpose; a card each time was noise.
        Nothing waiting: nothing to do. Someone pressed a key in the last
        minute: they are driving, wait. Otherwise nobody is at the terminal,
        so return the focus the same way the card button does.
        """
        if session_id not in self.state.pending_attachment_sessions():
            return False
        idle = await self._terminal_idle_seconds(socket)
        if idle is not None and idle < self.TASKS_FOCUS_IDLE_SECONDS:
            # Never wait silently for long: after five minutes the card comes.
            waiting = [float(item["created_at"]) for item in self.state.attachment_items(session_id=session_id)
                       if item["status"] in {"pending", "blocked"} and not item["removed"]]
            return bool(waiting) and time.time() - min(waiting) >= self.TASKS_FOCUS_CARD_AFTER

        try:
            await self.starling.focus_composer(session_id)
        except StarlingError:
            logger.warning("Automatic focus return failed in %s", session_id, exc_info=True)
            return True
        logger.info("Returned the focus to the composer in %s (terminal idle %s s)", session_id,
                    "none attached" if idle is None else int(idle))
        self.state.set_setting(f"tui_alert:{session_id}", "")  # a later stall gets a card again
        self._wake_composer(application, session_id)
        return False

    @classmethod
    async def _terminal_idle_seconds(cls, socket: str) -> float | None:
        """Seconds since a key in any attached tmux client; None when none is attached."""
        output = await cls._pane_output(socket, "list-clients", "-F", "#{client_activity}")
        if output is None:
            return 0.0  # unknown: treat as someone present, never move the focus
        stamps = [int(line) for line in output.decode("ascii", "replace").split() if line.isdigit()]
        return time.time() - max(stamps) if stamps else None

    async def _send_tasks_focus(self, application: Application, session_id: str, title: str) -> None:
        """The keyboard focus sits in Claude Code's background-task footer.

        Input there reaches the task list, not Claude; a paste waits. A human
        at an attached terminal can cause it, so the bridge never moves the
        focus on its own: the owner decides with one button.
        """
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        group_id = f"tasks-focus:{session_id}"
        self.state.invalidate_action_group(group_id)
        token = self.state.create_action("focus_composer", {"session_id": session_id, "title": title},
                                         ttl=1800, group_id=group_id)
        sent = await self._send_background_message(application.bot, _session_id=session_id,
            chat_id=chat_id,
            text=(tr("tui.focus_card", title=title)),
            reply_markup=InlineKeyboardMarkup([[InlineKeyboardButton(
                tr("tui.focus_return"), callback_data=f"action:{token}")]]),
        )
        self.state.remember_route(sent.message_id, session_id)

    async def _send_resume_choice(
        self, application: Application, session_id: str, title: str,
        tui: dict[str, Any] | None = None,
    ) -> None:
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        group_id = f"resume-choice:{session_id}"
        self.state.invalidate_action_group(group_id)
        expires_at = time.time() + 330
        common: dict[str, object] = {
            "session_id": session_id,
            "title": title,
        }

        def button(label: str, choice: str) -> InlineKeyboardButton:
            payload = {**common, "choice": choice}
            token = self.state.create_action(
                "resume_choice", payload, ttl=330, group_id=group_id
            )
            style = "danger" if choice == "cancel" else "primary"
            return InlineKeyboardButton(label, callback_data=f"action:{token}",
                                        **self._button_style(session_id, style))

        tui = tui or {}
        offered = [str(key) for key in tui.get("options") or []]
        detail = str(tui.get("detail") or "").strip()
        if tui.get("hint") == "idle":
            # Claude Code >= 2.1.330 asks on the first input after the prompt
            # cache expired; the message that met the dialog waits in the composer.
            rows = [[button(tr("tui.resume"), "resume")], [button(tr("tui.new"), "new")]]
            if "summary" in offered:
                rows.append([button(tr("tui.summary"), "summary")])
            rows.append([button(tr("tui.cancel"), "cancel")])
            text = (tr("tui.idle_card", title=title, detail=f"{detail}\n\n" if detail else ""))
        else:
            rows = [[button(tr("tui.resume_full"), "full")], [button(tr("tui.summary"), "summary")],
                    [button(tr("tui.cancel"), "cancel")]]
            text = (tr("tui.large_card", title=title, detail=f"{detail}\n\n" if detail else ""))
        keyboard = InlineKeyboardMarkup(rows)
        sent = await self._send_background_message(application.bot, _session_id=session_id,
            chat_id=chat_id,
            text=text,
            reply_markup=keyboard,
        )
        self.state.remember_route(sent.message_id, session_id)
        self.state.set_setting(f"resume_choice_expires:{session_id}", str(expires_at))

    async def _send_model_switch_choice(
        self,
        application: Application,
        info: dict[str, Any],
    ) -> None:
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        session_id = str(info.get("id") or "")
        target = self._model_switch_target(info, "")
        title = str(info.get("title") or session_id)
        if not self._claim_model_switch_alert(session_id, target):
            return
        payload: dict[str, object] = {
            "session_id": session_id,
            "title": title,
            "expected_target": target,
            # A watcher card may originate from tmux rather than /model in
            # Telegram. The exact visible target is then the post-action
            # verification value; the current EOF is pinned below while the
            # command is still waiting and therefore absent from JSONL.
            "requested_value": target,
            "requested_exact": False,
            "busy": not claude_is_free(info.get("claude"), default="idle"),
        }
        transcript = self._transcript_for_info(info)
        if transcript is not None:
            try:
                payload["transcript"] = str(transcript)
                payload["transcript_offset"] = transcript.stat().st_size
            except OSError:
                payload.pop("transcript", None)
                payload.pop("transcript_offset", None)
        before = self._snapshot_for_info(info)
        before_capture = captured_at(before) if before else None
        if before_capture is not None:
            payload["previous_capture"] = before_capture
        try:
            sent = await self._send_background_message(application.bot, _session_id=session_id,
                chat_id=chat_id,
                text=(
                    tr("model.switch_confirm", title=title, target=target)
                ),
                reply_markup=self._model_switch_markup(payload),
            )
        except BaseException:
            self.state.set_setting(f"tui_alert:{session_id}", "")
            raise
        self.state.remember_route(sent.message_id, session_id)

    WAITING_ACTION_TTL = 24 * 60 * 60
    WAITING_REMINDER_MINUTES = (3, 15)
    WAITING_REFUSALS = {"no", "cancel", "нет", "отмена", "don't", "deny", "reject"}
    WAITING_CATALOG_LIMIT = 2000
    WAITING_CATALOG_TRIM = 250
    TUI_GATE_INTERVAL = 60

    def _load_waiting_catalog(self) -> None:
        try:
            with self.waiting_catalog_path.open("rb") as catalog:
                for line in catalog:
                    self.waiting_catalog_lines += 1
                    try:
                        row = json.loads(line)
                    except (UnicodeError, ValueError):
                        continue
                    fingerprint = row.get("fingerprint") if isinstance(row, dict) else None
                    if isinstance(fingerprint, str) and fingerprint not in self.waiting_catalog_rows:
                        rows = self.waiting_catalog_rows
                        if len(rows) == self.WAITING_CATALOG_LIMIT:
                            del rows[next(iter(rows))]
                        rows[fingerprint] = json.dumps(row, ensure_ascii=False) + "\n"
        except FileNotFoundError:
            pass
        except OSError:
            logger.warning("Unable to read the waiting catalog", exc_info=True)

    def _record_waiting_dialog(
        self, session_id: str, tui: dict[str, Any], fingerprint: str,
        question: str, labels: list[str],
    ) -> None:
        if not fingerprint or fingerprint in self.waiting_catalog_rows:
            return
        row = {
            "time": datetime.now(timezone.utc).isoformat(),
            "session_id": session_id,
            "fingerprint": fingerprint,
            "hint": tui.get("hint"),
            "waitingFor": redact(str(tui["waitingFor"])) if tui.get("waitingFor") else None,
            "question": question.rstrip().rpartition("\n")[2],
            "labels": labels,
            "danger": bool(tui.get("danger")),
        }
        entry = json.dumps(row, ensure_ascii=False) + "\n"
        try:
            if self.waiting_catalog_lines >= self.WAITING_CATALOG_LIMIT:
                keep = self.WAITING_CATALOG_LIMIT - self.WAITING_CATALOG_TRIM
                rows = dict(list(self.waiting_catalog_rows.items())[-keep:])
                temporary = self.waiting_catalog_path.with_suffix(".tmp")
                temporary.write_text("".join(rows.values()) + entry, encoding="utf-8")
                temporary.replace(self.waiting_catalog_path)
                self.waiting_catalog_rows = rows
                self.waiting_catalog_lines = len(rows)
            else:
                with self.waiting_catalog_path.open("a+b") as catalog:
                    if catalog.tell():
                        catalog.seek(-1, os.SEEK_END)
                        if catalog.read(1) != b"\n":
                            catalog.write(b"\n")
                    catalog.write(entry.encode())
        except OSError:
            logger.warning("Unable to update the waiting catalog", exc_info=True)
            return
        self.waiting_catalog_rows[fingerprint] = entry
        self.waiting_catalog_lines += 1

    @staticmethod
    def _waiting_capture_button(session_id: str) -> InlineKeyboardButton:
        return InlineKeyboardButton(tr("tui.waiting.screen"), callback_data=f"capture:{session_id}")

    @staticmethod
    def _waiting_action_group(session_id: str) -> str:
        return f"waiting-card:{session_id}"

    def _invalidate_waiting_card(self, session_id: str) -> None:
        self.state.invalidate_action_group(self._waiting_action_group(session_id))
        self.state.set_setting(f"waiting_card_id:{session_id}", "")
        # The question in the terminal is settled or replaced: its card goes.
        address = self.state.get_setting(f"waiting_card_message:{session_id}") or ""
        if address:
            self.state.set_setting(f"waiting_card_message:{session_id}", "")
            chat, _, message = address.partition(":")
            if chat.lstrip("-").isdigit() and message.isdigit():
                self._retire_messages(int(chat), int(message))

    def _waiting_card_is_current(self, session_id: str, payload: dict[str, object]) -> bool:
        card_id = payload.get("waiting_card_id")
        return bool(card_id and card_id == self.state.get_setting(f"waiting_card_id:{session_id}"))

    @staticmethod
    def _waiting_registry_epoch(info: dict[str, Any]) -> str:
        claude = info.get("claude") or {}
        updated = claude.get("statusUpdatedAt") if claude.get("status") == "waiting" else ""
        return json.dumps([claude.get("sessionId") or "", updated or ""],
                          ensure_ascii=False, separators=(",", ":"))

    @staticmethod
    def _waiting_token(inspected: dict[str, Any], tui: dict[str, Any]) -> str:
        if tui.get("options"):
            # Older starling versions omit numeric targets from the display hash.
            fingerprint = tui.get("fingerprint") or ""
            choice = tui.get("choiceFingerprint") or fingerprint
            return f"waiting:{fingerprint}" if choice == fingerprint else f"waiting:{fingerprint}:{choice}"
        reason = str(tui.get("waitingFor") or "")
        screen = str(inspected.get("waitingScreen") or "")
        screen_hash = inspected.get("waitingScreenHash") or hashlib.sha256(screen.encode()).hexdigest()
        return f"waiting:{reason}:{screen_hash}"

    def _waiting_choice_keyboard(
        self, session_id: str, common: dict[str, object], question: str, danger: bool,
        options: list[tuple[int, str, str, bool]],
    ) -> InlineKeyboardMarkup:
        group_id = self._waiting_action_group(session_id)
        rows = []
        for number, label, original, editable in options:
            if editable:
                continue
            token = self.state.create_action(
                "tui_choose",
                {**common, "session_id": session_id, "n": number, "label": label,
                 "danger": danger and original.strip().casefold() not in self.WAITING_REFUSALS,
                 "question": question.rstrip().rpartition("\n")[2]},
                ttl=self.WAITING_ACTION_TTL, group_id=group_id,
            )
            style = self._choice_style(original)
            rows.append([InlineKeyboardButton(label, callback_data=f"action:{token}",
                                              **self._button_style(session_id, style))])
        cancel = self.state.create_action(
            "tui_key", {**common, "session_id": session_id, "key": "Escape"},
            ttl=300, group_id=group_id,
        )
        rows.append([InlineKeyboardButton(tr("tui.waiting.cancel"), callback_data=f"action:{cancel}",
            **self._button_style(session_id, "danger")),
                     self._waiting_capture_button(session_id)])
        return InlineKeyboardMarkup(rows)

    async def _choose_waiting_option(
        self, session_id: str, fingerprint: str, choice: int | str, registry_epoch: str = "",
    ) -> int:
        return await self._run_waiting_control(
            session_id, "choose", fingerprint, str(choice), registry_epoch=registry_epoch,
        )

    async def _run_waiting_control(
        self, session_id: str, command: str, *args: str,
        registry_epoch: str, waiting_token: str = "",
    ) -> int:
        # The terminal checks the live dialog while it owns the send lock.
        if any(pending is None or session_id in pending for pending in (
            self.starling.pending_control_recovery, self.starling.pending_send_recovery,
        )):
            return 69
        timeout = self.starling.send_timeout + self.starling.timeout
        deadline = time.monotonic() + timeout
        try:
            process = await self.starling._spawn_process(
                str(self.starling.executable), command, session_id, *args,
                stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
                env=dict(os.environ, KZC_DEADLINE_MONOTONIC=str(deadline),
                         KZC_WAITING_REGISTRY_EPOCH=registry_epoch, KZC_WAITING_TOKEN=waiting_token),
            )
            await self.starling._communicate(process, timeout=max(0.001, deadline - time.monotonic()))
        except (OSError, asyncio.TimeoutError):
            return 69
        return process.returncode

    async def _waiting_choice_action(
        self, update: Update, action: str, payload: dict[str, object],
    ) -> None:
        session_id = str(payload.get("session_id") or "")
        fingerprint = str(payload.get("fingerprint") or "")
        n = payload.get("n")
        label = str(payload.get("label") or "")
        if (not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id)
                or not re.fullmatch(r"[0-9a-f]{16}", fingerprint)
                or type(n) is not int or not 1 <= n <= 9 or not label):
            return
        query = update.callback_query
        keyboard = InlineKeyboardMarkup([[self._waiting_capture_button(session_id)]])
        chosen = False
        if not self._waiting_card_is_current(session_id, payload):
            text = tr("tui.waiting.stale")
            keyboard = None
        elif action == "tui_choose_decline":
            chosen = True
            text = tr("tui.waiting.declined")
        elif action == "tui_choose" and payload.get("danger"):
            group_id = self._waiting_action_group(session_id)
            approve = self.state.create_action(
                "tui_choose_confirm", payload, ttl=self.WAITING_ACTION_TTL, group_id=group_id,
            )
            decline = self.state.create_action(
                "tui_choose_decline", payload, ttl=self.WAITING_ACTION_TTL, group_id=group_id,
            )
            keyboard = InlineKeyboardMarkup([[
                InlineKeyboardButton(tr("tui.waiting.confirm_yes", label=label), callback_data=f"action:{approve}",
                    **self._button_style(session_id, "success")),
                InlineKeyboardButton(tr("tui.waiting.confirm_no"), callback_data=f"action:{decline}",
                    **self._button_style(session_id, "danger")),
            ]])
            text = tr("tui.waiting.confirm", label=label, question=payload.get("question") or "")
        else:
            result = await self._apply_waiting_control(session_id, payload, n)
            if result == 0:
                get_bot = getattr(update, "get_bot", None)
                if callable(get_bot):
                    self._wake_composer(SimpleNamespace(bot=get_bot()), session_id)
                chosen = True
                text = tr("tui.waiting.applied", label=label)
                keyboard = None
            elif result == 65:
                text = tr("tui.waiting.stale")
                keyboard = None
            else:
                text = tr("tui.waiting.failed")
        try:
            if chosen:
                await self._edit_choice(query, session_id, keyboard, text=text)
            else:
                await query.edit_message_text(text, reply_markup=keyboard)
        except TelegramError:
            logger.debug("Unable to update the waiting card", exc_info=True)

    async def _apply_waiting_control(
        self, session_id: str, payload: dict[str, object], choice: int | str,
    ) -> int:
        if not self._waiting_card_is_current(session_id, payload):
            return 65
        self.waiting_actions_running.add(session_id)
        try:
            fingerprint = str(payload.get("fingerprint") or "")
            epoch = str(payload.get("waiting_registry_epoch") or "")
            if fingerprint:
                result = await self._choose_waiting_option(session_id, fingerprint, choice, epoch)
            else:
                result = await self._run_waiting_control(
                    session_id, "waiting-key", str(choice), registry_epoch=epoch,
                    waiting_token=str(payload.get("waiting_token") or ""),
                )
            if (result == 0 and fingerprint) or result == 65:
                self._clear_waiting_dialog(session_id)
            if result in {0, 65}:
                self.tui_gate_requested.add(session_id)
            return result
        finally:
            self.waiting_actions_running.discard(session_id)

    def _clear_waiting_dialog(self, session_id: str) -> None:
        self._invalidate_waiting_card(session_id)
        self.waiting_gaps.discard(session_id)
        self.state.set_setting(f"tui_alert:{session_id}", "")
        self.state.set_setting(f"waiting_epoch:{session_id}", "")
        self.state.set_setting(f"waiting_alert_at:{session_id}", "")
        self.state.set_setting(f"waiting_reminders:{session_id}", "")

    def _waiting_reminder(self, session_id: str, now: float) -> int:
        alert_at = self.state.get_setting(f"waiting_alert_at:{session_id}")
        if not alert_at:
            return 0
        elapsed = (now - float(alert_at)) / 60
        last = int(self.state.get_setting(f"waiting_reminders:{session_id}") or 0)
        return next((minutes for minutes in reversed(self.WAITING_REMINDER_MINUTES)
                     if last < minutes <= elapsed), 0)

    def _defer_tui_alert(self, session_id: str, exc: TelegramError) -> None:
        delay = self.TUI_GATE_INTERVAL
        if isinstance(exc, RetryAfter):
            retry = exc.retry_after
            delay = max(delay, retry.total_seconds() if isinstance(retry, timedelta) else retry)
        self.tui_gate_retry_at[session_id] = time.monotonic() + delay
        if not isinstance(exc, DeliveryPaused):
            logger.warning("TUI alert delivery deferred for %s", session_id, exc_info=True)

    async def _watch_waiting_dialog(
        self, application: Application, session_id: str, title: str,
        inspected: dict[str, Any], tui: dict[str, Any],
    ) -> None:
        fingerprint = str(tui.get("fingerprint") or "")
        options = []
        for option in tui.get("options") or []:
            original = str(option["label"])
            options.append((option["n"], redact(original), original, bool(option.get("editable"))))
        question = redact(str(tui.get("question") or ""))
        reason = str(tui.get("waitingFor") or "")
        screen = str(inspected.get("waitingScreen") or "")
        token = self._waiting_token(inspected, tui)
        self._record_waiting_dialog(session_id, tui, fingerprint, question,
                                    [label for _, label, _, _ in options])

        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        alert_at_key = f"waiting_alert_at:{session_id}"
        reminders_key = f"waiting_reminders:{session_id}"
        alert_key = f"tui_alert:{session_id}"
        epoch_key = f"waiting_epoch:{session_id}"
        epoch = self._waiting_registry_epoch(inspected)
        session, updated = json.loads(epoch)
        previous_session, previous_updated = json.loads(self.state.get_setting(epoch_key) or '["",""]')
        new_epoch = ((previous_session and session != previous_session)
                     or (previous_updated and updated and updated != previous_updated))
        now = time.time()
        reminder = 0
        if not new_epoch and self.state.get_setting(alert_key) == token:
            reminder = self._waiting_reminder(session_id, now)
            if not reminder:
                if updated and not previous_updated:
                    self.state.set_setting(epoch_key, epoch)
                return

        reason_key = {
            "dialog open": "tui.waiting.dialog_open",
            "input needed": "tui.waiting.input_needed",
        }.get(reason.casefold())
        if "usage credits" in reason.casefold():
            reason_key = "tui.waiting.usage_credits"
        text = (tr("tui.waiting.reminder", title=title, minutes=reminder) if reminder
                else tr("tui.waiting.card", title=title))
        if reason:
            text += "\n" + (tr(reason_key) if reason_key else redact(reason))
        detail = question if options else redact("\n".join(screen.splitlines()[-15:]))[-2500:]
        if detail:
            text += "\n\n" + detail
        queued = sum(item["status"] in {"pending", "blocked", "inserting"} and not item["removed"]
                     for item in self.state.attachment_items(session_id=session_id))
        if queued:
            text += "\n\n" + tr("tui.waiting.queue", n=queued)
        self._invalidate_waiting_card(session_id)
        common = {
            "waiting_card": True, "waiting_card_id": uuid.uuid4().hex,
            "waiting_registry_epoch": epoch, "waiting_token": token, "title": title,
            "fingerprint": str(tui.get("choiceFingerprint") or fingerprint) if options else "",
        }
        self.state.set_setting(f"waiting_card_id:{session_id}", str(common["waiting_card_id"]))
        keyboard = (self._waiting_choice_keyboard(session_id, common, question, bool(tui.get("danger")), options)
                    if options else self._tui_controls_keyboard(session_id, common))
        try:
            sent = await self._send_background_message(
                application.bot, _session_id=session_id, chat_id=chat_id, text=text, reply_markup=keyboard,
            )
        except BaseException:
            if self._waiting_card_is_current(session_id, common):
                self._invalidate_waiting_card(session_id)
            raise
        self.state.remember_route(sent.message_id, session_id)
        if not self._waiting_card_is_current(session_id, common):
            self._retire_messages(chat_id, sent.message_id)
            return  # An owner action has already invalidated this snapshot.
        self.state.set_setting(f"waiting_card_message:{session_id}", f"{chat_id}:{sent.message_id}")
        if not reminder:
            self.state.set_setting(alert_at_key, str(now))
        self.state.set_setting(reminders_key, str(reminder))
        self.state.set_setting(alert_key, token)
        self.state.set_setting(epoch_key, epoch)

    @staticmethod
    async def _pane_output(socket: str, *args: str) -> bytes | None:
        """Bound a cheap tmux query and reap its process on timeout/cancellation."""
        if not socket:
            return None
        try:
            process = await StarlingClient._spawn_process(
                "tmux", "-S", socket, *args, stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL)
        except OSError:
            return None
        try:
            output, _ = await StarlingClient._communicate(process, timeout=2)
        except asyncio.TimeoutError:
            return None
        return output if process.returncode == 0 else None

    @classmethod
    async def _pane_activity(cls, socket: str) -> str:
        """Last-output time of the session pane, or "" when unknown."""
        output = await cls._pane_output(
            socket, "display-message", "-p", "-t", "main", "#{window_activity}")
        value = output.decode(errors="replace").strip() if output is not None else ""
        return value if value.isdigit() else ""

    @classmethod
    async def _pane_hash(cls, socket: str) -> str | None:
        output = await cls._pane_output(socket, "capture-pane", "-p", "-J", "-t", "main")
        # An empty successful capture is a screen; a failed capture is unknown.
        return hashlib.sha256(output).hexdigest() if output is not None else None

    async def _watch_tui_gates(
        self, application: Application, sessions: list[dict[str, Any]]
    ) -> None:
        pending = {
            str(item.get("session_id") or "")
            for item in self.state.pending_questions()
        }
        self._clear_cards_of_ended_sessions(sessions)
        for info in sessions:
            session_id = str(info.get("id") or "")
            if not session_id or not await self._eligible_session(session_id):
                continue
            if session_id in self.waiting_actions_running:
                continue
            alert = self.state.get_setting(f"tui_alert:{session_id}") or ""
            was_waiting = alert.startswith("waiting:")
            if session_id in pending:
                if was_waiting:
                    self._clear_waiting_dialog(session_id)
                else:
                    self.state.set_setting(f"tui_alert:{session_id}", "")
                continue
            link = self.session_link(session_id)
            if await self._watch_own_menu(application, session_id, link,
                                          str(info.get("title") or session_id)):
                continue
            if link is not None and link.state.get("status") != "waiting" and was_waiting:
                self._clear_waiting_dialog(session_id)
                alert, was_waiting = "", False
            # Busy panes animate continuously. Hooks carry interactive
            # questions/permissions; only idle output is a useful screen signal.
            claude = info.get("claude") or {}
            generation = str(claude.get("sessionId") or "")
            busy = claude.get("status") == "busy"
            registry_waiting = claude.get("status") == "waiting"
            registry_signal = str(claude.get("statusUpdatedAt") or "") if registry_waiting else None
            previous_registry_signal = self.tui_gate_registry_waiting.get(session_id)
            registry_transition = (previous_registry_signal is None) != (registry_signal is None)
            seen = self.tui_gate_seen.get(session_id)
            moment = time.monotonic()
            retry_at = self.tui_gate_retry_at.get(session_id)
            if retry_at is not None and moment < retry_at:
                continue
            expired_card = (
                alert.startswith("resume-choice:") and time.time() >= float(
                    self.state.get_setting(f"resume_choice_expires:{session_id}") or 0)
            ) or (
                alert.startswith("model-switch-choice:") and time.time() - float(
                    self.state.get_setting(f"model_switch_alert_at:{session_id}") or 0) >= 300
            )
            immediate = (not seen
                         or self.tui_gate_generations.get(session_id) != generation
                         or registry_transition
                         or session_id in self.tui_gate_requested or expired_card
                         or retry_at is not None)
            reminder_due = was_waiting and self._waiting_reminder(session_id, time.time())
            interval = self.TUI_GATE_INTERVAL
            checked_at = max(seen[1] if seen else 0,
                             self.tui_gate_checked_at.get(session_id, 0))
            # Waiting panes can redraw throughout the wait. Activity alone
            # must not promote these redraws to full shell inspections.
            paced = busy or registry_waiting or was_waiting
            if paced and not immediate and moment - (seen[1] if reminder_due else checked_at) < interval:
                continue
            activity = "" if busy else await self._pane_activity(str(info.get("socket") or ""))
            activity_changed = (not busy and bool(activity) and activity !=
                                self.tui_gate_activity.get(session_id, seen[0] if seen else ""))
            if not paced and not immediate and not activity_changed and moment - checked_at < interval:
                continue
            pane_hash = None
            if not busy:
                # Capture before inspect: acknowledging a newer post-inspect
                # screen could hide a dialog that appeared during inspect.
                pane_hash = await self._pane_hash(str(info.get("socket") or ""))
                if (not immediate and session_id not in self.tui_gate_requested
                        and previous_registry_signal == registry_signal
                        and not reminder_due and session_id not in self.waiting_gaps
                        and pane_hash is not None
                        and self.tui_gate_hashes.get(session_id) == pane_hash):
                    self.tui_gate_checked_at[session_id] = moment
                    self.tui_gate_activity[session_id] = activity
                    continue
            requested = session_id in self.tui_gate_requested
            self.tui_gate_requested.discard(session_id)
            try:
                inspected = await self.starling.inspect(session_id)
            except BaseException as exc:
                if requested:
                    self.tui_gate_requested.add(session_id)
                if isinstance(exc, StarlingError):
                    if retry_at is not None:
                        self.tui_gate_retry_at[session_id] = moment + interval
                    continue
                raise
            self.tui_gate_retry_at.pop(session_id, None)
            self.tui_gate_seen[session_id] = (activity, moment)
            self.tui_gate_generations[session_id] = generation
            self.tui_gate_registry_waiting[session_id] = registry_signal
            self.tui_gate_activity[session_id] = activity
            self.tui_gate_checked_at[session_id] = moment
            # A command may have completed while inspect was in flight. Its
            # newly added request must survive this older screen snapshot.
            tui = inspected.get("tui") if isinstance(inspected.get("tui"), dict) else {}
            kind = str(tui.get("class") or "")
            # Trust the hash only for a screen that stayed put through inspect
            # and was readable; otherwise a redraw could hide a dialog forever.
            if (pane_hash is not None and kind != "unreadable"
                    and await self._pane_hash(str(info.get("socket") or "")) == pane_hash):
                self.tui_gate_hashes[session_id] = pane_hash
            else:
                self.tui_gate_hashes.pop(session_id, None)
            if session_id in self.tui_gate_requested or session_id in self.waiting_actions_running:
                continue
            if kind not in {"", "unreadable"}:
                previous_kind = self.attachment_tui_class.get(session_id)
                self.attachment_tui_class[session_id] = kind
                if kind == "ready" and previous_kind != "ready":
                    self._wake_attachment_retry(application, session_id, self.state.attachment_queue_head(session_id))
            hint = str(tui.get("hint") or "")
            if (kind == "waiting" and link is not None
                    and (self.session_link(session_id) or link).state.get("status") != "waiting"):
                continue  # A list on the screen, not a question: Claude Code waits for nobody.
            if kind == "waiting":
                self.waiting_gaps.discard(session_id)
                title = str(inspected.get("title") or info.get("title") or session_id)
                try:
                    await self._watch_waiting_dialog(application, session_id, title, inspected, tui)
                except TelegramError as exc:
                    self._defer_tui_alert(session_id, exc)
                continue
            if was_waiting:
                if kind in {"", "unreadable"}:
                    continue
                if session_id not in self.waiting_gaps:
                    # A single redraw may hide the menu. Keep the old card
                    # until a second observation, with live checks on its keys.
                    self.waiting_gaps.add(session_id)
                    continue
                self._clear_waiting_dialog(session_id)
            if kind in {"", "ready", "busy", "unreadable", "hook-wait", "paste-chip"}:
                if kind != "hook-wait":
                    self.state.set_setting(f"tui_alert:{session_id}", "")
                continue
            target = str(tui.get("target") or "")
            token = f"{kind}:{hint}:{target}" if target else f"{kind}:{hint}"
            if kind == "tasks-focus":
                # Re-evaluated every minute, also after a card: the terminal may
                # have gone idle since, and then the focus is returned without it.
                self.tui_gate_hashes.pop(session_id, None)
                alert = self.state.get_setting(f"tui_alert:{session_id}") or ""
                if not await self._settle_tasks_focus(application, session_id, str(info.get("socket") or "")):
                    if not alert.startswith("tasks-focus:"):
                        # A card about an earlier screen must not mute that screen later.
                        self.state.set_setting(f"tui_alert:{session_id}", "")
                    continue
            if (
                kind != "model-switch-choice"
                and self.state.get_setting(f"tui_alert:{session_id}") == token
                and (kind != "resume-choice" or time.time() < float(
                    self.state.get_setting(f"resume_choice_expires:{session_id}") or 0
                ))
            ):
                continue
            title = str(inspected.get("title") or info.get("title") or session_id)
            try:
                if kind == "resume-choice":
                    await self._send_resume_choice(application, session_id, title, tui)
                elif kind == "tasks-focus":
                    await self._send_tasks_focus(application, session_id, title)
                elif kind == "model-switch-choice":
                    await self._send_model_switch_choice(application, inspected)
                else:
                    await self.send_session_text(
                        application,
                        session_id,
                        title,
                        self._tui_alert_text(title, kind),
                    )
                self.state.set_setting(f"tui_alert:{session_id}", token)
            except TelegramError as exc:
                self._defer_tui_alert(session_id, exc)

    async def _watch_once(
        self, application: Application, sessions: list[dict[str, Any]] | None = None,
    ) -> None:
        self.pass_sends.clear()
        if sessions is None:
            sessions = await self._refresh_live_owners()
            if not self.registry_available:
                return
        sessions = self._set_live_owners(sessions)
        await self._report_unowned_duplicates(application.bot)
        known = self.state.cursors()
        for info in sessions:
            session_id = str(info.get("id") or "")
            if not session_id or self.session_retry_after.get(session_id, 0) > time.monotonic():
                continue
            claude = info.get("claude") or {}
            cursor = known.get(session_id) or {}
            values = dict(
                session_id=session_id, title=str(info.get("title") or session_id),
                claude_session_id=str(claude.get("sessionId") or cursor.get("claude_session_id") or ""),
                transcript=str(claude.get("transcript") or cursor.get("transcript_path") or ""),
                status=str(claude.get("status") or info.get("serviceState") or ""),
            )
            try:
                turn_key = "pending_started_at:" + session_id
                async with self.session_locks[session_id]:
                    await self._baseline_session(info)
                    await self._flush_live(application, **values)
                    cursor = self.state.cursor(session_id)
                    pending_started = self.state.get_setting(turn_key)
                await self._drain_deliveries(application, session_id)
                async with self.session_locks[session_id]:
                    if self.muted():
                        continue
                    # A turn admitted during pacing needs a fresh status poll.
                    if (cursor != self.state.cursor(session_id)
                            or pending_started != self.state.get_setting(turn_key)):
                        self.registry_polled_at = float("-inf")
                        continue
                    await self._watch_session(application, **values,
                                              registry_live=bool(claude.get("status")),
                                              cursor=cursor)
                await self._drain_deliveries(application, session_id)
                if session_id not in self.file_drains and self.session_retry_after.get(session_id, 0) <= time.monotonic():
                    self.session_failures.pop(session_id, None)
                    self.session_retry_after.pop(session_id, None)
            except asyncio.CancelledError:
                raise
            except Exception:
                self.session_failures[session_id] += 1
                delay = min(300, 2 ** min(self.session_failures[session_id], 8))
                self.session_retry_after[session_id] = time.monotonic() + delay
                logger.exception("Delivery failed for session %s; retry in %ss", session_id, delay)

        await self._watch_stopped_pending(application)

    async def _watch_session(
        self,
        application: Application,
        *,
        session_id: str,
        title: str,
        claude_session_id: str,
        transcript: str,
        status: str,
        registry_live: bool,
        cursor: dict[str, object] | None,
    ) -> None:
        if not await self._eligible_session(session_id, transcript):
            return
        if not transcript or not claude_session_id:
            return
        path = Path(transcript)
        if not self._safe_transcript(path, session_id=session_id):
            logger.warning("Ignoring unsafe transcript path for %s: %s", session_id, path)
            return
        try:
            current_size = path.stat().st_size
        except OSError:
            return

        if cursor is None:
            self.state.save_cursor(
                session_id,
                claude_session_id=claude_session_id,
                transcript_path=transcript,
                byte_offset=current_size,
                last_status=status,
                pending=False,
            )
            return

        if (cursor.get("claude_session_id") != claude_session_id
                or cursor.get("transcript_path") != transcript):
            self.state.save_cursor(
                session_id, claude_session_id=claude_session_id, transcript_path=transcript,
                byte_offset=current_size, last_status=status, pending=False,
            )
            cursor = self.state.cursor(session_id) or {}
        if self.state.has_blocking_deliveries(session_id):
            return

        offset = int(cursor.get("byte_offset", 0))
        pending = bool(cursor.get("pending"))
        waiting_stop = self.state.get_setting("stop_pending:" + session_id)
        if pending and waiting_stop and waiting_stop == self.state.get_setting("pending_started_at:" + session_id):
            # A Stop is waiting for its specific final row; an intermediate
            # response or an idle registry must not complete that pending turn.
            return
        finished = status in {"idle", "stopped", "inactive", "failed"}
        if pending and not registry_live and not finished:
            updated_at = self.state.cursor_updated_at(session_id) or 0.0
            if time.time() - updated_at >= 60:
                await self.send_session_text(
                    application,
                    session_id,
                    title,
                    tr("session.registry_missing"),
                )
                self.state.save_cursor(
                    session_id,
                    claude_session_id=claude_session_id,
                    transcript_path=transcript,
                    byte_offset=offset,
                    last_status="registry-missing",
                    pending=False,
                )
                return
        if current_size < offset:
            stamp = await asyncio.to_thread(self._baseline_time, path, current_size)
            self.state.advance_transcript_watermark(session_id, transcript, claude_session_id, stamp)
            self.state.save_cursor(session_id, claude_session_id=claude_session_id,
                transcript_path=transcript, byte_offset=current_size, last_status=status, pending=False)
            return
        if finished and current_size > offset:
            live = self.state.live_cursor(session_id)
            # The live scanner already owns these records. Re-reading a large
            # pending span here duplicates its work on every unchanged poll.
            live_matches = live is not None and (
                live.get("claude_session_id") == claude_session_id
                and live.get("transcript_path") == transcript
                and 0 <= int(live["byte_offset"]) <= current_size
            )
            result = (TranscriptRead("", int(live["byte_offset"])) if live_matches
                      else await asyncio.to_thread(read_assistant_text, path, offset))
            if (
                pending
                and result.text
                and self.state.live_cursor(session_id) is None
            ):
                # Commit only after Telegram accepted every chunk. A retry may
                # duplicate text after a mid-chunk failure, but it cannot lose it.
                await self._flush_live(application, session_id=session_id, title=title,
                    claude_session_id=claude_session_id, transcript=transcript, status=status)
            self.state.save_cursor(
                session_id,
                claude_session_id=claude_session_id,
                transcript_path=transcript,
                byte_offset=result.new_offset,
                last_status=status,
                pending=False if finished else pending,
            )
            if finished:
                self._clear_live_coverage(session_id)
        elif finished and pending:
            if self._live_covered_pending(session_id, claude_session_id, offset):
                self.state.save_cursor(
                    session_id, claude_session_id=claude_session_id, transcript_path=transcript,
                    byte_offset=offset, last_status=status, pending=False,
                )
                self._clear_live_coverage(session_id)
                return
            updated_at = self.state.cursor_updated_at(session_id) or 0.0
            no_answer = (
                status in {"stopped", "inactive", "failed"}
                or cursor.get("last_status") == "busy"
                or time.time() - updated_at >= 30
            )
            if no_answer:
                await self.send_session_text(
                    application,
                    session_id,
                    title,
                    tr("session.no_reply"),
                )
                self.state.save_cursor(
                    session_id,
                    claude_session_id=claude_session_id,
                    transcript_path=transcript,
                    byte_offset=offset,
                    last_status=status,
                    pending=False,
                )
                self._clear_live_coverage(session_id)
        elif cursor.get("last_status") != status:
            self.state.save_cursor(
                session_id,
                claude_session_id=claude_session_id,
                transcript_path=transcript,
                byte_offset=offset,
                last_status=status,
                pending=pending,
            )

    @staticmethod
    def _scan_live_transcript(
        path: Path, generation: dict | None, occurrences: dict[str, int], pending_tools: dict,
        cursor: dict | None, response: dict, changed: bool,
        claude_session_id: str, status: str, *, discard_pending: bool = False,
    ) -> tuple:
        """All transcript I/O and one-time cursor migrations run off the loop."""
        current_size = path.stat().st_size
        scan_fingerprint = transcript_fingerprint(path, current_size)
        reset_occurrences = not generation or not generation.get("incremental")
        if generation:
            offset = int(generation.get("scan_offset") or generation["byte_offset"])
            saved = generation["fingerprint"]
            if saved.startswith("["):
                current = transcript_fingerprint(path, offset)
                if not reset_occurrences and saved == current and offset >= current_size:
                    # Also skip unchanged bytes beyond a held cursor (partial
                    # JSON or a SendUserFile still waiting for its tool result).
                    idle = AssistantRecordsRead(
                        (), int(generation["byte_offset"]), scan_offset=offset,
                        partial_start=generation.get("partial_start"),
                    )
                    return idle, (), offset, saved, saved, False
                matches = transcript_fingerprint_matches(saved, current)
            else:
                matches = False  # Legacy whole-prefix hashes migrate through bounded recovery.
            if offset > current_size or not matches:
                # The fingerprint covers every byte of a small file. An exact
                # copy at the fully scanned EOF already has its record IDs;
                # only unresolved origins still need to be marked skipped.
                try:
                    before = json.loads(saved) if saved.startswith("[") else []
                except ValueError:
                    before = []
                after = json.loads(scan_fingerprint)
                if (generation.get("incremental") and len(before) == 8 and before[0] == "v2"
                        and before[3] == before[4] == current_size <= 2 * FINGERPRINT_WINDOW
                        and before[7] == after[7]):
                    tools = pending_tools if isinstance(pending_tools, dict) else pending_tools.values
                    skipped = tuple(value[4] for value in tools.values())
                    return (AssistantRecordsRead((), current_size, occurrences=occurrences, scan_offset=current_size), skipped,
                            current_size, scan_fingerprint, scan_fingerprint, True)
                # Replacement/truncation consumes a new EOF baseline. Seed the
                # identities too: a repeated row at its timestamp must stay skipped.
                seeded = Bridge._baseline_window(path, current_size)
                if not transcript_fingerprint_matches(scan_fingerprint, transcript_fingerprint(path, current_size)):
                    return AssistantRecordsRead((), 0, scan_offset=0), (), current_size, "", "", True
                skipped = Bridge._baseline_record_ids(seeded)
                return (AssistantRecordsRead((), current_size, occurrences=seeded.occurrences, scan_offset=current_size,
                                                     prompt_end=seeded.prompt_end, observed_timestamp=seeded.observed_timestamp,
                                                     baseline_floor=seeded.baseline_floor, baseline_uncertain=seeded.baseline_uncertain,
                                                     baseline_prefix_skipped=seeded.baseline_prefix_skipped), skipped,
                        current_size, scan_fingerprint, scan_fingerprint, True)
        elif changed:
            offset = 0
        elif cursor is not None:
            offset = int(cursor.get("byte_offset", 0))
            if not 0 <= offset <= current_size:
                offset = 0
        elif (response.get("pending") and response.get("claude_session_id") == claude_session_id
                and response.get("transcript_path") == str(path)):
            offset = int(response.get("byte_offset", 0))
            if not 0 <= offset <= current_size:
                offset = 0
        elif status == "busy":
            prompt_end = latest_user_prompt_end(path, max_bytes=RECOVERY_WINDOW)
            offset = current_size if prompt_end is None else prompt_end
        else:
            offset = current_size
        # Migrate only a bounded suffix; byte-bound identities do not require
        # reconstructing occurrences from hundreds of megabytes of history.
        start = max(offset, bounded_tail_start(path)) if reset_occurrences else offset
        result = read_assistant_records(path, start,
                                        {} if reset_occurrences else occurrences,
                                        discard_pending=discard_pending,
                                        pending_tools={} if reset_occurrences else pending_tools,
                                        partial_start=None if reset_occurrences else generation.get("partial_start"),
                                        skip_pending_before=offset if reset_occurrences else 0,
                                        prompt_end=(generation or {}).get("prompt_end"))
        skipped_ids = ()
        if reset_occurrences and offset:
            skipped_ids = tuple(record.record_id for record in result.records if record.new_offset <= offset)
            result = replace(result, records=tuple(record for record in result.records if record.new_offset > offset))
        checkpoint_fingerprint = transcript_fingerprint(path, result.scan_offset)
        if not transcript_fingerprint_matches(scan_fingerprint, transcript_fingerprint(path, current_size)):
            # Never seed skipped identities from a replacement that raced the
            # scan: they could suppress its new records on the next pass.
            return AssistantRecordsRead((), 0, scan_offset=0), (), current_size, "", "", True
        return result, skipped_ids, current_size, scan_fingerprint, checkpoint_fingerprint, reset_occurrences

    async def _stop_reply_coverage(self, session_id: str, source: dict, prompt_end: int | None,
                                   offset: int, record_uuid: str, answer: str,
                                   path: Path | None) -> tuple[bool, str]:
        """Find queued text for this Stop and return any text still needing delivery."""
        digest = text_digest(answer)
        record_prefix = f"uuid:{record_uuid}:text:" if record_uuid else ""
        matching_rows: list[list[AssistantRecord]] = []
        if path is not None:
            tail = await asyncio.to_thread(bounded_tail_start, path)
            start = tail if record_prefix else max(offset, tail)
            parsed = await asyncio.to_thread(read_assistant_records, path, start, {},
                                             pending_tools={}, prompt_end=prompt_end)
            texts_by_row: dict[int, list[AssistantRecord]] = defaultdict(list)
            for record in (*parsed.records, *parsed.deferred_records):
                if not record.text or record.claude_session_id not in ("", source["claude_session_id"]):
                    continue
                if record_prefix:
                    if not record.record_id.startswith(record_prefix):
                        continue
                elif record.prompt_end != prompt_end or record.start_offset < (prompt_end or 0):
                    continue
                texts_by_row[record.start_offset].append(record)
            matching_rows = [row for row in texts_by_row.values()
                             if text_digest("\n\n".join(record.text for record in row)) == digest]

        # A baseline marks records seen without taking delivery ownership.
        owned = await asyncio.to_thread(self.state.owned_reply_records, session_id,
            {record.record_id for row in matching_rows for record in row})
        if any(all(record.record_id in owned for record in row) for row in matching_rows):
            return True, ""

        # A large or unavailable row may be beyond the bounded read. Use the
        # queue's text evidence, scoped by UUID or by the admitted prompt.
        durable_rows: dict[tuple[int, str], dict[int, str]] = defaultdict(dict)
        for offset_in_file, identity, normalized in await asyncio.to_thread(
                self.state.stop_records, session_id, source["transcript_path"], source["claude_session_id"],
                prompt_end, offset, hashlib.sha256(answer.encode()).hexdigest(), digest, record_prefix):
            if normalized is None:
                continue
            row_identity, _, index = identity.rsplit(":", 2)
            durable_rows[offset_in_file, row_identity][int(index)] = normalized
        normalized_answer = normalize_reply(redact(answer))
        if any("".join(parts[index] for index in sorted(parts)) == normalized_answer
               for parts in durable_rows.values()):
            return True, ""

        for row in reversed(matching_rows):
            missing = [record.text for record in row if record.record_id not in owned]
            if len(missing) < len(row):
                return False, "\n\n".join(missing)
        return False, answer

    async def _consume_stop_fallback(self, session_id: str, record: AssistantRecord,
                                     path: Path, claude_id: str) -> bool:
        if not record.text:
            return False
        claude_id = record.claude_session_id or claude_id
        key = "stop_fallbacks:" + session_id
        fallbacks = json.loads(self.state.get_setting(key) or "[]")
        identity = record.record_id.rsplit(":text:", 1)[0]
        siblings = None
        for item in fallbacks:
            if item["claude_session_id"] != claude_id or item["transcript_path"] != str(path.resolve()):
                continue
            # A prepared fallback alone owns nothing. Pending and unknown
            # sends own the reply until the queue resolves them.
            if self.state.delivery_status(session_id, "hook:" + item["event_id"]) in (None, "cancelled"):
                continue
            if item.get("record_uuid"):
                if identity != "uuid:" + item["record_uuid"]:
                    continue
            else:
                if record.start_offset < item["start_offset"]:
                    continue
                prompt = record.prompt_end
                if prompt is None:
                    prompt = await asyncio.to_thread(latest_user_prompt_end, path, record.start_offset,
                                                     max_bytes=RECOVERY_WINDOW)
                if prompt != item.get("prompt_end"):
                    continue
            row_digest = record.normalized_row_hash or text_digest(record.text)
            if row_digest != text_digest(item["text"]):
                continue
            if siblings is None:
                parsed = await asyncio.to_thread(read_assistant_records, path, record.start_offset, {},
                    pending_tools={}, end_offset=record.new_offset)
                siblings = [part for part in (*parsed.records, *parsed.deferred_records)
                            if part.start_offset == record.start_offset and part.text]
            if text_digest("\n\n".join(part.text for part in siblings)) != row_digest:
                continue
            if self.state.consume_stop_fallback(session_id, item["event_id"],
                    [other for other in fallbacks if other is not item],
                    [part.record_id for part in siblings]):
                return True
        return False

    def _display_owns_record(self, session_id: str, source: dict) -> bool:
        digest = source.get("reply_digest")
        return bool(digest and self.state.owns_reply_text(session_id, source, digest, display_only=True))

    def _enqueue_recovered_reply(self, session_id: str, title: str, text: str,
                                 source_key: str, origin: dict) -> str:
        heading = (tr("session_reply", title=title, text="")
                   if self.state.active_session() != session_id else "")
        label = heading + tr("bridge.display.recovered")
        text = redact(text)
        body = label + "\n\n" + text
        if len(body.encode("utf-16-le")) <= MAX_TELEGRAM_TEXT * 2:
            part = {"kind": "plain", "text": body}
        else:
            # Keep even a multi-frame answer within one Telegram message.
            part = {"kind": "display_document", "text": text, "caption": label}
        return self._enqueue_delivery(session_id, source_key, {"heading": heading,
                                       "parts": [dict(part, status="pending")]}, source=origin)

    async def _reconcile_display_turn(self, session_id, title, event, source, since,
                                      cutoff, stamp, messages, prompt_end) -> bool:
        generation = source["claude_session_id"]
        self.display_monitor.parsed_turn(session_id, generation, prompt_end)
        turn = messages[0][0]
        origin = dict(source, origin="display", turn_id=turn, prompt_end=prompt_end,
                      turn_start=since, turn_stop=stamp)
        matches = self.state.display_matcher(session_id, origin)
        missing = []
        for _, message, text, _ in messages:
            normalized = normalize_reply(redact(text))
            if normalized and not matches(normalized):
                missing.append((message, text, normalized))
        if not missing:
            return False
        total = int(self.state.get_setting("display_mismatches") or 0)
        self.state.set_setting("display_mismatches", str(total + len(missing)))
        logger.info("MessageDisplay %s: %d mismatches (message_id, length) %r",
                    session_id, len(missing), [(mid[:256], len(text)) for mid, text, _ in missing])
        if self.state.get_setting("display_recovery") != "on":
            return False
        try:
            fresh = await asyncio.to_thread(turn_started_after, Path(source["transcript_path"]), generation,
                                           event.get("_transcript_prompt_end"), cutoff, messages[0][3])
        except OSError:
            # The transcript may rotate after Stop. Retire this observed mismatch.
            return False
        if not fresh:
            return False
        _, text, normalized = missing[0]
        digest = text_digest(text)
        origin.update(reply_digest=digest, reply_normalized=normalized)
        # Share the existing final-answer fallback's durable identity.
        key = ("hook:" + event["_bridge_event_id"] if digest == event.get("last_assistant_digest")
               else "display:" + hashlib.sha256(json.dumps([generation, turn]).encode()).hexdigest())
        return bool(self._enqueue_recovered_reply(session_id, title, text, key, origin))

    async def _process_display_stops(self, application: Application, sessions: list[dict]) -> None:
        if self.muted() or self.state.owner_chat() is None:
            return
        self._set_live_owners(sessions)
        if self.registry_suspended or not self.registry_available:
            return
        directory = self.config.data_dir / "activity"
        muted_until = float(self.state.get_setting("display_discard_before") or 0)
        pending_stops = set()
        for marker in sorted(directory.glob("*.stop.json")):
            try:
                if marker.stat().st_size > 65536:
                    marker.unlink(missing_ok=True)
                    continue
                event = json.loads(marker.read_bytes())
                if not isinstance(event, dict) or event.get("agent_id") or not all(
                    isinstance(event.get(field), str) and event[field]
                    for field in ("_kzc_id", "_bridge_event_id", "session_id", "transcript_path")
                ):
                    marker.unlink(missing_ok=True)
                    continue
                prompt_offset = event.get("_transcript_prompt_end")
                if prompt_offset is not None and (type(prompt_offset) is not int
                                                  or not 0 < prompt_offset < 2**63):
                    marker.unlink(missing_ok=True)
                    continue
                session_id = event["_kzc_id"]
                stamp = float(event["_created_at"])
                event_id = event["_bridge_event_id"]
                if (not math.isfinite(stamp) or stamp <= muted_until or not 0 <= time.time() - stamp <= 600
                        or not EVENT_ID_RE.fullmatch(event_id) or event["hook_event_name"] != "Stop"):
                    marker.unlink(missing_ok=True)
                    continue
                if session_id in pending_stops:
                    continue
                # Wait for the legacy final-answer fallback to either settle or retire.
                # Its delivery evidence then covers partial display renderings, too.
                if (time.time() - stamp < DISPLAY_GRACE or
                        (event.get("last_assistant_digest")
                         and (self.config.events_dir / f"{event_id}.json").exists())):
                    pending_stops.add(session_id)
                    continue
                info = (self.live_owners or {}).get(session_id) or {}
                current = info.get("claude") or {}
                generation = event["session_id"]
                if (not generation or current.get("sessionId") != generation or not
                        await self._eligible_session(session_id, event["transcript_path"])):
                    marker.unlink(missing_ok=True)
                    continue
                boundary_key = f"display_previous_stop:{session_id}:{generation}"
                since = max(muted_until, float(self.state.get_setting(boundary_key) or 0))
                messages, paths = await asyncio.to_thread(stopped_display, directory, session_id,
                    generation, str(event.get("turn_id") or ""), stamp, since)
                async with self.session_locks[session_id]:
                    current = ((self.live_owners or {}).get(session_id) or {}).get("claude") or {}
                    if (self.muted() or current.get("sessionId") != generation
                            or not await self._eligible_session(session_id, event["transcript_path"])):
                        continue
                    title = str(info.get("title") or session_id)
                    source = self._source(session_id, transcript=event["transcript_path"], claude_id=generation)
                    prompt_end = event.get("_transcript_prompt_end")
                    if prompt_end is None:
                        cursor = self.state.transcript_generation(session_id, source["transcript_path"], generation)
                        prompt_end = (cursor or {}).get("prompt_end")
                    queued = messages and await self._reconcile_display_turn(
                        session_id, title, event, source, since, muted_until, stamp, messages, prompt_end)
                    # A Stop may have arrived while a previous session's Telegram
                    # request was waiting. Fence its draft before consuming the marker.
                    self.work_cards.observe_stop(session_id, generation, stamp, event)
                    self.state.set_setting(boundary_key, str(max(since, stamp)))
                    for path in paths:
                        path.unlink(missing_ok=True)
                    marker.unlink(missing_ok=True)
                if queued:
                    await self._drain_deliveries(application, session_id)
            except OSError:
                # The activity producer can prune files while this phase runs.
                # Retain a still-present marker for transient read/write errors.
                continue
            except (ValueError, KeyError, TypeError, OverflowError, RecursionError):
                logger.warning("Invalid display Stop marker %s", marker.name)
                marker.unlink(missing_ok=True)

    async def _queue_transcript_record(self, session_id: str, title: str,
                                       record: AssistantRecord, path: Path, source: dict) -> bool:
        """Transfer one validated record to the common durable delivery queue."""
        queued = False
        if record.created_at:
            self._ingest_outbox(session_id=session_id, before=record.created_at)
        if record.text and not self._display_owns_record(session_id, source):
            self._enqueue_text(session_id, title, record.text, "record:" + record.record_id, source=source)
            queued = True
        for attachment in record.files:
            event_id = str(uuid.uuid5(uuid.NAMESPACE_URL,
                f"{FILE_NAMESPACE}:{session_id}:{attachment.tool_use_id}:{attachment.index}"))
            if self.state.event_delivered(event_id):
                continue
            staged = await asyncio.to_thread(
                self._queue_native_file, session_id, event_id, attachment,
                transcript=path, claude_session_id=str(source["claude_session_id"]), source=source,
            )
            if staged:
                self._ingest_outbox(session_id=session_id, only_event=event_id)
                queued = True
            else:
                self._enqueue_text(session_id, title,
                    tr("delivery.file_inaccessible"),
                    "unavailable:" + event_id, source=source)
        self.state.mark_record_seen(session_id, record.record_id)
        return queued

    async def _release_deferred_generation(self, session_id: str, transcript: str,
                                            claude_id: str, title: str) -> None:
        """Retire unresolved origins only after handing off confirmed output."""
        if not await self._eligible_session(session_id, transcript):
            return
        records = await asyncio.to_thread(self.state.ready_transcript_records,
            session_id, transcript, claude_id, AssistantRecordsRead((), 0), reset=True)
        for record in records:
            if self.state.record_seen(session_id, record.record_id):
                continue
            if record.claude_session_id and record.claude_session_id != claude_id:
                continue
            source = self._record_source(session_id, record, transcript, claude_id)
            if not self._source_timestamp_allowed(session_id, source):
                continue
            if record.result_timestamp_present:
                if record.timestamp_present and record.result_created_at < record.created_at:
                    continue
                result_source = dict(source, timestamp=record.result_created_at,
                    timestamp_required=True, record_id=record.result_record_id or record.record_id + ":result")
                if not self._source_timestamp_allowed(session_id, result_source):
                    continue
            path = Path(transcript)
            if await self._consume_stop_fallback(session_id, record, path, claude_id):
                continue
            # Freshness was checked against the old generation before either
            # baseline can advance it. Durable admission survives UUID rotation.
            source["admitted"] = True
            await self._queue_transcript_record(session_id, title, record, path, source)

    async def _flush_live(
        self, application: Application, *, session_id: str, title: str,
        claude_session_id: str, transcript: str, status: str,
        retire_generation: bool = False,
        historical: bool = False,
    ) -> bool:
        """Transfer complete records to durable delivery ownership before moving cursors."""
        if historical or retire_generation or not await self._eligible_session(session_id, transcript):
            return False
        current_id = str((self.live_owners[session_id].get("claude") or {}).get("sessionId") or "")
        if current_id and claude_session_id != current_id:
            return False
        await self._baseline_session(self.live_owners[session_id])
        if not transcript or not claude_session_id:
            return False
        path = Path(transcript)
        if not self._safe_transcript(path, session_id=session_id):
            return False
        cursor = self.state.live_cursor(session_id)
        if cursor is None:
            response = self.state.cursor(session_id)
            if response is not None and (
                response.get("claude_session_id") != claude_session_id
                or response.get("transcript_path") != transcript
            ):
                # Older installations may have only a pending response cursor.
                # It still owns the unread old generation on UUID rotation.
                cursor = response
        changed = cursor is not None and (
            cursor.get("claude_session_id") != claude_session_id
            or cursor.get("transcript_path") != transcript
        )
        if changed:
            old_path = str(cursor.get("transcript_path") or "")
            if not old_path or not Path(old_path).is_file():
                self._enqueue_text(session_id, title,
                    tr("history.file_unavailable"),
                    f"missing-transcript:{old_path}")
        generation = self.state.transcript_generation(session_id, transcript, claude_session_id)
        response_cursor = self.state.cursor(session_id) or {}
        try:
            if (response_cursor.get("transcript_path") == transcript
                    and int(response_cursor.get("byte_offset") or 0) > path.stat().st_size):
                self.observed_transcripts.pop(session_id, None)
                await self._baseline_session(self.live_owners[session_id])
                generation = self.state.transcript_generation(session_id, transcript, claude_session_id)
                cursor = self.state.live_cursor(session_id)
        except OSError:
            pass
        stat_key = (session_id, transcript, claude_session_id)
        try:
            stat = path.stat()
            stat_value = (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns,
                          (generation or {}).get("scan_offset"), (generation or {}).get("fingerprint"))
            if self.transcript_stats.get(stat_key) == stat_value:
                await self._drain_deliveries(application, session_id)
                return False
        except OSError:
            stat_value = None
        occurrences = (await asyncio.to_thread(
            self.state.transcript_occurrences, session_id, transcript, claude_session_id,
        ) if generation and generation.get("incremental") else {})
        pending_tools = (await asyncio.to_thread(
            self.state.transcript_pending_tools, session_id, transcript, claude_session_id,
        ) if generation and generation.get("incremental") else {})
        try:
            (result, skipped_ids, current_size, scan_fingerprint,
             checkpoint_fingerprint, reset_occurrences) = await asyncio.to_thread(
                self._scan_live_transcript, path, generation, occurrences, pending_tools,
                cursor, self.state.cursor(session_id) or {}, changed,
                claude_session_id, status,
            )
        except FileNotFoundError:
            if generation is None:
                return False
            # Confirmed outputs already parsed into SQLite remain recoverable
            # even after rotation removes their source transcript.
            result = AssistantRecordsRead((), 0, scan_offset=0)
            skipped_ids, current_size = (), 0
            scan_fingerprint = checkpoint_fingerprint = ""
            reset_occurrences = True
        except OSError:
            return False
        preserved_records = (await asyncio.to_thread(self.state.ready_transcript_records,
            session_id, transcript, claude_session_id, AssistantRecordsRead((), 0), reset=True)
            if reset_occurrences else ())
        preserved_ids = {record.record_id for record in preserved_records}
        if reset_occurrences and generation:
            baseline_stamp = max(result.observed_timestamp, result.baseline_floor)
            if result.baseline_floor:
                self.state.set_setting(self._baseline_key(session_id, transcript, claude_session_id) + ":closed_time",
                                       str(result.baseline_floor))
            self.state.set_setting(self._baseline_key(session_id, transcript, claude_session_id) + ":unknown_prefix",
                                   "1" if result.baseline_prefix_skipped else "0")
            self.state.advance_transcript_watermark(session_id, transcript, claude_session_id, baseline_stamp)
            self.state.set_setting(self._baseline_key(session_id, transcript, claude_session_id), str(current_size))
            self._retire_stale_deliveries(session_id)
        if skipped_ids:
            await asyncio.to_thread(self.state.mark_records_seen, session_id,
                                    (identity for identity in skipped_ids if identity not in preserved_ids))
        for prompt, tool_id, version, created_at, generation_id in result.tool_turns:
            if created_at >= self.started_at and generation_id in (None, claude_session_id):
                self.display_monitor.transcript_tool(session_id, claude_session_id, version,
                                                     prompt, tool_id, time.monotonic())
        queued = False
        ready = await asyncio.to_thread(
            self.state.ready_transcript_records, session_id, transcript, claude_session_id,
            result, reset=reset_occurrences,
        )
        records = await asyncio.to_thread(self.state.filter_unseen_records, session_id, ready)
        recovery = self.recovery_limits.get(session_id)
        if recovery:
            boundary, cutoff, observed = recovery
            # Already parsed origins retain ownership even after a long tool call.
            # The ten-minute recovery window applies only to unobserved rows;
            # outgoing rate limits own volume, including across /resume.
            owned_tools = pending_tools.values if hasattr(pending_tools, "values") and not isinstance(pending_tools, dict) else pending_tools
            floor = self.state.transcript_watermark(session_id, transcript, claude_session_id)
            durable = {value[4] for value in owned_tools.values() if value[5] >= floor}
            deferred = preserved_records or await asyncio.to_thread(self.state.ready_transcript_records,
                session_id, transcript, claude_session_id, AssistantRecordsRead((), 0), reset=True)
            durable.update(record.record_id for record in deferred if record.timestamp_present
                           and record.created_at >= floor)
            recent = [record for record in records if record.new_offset <= boundary
                      and record.record_id not in durable
                      and ((record.timestamp_present and cutoff < record.created_at <= observed + 120)
                           or (not record.timestamp_present and self._record_source(
                               session_id, record, transcript, claude_session_id)["new_bytes"]))]
            permitted = {record.record_id for record in recent} | durable
            records = tuple(record for record in records
                            if record.new_offset > boundary or record.record_id in permitted)
        for record in records:
            if (record.claude_version and record.text and record.created_at >= self.started_at
                    and (not record.claude_session_id or record.claude_session_id == claude_session_id)):
                self.display_monitor.transcript_turn(session_id, claude_session_id, record.claude_version,
                                                     record.prompt_end, time.monotonic())
            if self.state.record_seen(session_id, record.record_id):
                continue
            if await self._consume_stop_fallback(session_id, record, path, claude_session_id):
                continue
            source = self._record_source(session_id, record, transcript, claude_session_id)
            if reset_occurrences and record.record_id in preserved_ids:
                source["admitted"] = True
            if not self._source_allowed(session_id, source) or not self._record_result_allowed(session_id, record, source):
                self.state.mark_record_seen(session_id, record.record_id)
                continue
            queued = await self._queue_transcript_record(session_id, title, record, path, source) or queued
            if recovery and record.new_offset <= recovery[0]:
                self.recovered_records[session_id].add(record.record_id)
        # Every item is now durable, including pending and unknown deliveries.
        try:
            current_fingerprint = await asyncio.to_thread(transcript_fingerprint, path, current_size)
        except OSError:
            current_fingerprint = ""
        if not transcript_fingerprint_matches(scan_fingerprint, current_fingerprint):
            # A replacement during parsing/staging must not bind an old offset
            # to new bytes. Already queued IDs are safe; rescan the new generation.
            committed_offset = 0
            checkpoint_fingerprint = ""
            # Preserve both earlier and newly parsed withheld outputs when
            # the source changes while a preceding file is being staged.
            preserved = await asyncio.to_thread(
                self.state.ready_transcript_records, session_id, transcript, claude_session_id,
                AssistantRecordsRead((), 0), reset=True,
            )
            preserved = await asyncio.to_thread(self.state.filter_unseen_records, session_id, preserved)
            result = AssistantRecordsRead((), 0, scan_offset=0,
                                          deferred_records=(*preserved, *result.deferred_records))
            reset_occurrences = True
        else:
            committed_offset = result.new_offset
        await asyncio.to_thread(
            self.state.save_transcript_generation, session_id, transcript, claude_session_id,
            committed_offset, checkpoint_fingerprint,
            occurrences=result.occurrences, reset_occurrences=reset_occurrences,
            scan_offset=result.scan_offset, partial_start=result.partial_start,
            pending_tools=result.pending_tools, deferred_records=result.deferred_records,
            prompt_end=result.prompt_end,
        )
        if stat_value is not None and checkpoint_fingerprint:
            self.transcript_stats[stat_key] = (*stat_value[:5], result.scan_offset, checkpoint_fingerprint)
        self.state.save_live_cursor(session_id, claude_session_id=claude_session_id,
                                    transcript_path=transcript, byte_offset=committed_offset)
        if queued:
            response = self.state.cursor(session_id) or {}
            if response.get("pending"):
                self._mark_live_coverage(session_id, claude_session_id, int(response.get("byte_offset", 0)))
        await self._drain_deliveries(application, session_id)
        return queued

    def _queue_native_file(
        self,
        session_id: str,
        event_id: str,
        attachment: AssistantFile,
        *,
        transcript: Path | None = None,
        claude_session_id: str = "",
        source: dict | None = None,
    ) -> bool:
        provenance = source
        try:
            cwd = Path(attachment.cwd).expanduser().resolve()
            candidate = Path(attachment.path).expanduser()
            if not candidate.is_absolute() and not attachment.cwd:
                return False
            source = (
                (cwd / candidate).resolve()
                if not candidate.is_absolute()
                else candidate.resolve()
            )
            workspace_root = self.config.workspaces_dir.expanduser().resolve()
            allowed_roots = (
                workspace_root,
                (workspace_root.parent / "worktrees").resolve(),
                (self.config.inbox_dir.expanduser() / "attachments" / session_id).resolve(),
            )
            # Use the watcher's bound transcript, never a UUID/project supplied
            # by the attachment. Only this session's scratchpad is eligible.
            if transcript is not None and self._safe_transcript(transcript):
                bound = transcript.resolve()
                projects = self.config.claude_projects_dir.expanduser().resolve()
                if bound.stem == claude_session_id and bound.parent.parent == projects:
                    scratchpad = (
                        Path("/tmp").resolve() / f"claude-{os.getuid()}"
                        / bound.parent.name / claude_session_id / "scratchpad"
                    )
                    if scratchpad.resolve() == scratchpad:
                        allowed_roots += (scratchpad,)
            if (
                not source.is_file()
                or not any(source.is_relative_to(root) for root in allowed_roots)
            ):
                logger.warning("Ignoring unsafe SendUserFile path: %s", source)
                return False
            pending = self.config.outbox_dir / "pending" / f"{event_id}.json"
            staged = self.config.outbox_dir / "files" / f"{event_id}{source.suffix[:16]}"
            if pending.is_file() and staged.is_file():
                return True

            staged_tmp = staged.with_name(f".{staged.name}.{uuid.uuid4().hex}.tmp")
            try:
                with source.open("rb") as reader, staged_tmp.open("xb") as writer:
                    prefix = reader.read(3)
                    add_bom = source.suffix.lower() in {".md", ".txt"} and prefix != b"\xef\xbb\xbf"
                    written = 0
                    if add_bom:
                        writer.write(b"\xef\xbb\xbf")
                        written = 3
                    chunk = prefix
                    while chunk:
                        written += len(chunk)
                        if written > self.config.max_attachment_bytes:
                            raise OSError("SendUserFile exceeds attachment limit")
                        writer.write(chunk)
                        chunk = reader.read(1024 * 1024)
                staged_tmp.chmod(0o600)
                os.replace(staged_tmp, staged)
            finally:
                staged_tmp.unlink(missing_ok=True)
            with outbox_sequence(self.config.outbox_dir, session_id) as sequence:
                payload = {
                    "id": event_id,
                    "session_id": session_id,
                    "path": str(staged),
                    "filename": source.name,
                    "caption": attachment.caption or source.name,
                    "created_at": time.time(),
                    "sequence": sequence,
                    "source": provenance or self._source(session_id, transcript=str(transcript or ""), claude_id=claude_session_id),
                }
                pending_tmp = pending.with_name(f".{event_id}.{uuid.uuid4().hex}.tmp")
                try:
                    pending_tmp.write_text(
                        json.dumps(payload, ensure_ascii=False), encoding="utf-8"
                    )
                    pending_tmp.chmod(0o600)
                    os.replace(pending_tmp, pending)
                finally:
                    pending_tmp.unlink(missing_ok=True)
            return True
        except (OSError, RuntimeError, ValueError) as exc:
            logger.warning("Skipping unavailable SendUserFile attachment: %s", exc)
            return False

    async def error_handler(
        self, update: object, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        error = context.error
        if isinstance(update, Update):
            queue = context.application.update_queue
            if isinstance(queue, AdmissionQueue):
                # Capture the original error before a busy database can fail the
                # admission lookup too; the queue needs its transient category.
                queue.record_error(update, error)
            try:
                admitted = self.state.update_processed(update.update_id)
            except (OSError, sqlite3.Error):
                admitted = False
            if not admitted:
                logger.error("Telegram intake failed before durable admission", exc_info=error)
                raise ApplicationHandlerStop
        # python-telegram-bot retries transient polling failures itself.  A
        # getUpdates connection reset has no Update object and is not a bridge
        # failure, so do not turn routine network noise into an owner alert.
        if update is None and isinstance(error, (NetworkError, Conflict)):
            logger.warning("Transient Telegram polling error; retrying: %s", error)
            if isinstance(error, Conflict):
                self._conflict_streak = getattr(self, "_conflict_streak", 0) + 1
                if self._conflict_streak < 3:
                    return
                logger.error(
                    "Telegram getUpdates conflict persisted %s times",
                    self._conflict_streak,
                )
            else:
                self._conflict_streak = 0
                return
        else:
            if update is None and not isinstance(error, Conflict):
                self._conflict_streak = 0
        exc_info = (
            (type(error), error, error.__traceback__)
            if isinstance(error, BaseException)
            else None
        )
        logger.error("Unhandled Telegram handler error", exc_info=exc_info)
        try:
            if isinstance(update, Update) and self.allowed(update):
                message = update.effective_message
                if message is not None:
                    await self._reply_general(update,
                        tr("handler.failed")
                    )
                    return
            chat_id = self.state.owner_chat()
            if chat_id is not None:
                await self._send_background_message(context.bot, _mode="try",
                    chat_id=chat_id,
                    text=tr("handler.bridge_error", bridge=BRIDGE_NAME),
                )
        except DeliveryPaused:
            logger.debug("Telegram handler error notice deferred")
        except Exception:
            logger.exception("Unable to report Telegram handler error")

    async def _maintain_control_recovery(self, pending: set[str] | None, *, sends: bool = False) -> None:
        recover = self.starling.recover_sends if sends else self.starling.recover_control_sends
        workers: dict[str, asyncio.Task] = {}
        try:
            while True:
                for session_id, task in list(workers.items()):
                    if task.done():
                        del workers[session_id]
                        if not task.cancelled() and task.exception() is not None:
                            logger.warning("Control recovery deferred for %s: %s", session_id, task.exception())
                targets = {"*"} if pending is None else pending
                for session_id in targets:
                    if session_id not in workers:
                        recovery = (recover() if session_id == "*"
                                    else self._retry_control_recovery(session_id, sends=sends))
                        workers[session_id] = asyncio.create_task(recovery)
                await asyncio.sleep(1.0)
                # Discover runtime failures even if older sessions stay busy.
                pending = self.starling.pending_send_recovery if sends else self.starling.pending_control_recovery
        finally:
            for task in workers.values():
                task.cancel()
            await asyncio.gather(*workers.values(), return_exceptions=True)

    async def _retry_control_recovery(self, session_id: str, *, sends: bool = False) -> None:
        recover = self.starling.recover_sends if sends else self.starling.recover_control_sends
        while True:
            await asyncio.sleep(1.0)
            try:
                if not await recover(session_id):
                    return
            except Exception:
                logger.warning("Control recovery deferred for %s", session_id, exc_info=True)

    async def check_lost_messages(self, bot: Any) -> None:
        # Independent of delivery polling: busy sessions and muted mirroring
        # must not delay an owner loss warning. Only one group per 30 seconds.
        async with self.lost_message_lock:
            ledger = self.message_ledger
            if ledger.clock() < self.lost_message_retry_at:
                return
            await ledger.run(ledger.recover)
            gap = await ledger.run(ledger.next_notice)
            if gap is None:
                return
            def revalidate():
                nonlocal gap
                gap = ledger.next_notice()
                return gap is not None

            async def send_notice():
                return await bot.send_message(chat_id=ledger.owner_id, text=loss_notice(gap))

            try:
                sent = await self.outbound.guarded_call(send_notice, endpoint="sendMessage",
                    data={"chat_id": ledger.owner_id}, guard=revalidate)
                if sent is None:
                    return
            except RetryAfter as exc:
                delay = exc.retry_after
                seconds = delay.total_seconds() if isinstance(delay, timedelta) else float(delay)
                self.lost_message_retry_at = ledger.clock() + max(1.0, seconds)
                logger.warning("Lost-message notice deferred by Telegram")
                return
            except (BadRequest, Forbidden, InvalidToken):
                self.lost_message_retry_at = ledger.clock() + 30
                logger.error("Lost-message notice rejected by Telegram")
                return
            except (NetworkError, TelegramError):
                # Telegram may have accepted the notice. Do not replay an
                # uncertain send; this matches the bridge's delivery policy.
                await ledger.run(ledger.mark_announced, gap)
                logger.error("Lost-message notice outcome unknown for %s-%s", gap.first_id, gap.last_id)
                return
            await ledger.run(ledger.mark_announced, gap)

    async def _watch_lost_messages(self, bot: Any) -> None:
        while True:
            try:
                await self.check_lost_messages(bot)
            except Exception as exc:
                # Keep the observer alive without leaking text or credentials.
                logger.error("Lost-message detector failed: %s", type(exc).__name__)
            await asyncio.sleep(1.0)

    async def start_background(self, bot: Any) -> None:
        """Start the observers and recovery shared by polling and the stand."""
        await self.topics.refresh(bot)
        self.lost_message_task = asyncio.create_task(self._watch_lost_messages(bot))
        await self._delete_expired_messages(bot)
        # Before any recovery cards, including stopped and resumed sessions.
        for session_id in self.state.queued_attachment_sessions(startup=True):
            await self._adopt_late_acknowledgments(None, session_id)
        await self._sync_delivery_signals(bot)
        # One bounded scan; busy sessions stay gated in StarlingClient while
        # independent retries run alongside polling.
        try:
            pending = set(await self.starling.recover_control_sends() or ())
        except Exception:
            logger.warning("Startup control recovery deferred", exc_info=True)
            pending = None
        self.control_recovery_task = asyncio.create_task(self._maintain_control_recovery(pending))
        try:
            send_pending = set(await self.starling.recover_sends() or ())
        except Exception:
            logger.warning("Startup send recovery deferred", exc_info=True)
            send_pending = None
        self.send_recovery_task = asyncio.create_task(
            self._maintain_control_recovery(send_pending, sends=True))

    async def stop_background(self) -> None:
        """Stop background producers before their clients and state are closed."""
        for name in ("lost_message_task", "control_recovery_task", "send_recovery_task"):
            task = getattr(self, name)
            if task is not None:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                setattr(self, name, None)
        await self._stop_attachment_tasks()
        await self.starling.close()
        if self.registry_refresh_task is not None:
            self.registry_refresh_task.cancel()
            await asyncio.gather(self.registry_refresh_task, return_exceptions=True)
        if self.rich_send_client is not None:
            await self.rich_send_client.aclose()
            self.rich_send_client = None

    def build_application(self) -> Application:
        async def post_init(app: Application) -> None:
            await self.start_background(app.bot)
            # Owner usage 03.08-06.12 (5607 messages): these seven carried almost
            # all command traffic; the rest stay callable and listed in /help.
            commands = [
                BotCommand("cap", tr("command.capture")),
                BotCommand("x", tr("command.x")),
                BotCommand("btw", tr("command.btw")),
                BotCommand("resume", tr("command.resume")),
                BotCommand("new", tr("command.new")),
                BotCommand("model", tr("command.model")),
                BotCommand("compact", tr("command.compact")),
                BotCommand("stop", tr("command.stop")),
                BotCommand("settings", tr("bridge.settings.title")),
                BotCommand("help", tr("command.help")),
            ]
            await app.bot.set_my_commands(commands)
            # A historical chat-specific scope can shadow the default menu and
            # keep removed commands visible forever.  Overwrite the
            # owner's exact private-chat scope on every clean start.
            await app.bot.set_my_commands(
                commands,
                scope=BotCommandScopeChat(chat_id=self.config.allowed_user_id),
            )
            await app.bot.set_my_commands(
                commands,
                scope=BotCommandScopeChat(chat_id=self.config.allowed_user_id),
                language_code="ru",
            )
            if (
                (self.config.data_dir / "paired").is_file()
                and self.state.owner_chat() is not None
                and not self.muted()
            ):
                self.activate_hooks()
            app.update_queue.resume_notices()
            app.update_queue.resume_retries(app.bot)
            self.watch_task = asyncio.create_task(self.watch(app))

        async def post_shutdown(app: Application) -> None:
            await app.update_queue.close()
            if self.watch_task is not None:
                self.watch_task.cancel()
                await asyncio.gather(self.watch_task, return_exceptions=True)
            await self.stop_background()
            await self.message_ledger.run(self.message_ledger.close)
            self.state.close()

        async def notify_quarantine(update_id: int) -> None:
            await application.bot.send_message(
                chat_id=self.state.owner_chat() or self.config.allowed_user_id,
                text=self._quarantine_text(update_id, AdmissionJournal(self.state).record(update_id)),
            )

        builder = (
            ApplicationBuilder()
            .rate_limiter(self.outbound)
            .get_updates_request(ObservedUpdatesRequest(self.message_ledger))
            .update_queue(AdmissionQueue(lambda update: not self.allowed(update)
                                        or self.state.update_processed(update.update_id),
                                        journal=AdmissionJournal(self.state), notify=notify_quarantine))
            .token(self.config.telegram_bot_token)
            .post_init(post_init)
            .post_shutdown(post_shutdown)
        )
        if self.config.telegram_api_base:
            origin = self.config.telegram_api_base.rstrip("/")
            builder = builder.base_url(f"{origin}/bot").base_file_url(
                f"{origin}/file/bot"
            )
        application = builder.build()
        application.add_handler(TypeHandler(Update, self.guard), group=-1)
        application.add_handler(MessageReactionHandler(self.on_reaction))
        # Ловим то, что не подошло ни одному обработчику: пусть отвечает, а не
        # исчезает молча. Отдельная группа, поэтому обычные пути не задеты.
        application.add_handler(
            MessageHandler(
                ~(
                    filters.TEXT
                    | filters.COMMAND
                    | filters.VOICE
                    | filters.AUDIO
                    | filters.PHOTO
                    | filters.VIDEO
                    | filters.ANIMATION
                    | filters.VIDEO_NOTE
                    | filters.Document.ALL
                    | filters.StatusUpdate.ALL
                    | filters.Sticker.ALL
                    | filters.Dice.ALL
                ),
                self.unreadable,
            ),
            group=1,
        )
        application.add_handler(CommandHandler("start", self.start))
        application.add_handler(CommandHandler("off", self.off))
        application.add_handler(CommandHandler("on", self.on))
        application.add_handler(CommandHandler("sessions", self.sessions))
        application.add_handler(CommandHandler("projects", self.projects))
        application.add_handler(CommandHandler("new", self.new))
        application.add_handler(CommandHandler("resume", self.resume))
        application.add_handler(CommandHandler("stop", self.stop))
        application.add_handler(CommandHandler("rename", self.rename))
        application.add_handler(CommandHandler("cancel", self.cancel))
        application.add_handler(CommandHandler("status", self.status))
        application.add_handler(CommandHandler("recovery", self.display_recovery))
        application.add_handler(CommandHandler("settings", self.settings))
        application.add_handler(CommandHandler("v", self.work_view))
        application.add_handler(CommandHandler("context", self.context_info))
        application.add_handler(CommandHandler("history", self.history))
        application.add_handler(CommandHandler("model", self.model))
        application.add_handler(CommandHandler("effort", self.effort))
        application.add_handler(CommandHandler("compact", self.compact))
        application.add_handler(CommandHandler("health", self.health))
        application.add_handler(CommandHandler("help", self.help))
        application.add_handler(CommandHandler(["x", "esc", "interrupt"], self.interrupt))
        application.add_handler(CommandHandler(["cap", "capture"], self.capture))
        application.add_handler(CommandHandler("keys", self.keys))
        application.add_handler(CommandHandler("btw", self.btw))
        application.add_handler(CommandHandler("file", self.file))
        application.add_handler(CommandHandler("inbox", self.inbox))
        application.add_handler(CommandHandler("queue", self.queue))
        application.add_handler(CallbackQueryHandler(self.callback))
        application.add_handler(MessageHandler(filters.VOICE, self.voice))
        application.add_handler(
            MessageHandler(
                filters.AUDIO
                | filters.PHOTO
                | filters.VIDEO
                | filters.ANIMATION
                | filters.VIDEO_NOTE
                | filters.Document.ALL,
                self.attachment,
            )
        )
        application.add_handler(
            MessageHandler(filters.TEXT & ~filters.COMMAND, self.text)
        )
        application.add_handler(TypeHandler(Update, self.finalize_update), group=2)
        application.add_error_handler(self.error_handler)

        return application

    def _rich_client(self) -> Any:
        if self.rich_send_client is None:
            import httpx
            self.rich_send_client = httpx.AsyncClient(timeout=30.0)
        return self.rich_send_client

    async def _save_telegram_file(self, bot: Any, file_id: str, dest: Path) -> None:
        """Copy or stream a Telegram file without loading it entirely into RAM.

        Local Bot API ``--local`` returns an absolute path inside the API
        process. That path is not readable by the service account (Docker / root
        dir), so PTB ``download_to_drive`` would try ``shutil.copyfile`` and
        fail. Fetch via loopback HTTP and stream to disk instead.
        """
        local: Path | None = None
        telegram_file: Any = None
        for attempt in range(8):
            try:
                telegram_file = await bot.get_file(file_id)
            except BadRequest:
                raise
            except RetryAfter:
                # The durable attachment stage schedules this deadline; do not
                # hammer getFile inside the short local-copy retry loop.
                raise
            except TelegramError:
                await asyncio.sleep(0.25 * (attempt + 1))
                continue
            source = str(getattr(telegram_file, "file_path", "") or "")
            local = Path(source) if source else None
            if local is not None and local.is_file():
                try:
                    expected = getattr(telegram_file, "file_size", None)
                    await asyncio.to_thread(
                        _copy_local_telegram_file, local, dest, expected
                    )
                    return
                except OSError as exc:
                    if (exc.errno in {errno.EFBIG, errno.ENAMETOOLONG, errno.EINVAL,
                                      errno.EACCES, errno.EPERM, errno.ENOTDIR, errno.EISDIR}
                            and exc.filename in {str(dest), str(dest.with_name(dest.name + ".part"))}):
                        raise
                    dest.unlink(missing_ok=True)
                    logger.warning(
                        "Local Bot API copy failed (%s) attempt=%s",
                        type(exc).__name__,
                        attempt + 1,
                    )
            elif not self.config.telegram_api_base:
                await telegram_file.download_to_drive(custom_path=dest)
                return
            # An inaccessible --local path is normally in another namespace;
            # waiting cannot make it readable. Try the HTTP endpoint immediately.
            break
        origin = self.config.telegram_api_base
        source = str(getattr(telegram_file, "file_path", "") or "") if telegram_file else ""
        if origin and source.startswith(("http://", "https://")):
            url = source
        elif origin and source:
            url = (
                f"{origin.rstrip('/')}/file/bot"
                f"{self.config.telegram_bot_token}/{source.lstrip('/')}"
            )
        else:
            dest.unlink(missing_ok=True)
            raise TelegramError(tr("telegram.file_unavailable")) from None
        try:
            await _stream_http_file(url, dest)
        except Exception as exc:
            if isinstance(exc, OSError) and exc.errno in {
                errno.EFBIG, errno.ENAMETOOLONG, errno.EINVAL,
                errno.EACCES, errno.EPERM, errno.ENOTDIR, errno.EISDIR,
            }:
                raise
            dest.unlink(missing_ok=True)
            # Some local API servers announce a file shortly before its atomic
            # rename. HTTP has already been attempted; allow two short local
            # recovery probes without delaying the normal HTTP success path.
            for _ in range(2):
                await asyncio.sleep(0.05)
                retry_file = await bot.get_file(file_id)
                retry_source = str(getattr(retry_file, "file_path", "") or "")
                retry_path = Path(retry_source) if retry_source else None
                if retry_path is not None and retry_path.is_file():
                    await asyncio.to_thread(
                        _copy_local_telegram_file, retry_path, dest,
                        getattr(retry_file, "file_size", None),
                    )
                    return
            logger.warning(
                "Local Bot API file fetch failed (%s); path_exists=%s",
                type(exc).__name__,
                bool(local is not None and local.is_file()),
            )
            raise TelegramError(tr("telegram.file_unavailable")) from None


def _attachment_basename(original_name: str, *, prefix: str = "") -> str:
    """NAME_MAX includes our prefix and the downloader's temporary suffix."""
    name = re.sub(r"[^\w.() -]+", "_", Path(original_name).name).strip(". ") or "attachment.bin"
    budget = 255 - len(prefix.encode("utf-8")) - len(".part")
    suffix = Path(name).suffix
    if len(suffix.encode("utf-8")) > min(32, budget // 2):
        suffix = ""
    stem = name[:-len(suffix)] if suffix else name
    stem = stem.encode("utf-8")[:budget - len(suffix.encode("utf-8"))].decode("utf-8", errors="ignore")
    return prefix + stem + suffix


def _media_label(media: Any, original_name: str) -> str:
    name = re.sub(r"[\x00-\x1f]+", "", Path(original_name).name).strip()[:64] or tr("media.default_name")
    bits = [name]
    duration = getattr(media, "duration", None)
    if isinstance(duration, (int, float)) and duration > 0:
        bits.append(tr("media.seconds", seconds=int(duration)))
    size = getattr(media, "file_size", None)
    if isinstance(size, int) and size > 0:
        if size >= 1024 * 1024:
            bits.append(tr("media.mib", size=size // (1024 * 1024)))
        else:
            bits.append(tr("media.kib", size=max(1, size // 1024)))
    return " · ".join(bits)


def _user_reply(message: Any) -> Any:
    """Telegram may attach the topic creation message to an ordinary prompt."""
    reply = getattr(message, "reply_to_message", None)
    if reply is None or getattr(reply, "forum_topic_created", None) is not None:
        return None
    thread_id = getattr(message, "message_thread_id", None)
    if thread_id is not None and getattr(reply, "message_id", None) == thread_id:
        return None
    return reply


def _incoming_media(message: Any) -> tuple[Any, str] | None:
    document = getattr(message, "document", None)
    if document is not None:
        return document, document.file_name or "document.bin"
    audio = getattr(message, "audio", None)
    if audio is not None:
        # Telegram files m4a/mp3 recordings as audio even when attached as a
        # file; keep the original name, or a typed one when it has none.
        declared = str(getattr(audio, "mime_type", "") or "").lower()
        suffix = next((name for name, kind in AUDIO_TYPES.items() if kind == declared), ".audio")
        return audio, getattr(audio, "file_name", None) or f"audio{suffix}"
    video = getattr(message, "video", None)
    if video is not None:
        return video, getattr(video, "file_name", None) or "video.mp4"
    animation = getattr(message, "animation", None)
    if animation is not None:
        return animation, getattr(animation, "file_name", None) or "animation.mp4"
    video_note = getattr(message, "video_note", None)
    if video_note is not None:
        return video_note, "video_note.mp4"
    photos = getattr(message, "photo", None) or []
    if photos:
        return photos[-1], "image.jpg"
    return None


TELEGRAM_API_DIR = Path(os.environ.get("TELEGRAM_API_DIR") or "/var/lib/telegram-bot-api")


def _telegram_download_progress(storage: Path, token: str) -> int | None:
    """Bytes the local Bot API has received of a file it is still fetching.

    A large file reaches the local server minutes after the owner sent it;
    until then getFile fails. Its partial copy grows in <token>/temp.
    """
    newest: tuple[float, int] | None = None
    now = time.time()
    try:
        with os.scandir(storage / token / "temp") as entries:
            for entry in entries:
                info = entry.stat(follow_symlinks=False)
                if entry.is_file(follow_symlinks=False) and now - info.st_mtime < 30:
                    if newest is None or info.st_mtime > newest[0]:
                        newest = (info.st_mtime, info.st_size)
    except OSError:
        return None
    return newest[1] if newest else None


def _safe_telegram_file_error(exc: TelegramError) -> str:
    text = str(exc).lower()
    if "too big" in text or "too large" in text or "file is too big" in text:
        return tr("telegram.file_limit")
    return tr("telegram.file_unavailable")


def _copy_local_telegram_file(
    source: Path, dest: Path, expected_size: int | None
) -> None:
    temporary = dest.with_name(dest.name + ".part")
    try:
        shutil.copyfile(source, temporary)
        copied = temporary.stat().st_size
        if expected_size is not None and copied != expected_size:
            raise OSError("incomplete local copy")
        temporary.replace(dest)
    except Exception:
        temporary.unlink(missing_ok=True)
        raise


def upload_timeout(path: Path) -> float:
    """Seconds to wait for an upload: one minute plus ten per megabyte, at most 30 min."""
    try:
        size = path.stat().st_size
    except OSError:
        size = 0
    return min(1800.0, 60.0 + 10.0 * size / 1_000_000)


CLOUD_BOT_API_ORIGIN = "https://api.telegram.org"


class _CloudRichUnavailable(Exception):
    """The request never reached Telegram; plain local sendMessage is safe."""


def _redact_secrets(text: str, token: str) -> str:
    if token:
        text = text.replace(token, "<token>")
    return re.sub(r"/var/lib/telegram-bot-api/\S+", "<local-api-file>", text)


def _unknown_delivery_text(payload: dict) -> str:
    """Name the message the owner is asked about: its first words or file name."""
    part = next(iter((payload or {}).get("parts") or []), {}) or {}
    if part.get("kind") == "file":
        what = tr("delivery.file_reference", name=part.get('filename') or Path(str(part.get('path') or '')).name)
    else:
        words = " ".join(redact(str(part.get("text") or "")).replace("#", " ").split())
        what = tr("delivery.preview_short", words=words[:70]) if len(words) > 70 else tr("delivery.preview", words=words)
    return tr("delivery.unknown", what=what)


_RICH_CODE_RE = re.compile(r"(```.*?```|`[^`\n]*`)", re.S)
_RICH_LINK_RE = re.compile(r"(!?)\[([^\]\n]*)\]\(([^)\s]*)(?:\s+\"[^\"]*\")?\)")
_RICH_URL_SCHEMES = ("http://", "https://", "tg://", "mailto:")


def _rich_safe_markdown(markdown: str) -> str:
    """Unwrap links Telegram cannot open (local paths, relative targets).

    One such link, e.g. ``![cover](/tmp/x.jpg)``, made Telegram reject the
    whole rich message and the owner saw raw markup. Code is left untouched.
    """
    def unwrap(match: re.Match) -> str:
        bang, label, target = match.groups()
        if target.lower().startswith(_RICH_URL_SCHEMES):
            return match.group(0)
        label = label.strip() or target
        return f"🖼 {label}" if bang else label

    pieces = _RICH_CODE_RE.split(markdown)
    return "".join(piece if index % 2 else _RICH_LINK_RE.sub(unwrap, piece)
                   for index, piece in enumerate(pieces))


async def _cloud_send_rich_message(
    token: str, chat_id: int, markdown: str, *, client: Any = None, message_thread_id: int | None = None,
) -> int | None:
    """sendRichMessage via official Bot API. Local servers do not implement it.

    Returns message_id, or None when Telegram likely accepted the message but
    did not return an id. None must not fallback to plain text (duplicate).
    """
    import httpx

    url = f"{CLOUD_BOT_API_ORIGIN}/bot{token}/sendRichMessage"
    try:
        data = {"chat_id": chat_id, "rich_message": {"markdown": markdown}}
        if message_thread_id is not None:
            data["message_thread_id"] = message_thread_id
        if client is None:
            # Standalone callers keep an explicit, bounded lifecycle. Bridge
            # deliveries pass the shared client closed by post_shutdown.
            async with httpx.AsyncClient(timeout=30.0) as owned_client:
                response = await owned_client.post(url, json=data)
        else:
            response = await client.post(url, json=data)
    except httpx.ConnectError as exc:
        raise _CloudRichUnavailable("cloud sendRichMessage unreachable") from exc
    except httpx.ConnectTimeout as exc:
        raise _CloudRichUnavailable("cloud sendRichMessage connect timeout") from exc
    except httpx.TimeoutException as exc:
        raise TimedOut("cloud sendRichMessage timed out") from exc
    except httpx.HTTPError as exc:
        raise NetworkError("cloud sendRichMessage network error") from exc
    try:
        payload = response.json()
    except ValueError as exc:
        raise NetworkError("cloud sendRichMessage returned non-JSON") from exc
    if not isinstance(payload, dict):
        raise NetworkError("cloud sendRichMessage returned a malformed body")
    if response.status_code == 200 and payload.get("ok"):
        result = payload.get("result") or {}
        message_id = result.get("message_id") if isinstance(result, dict) else None
        if message_id is None:
            return None
        message_id = MessageLedger._positive_id(message_id)
        if message_id is None:
            raise NetworkError("cloud sendRichMessage returned invalid receipt")
        return message_id
    description = str(payload.get("description") or "")
    code = payload.get("error_code")
    if response.status_code == 429 or code == 429:
        parameters = payload.get("parameters")
        retry_after = parameters.get("retry_after") if isinstance(parameters, dict) else None
        if (isinstance(retry_after, (int, float)) and not isinstance(retry_after, bool)
                and math.isfinite(retry_after) and retry_after >= 0):
            raise RetryAfter(retry_after)
    lowered = description.lower()
    if code == 400 or "can't parse" in lowered or "bad request" in lowered:
        raise BadRequest(description or "rich markup rejected")
    if code == 404 or "method not found" in lowered:
        raise InvalidToken(description or "method not found")
    raise TelegramError(
        _redact_secrets(description or f"HTTP {response.status_code}", token)
    )


class _SecretLogFilter(logging.Filter):
    def __init__(self, token: str) -> None:
        super().__init__()
        self._token = token

    def filter(self, record: logging.LogRecord) -> bool:
        rendered = record.getMessage()
        redacted = _redact_secrets(rendered, self._token)
        if redacted != rendered:
            record.msg = redacted
            record.args = ()
        return True


class _SecretLogFormatter(logging.Formatter):
    """Redact the complete rendered record, including chained exceptions."""

    def __init__(self, formatter: logging.Formatter, token: str) -> None:
        super().__init__()
        self._formatter = formatter
        self._token = token

    def format(self, record: logging.LogRecord) -> str:
        return _redact_secrets(self._formatter.format(record), self._token)


def _install_secret_log_redaction(token: str) -> None:
    root = logging.getLogger()
    if not root.handlers:
        logging.basicConfig()
    # Filters on a logger do not see propagated child records. Apply at every
    # configured output handler, and redact after traceback formatting as well.
    loggers = [root, *(value for value in logging.Logger.manager.loggerDict.values()
                       if isinstance(value, logging.Logger))]
    handlers = {handler for item in loggers for handler in item.handlers}
    for handler in handlers:
        handler.addFilter(_SecretLogFilter(token))
        handler.setFormatter(_SecretLogFormatter(handler.formatter or logging.Formatter(), token))


async def _stream_http_file(url: str, dest: Path) -> None:
    import httpx

    timeout = httpx.Timeout(connect=30.0, read=1800.0, write=30.0, pool=30.0)
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=False) as client:
        async with client.stream("GET", url) as response:
            response.raise_for_status()
            with dest.open("wb") as handle:
                async for chunk in response.aiter_bytes(1024 * 1024):
                    handle.write(chunk)


def split_text(text: str, limit: int = MAX_TELEGRAM_TEXT) -> list[str]:
    if limit < 1:
        raise ValueError("text limit must be positive")
    if not text:
        return [tr("reply.empty")]
    chunks: list[str] = []
    while len(text) > limit:
        cut = text.rfind("\n", 0, limit)
        if cut >= limit // 2:
            cut += 1
        else:
            cut = text.rfind(" ", 0, limit)
            cut = cut + 1 if cut >= limit // 2 else limit
        chunks.append(text[:cut])
        text = text[cut:]
    if text:
        chunks.append(text)
    return chunks


def split_rich_text(text: str, limit: int = 30_000) -> list[str]:
    """Carry fenced-code state between chunks without changing source whitespace."""
    chunks = []
    fence = ""
    marker = ""
    # Reserve room for a reopening fence with its language and a closing fence.
    for raw in split_text(text, limit=max(1, limit - 256)):
        prefix = fence + "\n" if fence else ""
        for line in raw.splitlines():
            match = re.match(r"^ {0,3}(`{3,}|~{3,})(.*)$", line)
            if not match:
                continue
            token = match.group(1)
            if not fence:
                marker = token
                fence = line[:200]
            elif token[0] == marker[0] and len(token) >= len(marker) and not match.group(2).strip():
                fence = marker = ""
        chunks.append(prefix + raw + (("" if raw.endswith("\n") else "\n") + marker if fence else ""))
    return chunks


def run(config: Config) -> None:
    _install_secret_log_redaction(config.telegram_bot_token)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    bridge = Bridge(config)
    application = bridge.build_application()
    # Observe all message-bearing updates, including edits and callbacks.
    # guard admits newly enabled update types for accounting only; they never
    # become extra Claude prompts. Missing rich forwards still need detection.
    application.run_polling(
        allowed_updates=Update.ALL_TYPES,
        drop_pending_updates=False,
    )
