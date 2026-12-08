"""Private forum topics. SQLite owns intents; Telegram owns thread identifiers."""
from __future__ import annotations

import asyncio
import logging
import time
import weakref

from telegram.error import BadRequest, Forbidden, RetryAfter

from .i18n import tr
from .state import StateStore


log = logging.getLogger(__name__)


def _topic_error(error):
    return str(error).casefold().replace("_", " ")


def is_topic_rejection(error):
    """Telegram explicitly refused the target thread; retrying elsewhere is safe."""
    return isinstance(error, (BadRequest, Forbidden)) and any(
        reason in _topic_error(error) for reason in
        ("thread not found", "topic not found", "topic deleted", "topic closed",
         "topic was closed", "topic is closed", "topic was deleted")
    )


class TopicManager:
    def __init__(self, state: StateStore, reserve=None, *, record_message=None) -> None:
        self.state = state
        self._reserve = reserve
        self._record_message = record_message
        self.enabled = False
        self.sidebar = False
        self.username = ""
        self._next_probe = 0.0
        self._probe_lock = asyncio.Lock()
        # Hold a lock only while callers own it or are waiting to acquire it.
        self._locks = weakref.WeakValueDictionary()

    async def refresh(self, bot) -> None:
        async with self._probe_lock:
            if time.monotonic() < self._next_probe:
                return
            self._next_probe = time.monotonic() + 600
            try:
                me = await bot.get_me()
                flag = getattr(me, "has_topics_enabled", None)
                if flag is None:
                    flag = (getattr(me, "api_kwargs", {}) or {}).get("has_topics_enabled")
                if isinstance(flag, bool):
                    self.enabled = flag
                sidebar = getattr(me, "has_topic_sidebar", None)
                if sidebar is None:
                    sidebar = (getattr(me, "api_kwargs", {}) or {}).get("has_topic_sidebar")
                if isinstance(sidebar, bool):
                    self.sidebar = sidebar
                self.username = getattr(me, "username", "") or ""
            except Exception as exc:
                log.warning("Cannot check private forum capability: %s", type(exc).__name__)

    async def cloud_settings(self, request, changes=None) -> None:
        async with self._probe_lock:
            if changes is not None:
                if await request("setMySettings", changes) is not True:
                    raise ValueError("Telegram rejected settings")
                self.enabled = changes.get("has_topics_enabled", self.enabled)
                self.sidebar = changes.get("has_topic_sidebar", self.sidebar)
                self._next_probe = 0.0
            try:
                me = await request("getMe", {})
                if not isinstance(me, dict) or not me.get("id"):
                    raise ValueError("Missing bot identity")
            except Exception:
                if changes is None:
                    raise
                # The write succeeded. Let the next capability probe confirm it.
                return
            self.enabled = me.get("has_topics_enabled") is True
            self.sidebar = me.get("has_topic_sidebar") is True
            self.username = me.get("username") or ""
            self._next_probe = time.monotonic() + 600

    def _lock(self, chat_id, session_id):
        return self._locks.setdefault((chat_id, session_id), asyncio.Lock())

    async def _slot(self, bot, session_id):
        return self._reserve is None or await self._reserve(bot, session_id=session_id)

    def _name(self, session_id, title):
        return (self.state.session_title(session_id, title).strip() or session_id)[:128]

    def lookup(self, chat_id, thread_id):
        if thread_id:
            return self.state.topic_by_thread(chat_id, thread_id)
        return None

    def link(self, chat_id, session_id):
        row = self.state.topic(chat_id, session_id) if self.enabled and self.username else None
        if row and row["status"] in {"open", "closing", "closed"}:
            return f"https://t.me/{self.username}/{row['thread_id']}"
        return None

    def observe_created(self, chat_id, thread_id, name, created=None):
        if thread_id and name:
            self.state.recover_topic(chat_id, thread_id, name, created)

    def send_failed(self, chat_id, thread_id, error):
        if not is_topic_rejection(error):
            return
        key = _topic_error(error)
        if "not found" in key or "deleted" in key:
            row = self.state.topic_by_thread(chat_id, thread_id)
            if row:
                self.state.set_topic_status(row["attempt_id"], row["status"], "deleted")

    async def thread_for(self, bot, chat_id, session_id, title=None):
        if not self.enabled or not chat_id or not session_id:
            return None
        async with self._lock(chat_id, session_id):
            row = self.state.topic(chat_id, session_id)
            name = self._name(session_id, title)
            if row and row["status"] == "open":
                if not await self._rename(bot, row, name):
                    return None
                return row["thread_id"]
            if not self.state.can_begin_topic(chat_id, session_id, time.time()):
                return None
            if not await self._slot(bot, session_id):
                return None
            if row and row["status"] == "pending":
                name = row["name"]
            attempt = self.state.begin_topic(chat_id, session_id, name, time.time())
            if attempt is None:
                current = self.state.topic(chat_id, session_id)
                return current["thread_id"] if current and current["status"] == "open" else None
            try:
                result = await bot.create_forum_topic(chat_id=chat_id, name=name)
                thread_id = int(result.message_thread_id)
                if thread_id <= 0:
                    raise ValueError("invalid thread ID")
            except (BadRequest, Forbidden, RetryAfter) as exc:
                if not row or row["status"] != "pending":
                    self.state.set_topic_status(attempt, "pending", "rejected")
                log.warning("Telegram rejected topic creation: %s", type(exc).__name__)
                return None
            except Exception as exc:
                # A timeout or lost response can mean the topic already exists.
                # A creation service message can resolve this same journal entry.
                log.warning("Topic creation outcome pending: %s", type(exc).__name__)
                return None
            return self.state.finish_topic(attempt, thread_id)

    async def _rename(self, bot, row, name):
        if row["name"] == name or not self.state.begin_topic_rename(row["attempt_id"], time.time()):
            return True
        try:
            await bot.edit_forum_topic(chat_id=row["chat_id"], message_thread_id=row["thread_id"], name=name)
        except Exception as exc:
            if not (isinstance(exc, BadRequest) and "topic not modified" in _topic_error(exc)):
                self.send_failed(row["chat_id"], row["thread_id"], exc)
                log.warning("Topic rename deferred: %s", type(exc).__name__)
                return not is_topic_rejection(exc)
        self.state.save_topic_name(row["attempt_id"], name)
        return True

    async def sync(self, bot, chat_id, session_id, *, active, title=None, silent=False):
        """Lifecycle observations never allocate a topic."""
        if not self.enabled or (active is not True and active is not False):
            return
        async with self._lock(chat_id, session_id):
            row = self.state.topic(chat_id, session_id)
            if not row or row["status"] not in {"open", "closing", "closed"}:
                return
            kwargs = dict(chat_id=chat_id, message_thread_id=row["thread_id"])
            attempt, status = row["attempt_id"], row["status"]
            if active and status == "open":
                await self._rename(bot, row, self._name(session_id, title))
                return
            if not active and status == "closed":
                return
            if not active and status == "open":
                if not silent and not await self._slot(bot, session_id):
                    return
                if not self.state.set_topic_status(attempt, "open", "closing"):
                    return
                if not silent:
                    # Claim before sending so a lost acknowledgement can't
                    # announce the same stop again on a later poll or restart.
                    thread_id = row["thread_id"]
                    try:
                        sent = await bot.send_message(**kwargs, text=tr("topic_finished_notice"))
                    except Exception as exc:
                        if not is_topic_rejection(exc):
                            raise
                        if not await self._slot(bot, session_id):
                            self.state.set_topic_status(attempt, "closing", "open")
                            return
                        self.send_failed(chat_id, row["thread_id"], exc)
                        thread_id = None
                        sent = await bot.send_message(chat_id=chat_id, text=tr("session_claude_heading",
                            title=row["name"], message=tr("topic_finished_notice")))
                    if self._record_message is not None:
                        self._record_message(session_id, sent, thread_id=thread_id)
            if not await self._slot(bot, session_id):
                return
            try:
                if active:
                    await self._change_forum_state(bot.reopen_forum_topic, kwargs, "already open")
                    self.state.set_topic_status(attempt, status, "open")
                    await self._rename(bot, row, self._name(session_id, title))
                else:
                    await self._change_forum_state(bot.close_forum_topic, kwargs, "already closed")
                    self.state.set_topic_status(attempt, "closing", "closed")
            except Exception as exc:
                self.send_failed(chat_id, row["thread_id"], exc)
                log.warning("Topic lifecycle update deferred: %s", type(exc).__name__)

    @staticmethod
    async def _change_forum_state(method, kwargs, already):
        try:
            await method(**kwargs)
        except BadRequest as exc:
            key = str(exc).lower().replace("_", " ")
            # Some Bot API versions allow private topic creation/editing but
            # restrict close/reopen to supergroups. Keep the private topic
            # routable on resume and enforce its stopped state on ingress.
            if ("chat is not a supergroup" in key or "chat type invalid" in key
                    or "only for supergroup" in key):
                return
            if "topic not modified" not in key and already not in key:
                raise
