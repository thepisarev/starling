"""What Claude Code itself reports about a session, and what the owner sees of it.

The mod inside Claude Code publishes facts: idle, busy or waiting, for what, and
who opened the dialog. Where they exist, no screen is read to guess them:

* a menu the person opened (/resume, /btw, /config) is not Claude asking;
* a card goes when its request is settled, wherever it was settled;
* "stop" is reported only after the turn has ended.
"""

from __future__ import annotations

import asyncio
import json
import logging
import secrets
import time
from datetime import datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import TelegramError

from .i18n import tr
from .starling import StarlingError
from .link import Link, LinkLost

logger = logging.getLogger(__name__)

ASIDE_SECONDS = 180.0
ASIDE_LIMIT = 4000
STOP_SECONDS = 5.0
SETTLED_AFTER = 2.0
LIMIT_BANDS = (80, 95)
LIMIT_KINDS = ("five_hour", "seven_day")
OPEN_CARD = "open_card:"


def process_start(pid: int) -> str:
    """The start time that tells a live process from a later one with its number."""
    try:
        return Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace").rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return ""


def limit_band(percent: float) -> int:
    return max((band for band in LIMIT_BANDS if percent >= band), default=0)


class LiveState:
    """Part of Bridge; keeps nothing of its own outside the settings table."""

    def session_link(self, session_id: str) -> Link | None:
        root = getattr(self, "starling_state_root", None)
        return Link.open(root, session_id) if root is not None and session_id else None

    def _current_conversation(self, session_id: str) -> str:
        link = self.session_link(session_id)
        return link.conversation if link else ""

    # --- menus the person opened in the terminal

    async def _watch_own_menu(self, application: Any, session_id: str, link: Link | None, title: str) -> bool:
        """True: the screen shows the person's own menu, there is nothing to answer."""
        alert_key = f"tui_alert:{session_id}"
        alert = self.state.get_setting(alert_key) or ""
        if link is None or not link.own_menu:
            if alert.startswith("menu:"):
                self._clear_waiting_dialog(session_id)
                self._wake_composer(application, session_id)
            return False
        if alert and not alert.startswith("menu:"):
            self._clear_waiting_dialog(session_id)
            alert = ""
        # Only a message that cannot get past the menu makes it the owner's concern.
        head = self.state.attachment_queue_head(session_id)
        held = head and head["status"] in {"pending", "blocked"} and time.time() - head["created_at"] > 3
        token = f"menu:{link.state.get('askedAt')}"
        chat_id = self.state.owner_chat()
        if not held or alert == token or chat_id is None:
            return True
        self._invalidate_waiting_card(session_id)
        action = self.state.create_action(
            "menu_close", {"session_id": session_id, "asked_at": link.state.get("askedAt")},
            ttl=24 * 3600, group_id=self._waiting_action_group(session_id))
        keyboard = InlineKeyboardMarkup([[
            InlineKeyboardButton(tr("tui.menu.close"), callback_data=f"action:{action}",
                                 **self._button_style(session_id, "success")),
            self._waiting_capture_button(session_id)]])
        try:
            sent = await self._send_background_message(
                application.bot, _session_id=session_id, chat_id=chat_id,
                text=tr("tui.menu.card", title=title), reply_markup=keyboard)
        except TelegramError as exc:
            self._defer_tui_alert(session_id, exc)
            return True
        self.state.remember_route(sent.message_id, session_id)
        self.state.set_setting(f"waiting_card_message:{session_id}", f"{chat_id}:{sent.message_id}")
        self.state.set_setting(alert_key, token)
        return True

    def _clear_cards_of_ended_sessions(self, sessions: list[dict[str, Any]]) -> None:
        """Nobody can answer a dialog of a session that has ended."""
        if not self.registry_available or self.registry_suspended:
            return
        live = {str(info.get("id") or "") for info in sessions}
        prefix = "waiting_card_message:"
        for key, address in self.state.settings_with_prefix(prefix):
            if address and key[len(prefix):] not in live:
                self._clear_waiting_dialog(key[len(prefix):])

    async def _close_menu(self, update: Any, payload: dict[str, Any]) -> bool:
        """One press of the button is one Escape. Nested menus report no change of
        state, so a second key could not be told from one into a running turn."""
        session_id = str(payload.get("session_id") or "")
        link = self.session_link(session_id)
        if link is not None and link.own_menu:
            if link.state.get("askedAt") != payload.get("asked_at"):
                await self._reply_ephemeral(update, tr("tui.waiting.stale"), session_id=session_id)
                return True
            try:
                await self.starling.key(session_id, "Escape")
            except StarlingError as exc:
                await self._reply_ephemeral(update, tr("tui.menu.failed", exc=exc), session_id=session_id)
                return False
            if not await self._until(session_id, lambda link: not link.own_menu, 2.0):
                # The next pass offers the button again while a message waits.
                self._clear_waiting_dialog(session_id)
                await self._reply_ephemeral(update, tr("tui.menu.still"), session_id=session_id)
                return True
        self._clear_waiting_dialog(session_id)
        if callable(getattr(update, "get_bot", None)):
            self._wake_composer(SimpleNamespace(bot=update.get_bot()), session_id)
        return True

    async def _until(self, session_id: str, ready: Any, seconds: float) -> bool:
        deadline = time.monotonic() + seconds
        while True:
            link = self.session_link(session_id)
            if link is not None and ready(link):
                return True
            if time.monotonic() >= deadline:
                return False
            await asyncio.sleep(0.1)

    # --- permission and question cards

    def _card_opened(self, event: dict[str, Any], event_id: str, chat_id: int, message_id: int,
                     expires_at: float) -> None:
        self.state.set_setting(OPEN_CARD + event_id, json.dumps({
            "session": str(event.get("_kzc_id") or ""), "name": event.get("hook_event_name"),
            "chat": chat_id, "messages": [message_id], "created": event.get("_created_at"),
            "expires": expires_at, "pid": event.get("_hook_pid"), "start": event.get("_hook_start")}))

    def _card_moved(self, event_id: str, message_id: int) -> None:
        """A later step of the same question is one more message to clear away."""
        raw = self.state.get_setting(OPEN_CARD + event_id)
        if raw:
            card = json.loads(raw)
            if message_id not in card["messages"]:
                card["messages"].append(message_id)
                self.state.set_setting(OPEN_CARD + event_id, json.dumps(card))

    def _card_answered(self, event_id: str) -> None:
        """Answered in Telegram: that path has already dealt with the card."""
        self.state.clear_setting(OPEN_CARD + event_id)

    def _card_outcome(self, event_id: str, card: dict[str, Any], now: float) -> str:
        """"" while the request is open, else settled or timed_out."""
        if card.get("name") == "PermissionDenied":
            return "settled" if now > card["expires"] else ""
        decision = self.config.decisions_dir / f"{event_id}.json"
        try:
            status = json.loads(decision.read_text(encoding="utf-8")).get("status")
        except (OSError, ValueError, AttributeError):
            status = None
        if status == "timed_out":
            return "timed_out"
        # Claude Code ends the hook when the request is cancelled in the terminal.
        if card.get("pid") and process_start(int(card["pid"])) != card.get("start"):
            return "settled"
        if now > card["expires"] + 60:
            return "timed_out"
        # A permission given in the terminal leaves the hook running. For the other
        # requests the end of a wait proves nothing: only their hook does.
        if card.get("name") == "PermissionRequest" and card.get("created"):
            link = self.session_link(card["session"])
            settled = float(((link.state if link else {}).get("settled") or {}).get("permission prompt") or 0) / 1000
            if (link and link.state.get("status") != "waiting" and settled > float(card["created"])
                    and now - settled > SETTLED_AFTER):
                return "settled"
        return ""

    async def _settle_cards(self, bot: Any) -> None:
        for key, raw in self.state.settings_with_prefix(OPEN_CARD):
            event_id, card = key[len(OPEN_CARD):], json.loads(raw)
            outcome = self._card_outcome(event_id, card, time.time())
            if not outcome:
                continue
            self.state.clear_setting(key)
            self.state.invalidate_action_group(f"permission:{event_id}")
            question = self.state.pending_question(event_id)
            if question:
                self.state.invalidate_action_group(str(question.get("_action_group") or ""))
                self.state.clear_pending_question(event_id)
            (self.config.questions_dir / f"{event_id}.json").unlink(missing_ok=True)
            logger.info("Card of %s in %s: %s", card.get("name"), card.get("session"), outcome)
            *earlier, last = card["messages"]
            self._retire_messages(card["chat"], *(card["messages"] if outcome == "settled" else earlier))
            if outcome == "settled":
                continue
            try:
                await bot.edit_message_text(
                    chat_id=card["chat"], message_id=last, reply_markup=None,
                    text=tr("card.timed_out", title=self._session_title(card["session"])))
            except TelegramError:
                logger.debug("Expired card was not edited", exc_info=True)

    # --- stop

    async def _stop_turn(self, session_id: str, press: Any) -> str:
        """Press the key only while something runs; Ctrl+C twice at rest quits Claude Code."""
        link = await asyncio.to_thread(self.session_link, session_id)
        if link is None:
            await press()
            return tr("bridge.control.interrupted")
        if link.state.get("status") == "idle":
            return tr("bridge.control.interrupt_idle")
        await press()
        stopped = await self._until(
            session_id, lambda link: link.state.get("status") != "waiting" and not link.running,
            STOP_SECONDS)
        return tr("bridge.control.interrupted" if stopped else "bridge.control.interrupt_unproven")

    # --- a question aside

    async def btw(self, update: Any, context: Any) -> None:
        if not self.allowed(update):
            return
        parts = str(getattr(update.effective_message, "text", "") or "").split(None, 1)
        question = parts[1].strip() if len(parts) > 1 else " ".join(context.args or [])
        session_id = await self._resolve_target(update)
        if not session_id:
            await self._reply_session(update, session_id, tr("bridge.session.select_first"))
        elif not question or len(question) > ASIDE_LIMIT:
            await self._reply_session(update, session_id, tr("aside.usage", limit=ASIDE_LIMIT))
        else:
            self._background_control(self._ask_aside(update, session_id, question))

    def _main_work(self, session_id: str, link: Link) -> str:
        """The copy does not see the step that is running; the bridge does."""
        if link.state.get("status") == "waiting" and not link.own_menu:
            return tr("aside.now_waiting")
        if not link.running:
            return tr("aside.now_idle")
        turn = self.work_cards.turns.get(session_id)
        running = turn.running[-1] if turn and turn.running else None
        step = (running.label or running.action if running else "") or (turn.step if turn else "")
        return tr("aside.now_step", step=step) if step else tr("aside.now_busy")

    async def _ask_aside(self, update: Any, session_id: str, question: str) -> None:
        link = await asyncio.to_thread(self.session_link, session_id)
        if link is None or not link.can("aside"):
            await self._reply_session(update, session_id, tr("aside.no_link"))
            return
        request_id = secrets.token_hex(32)
        notice = await self._session_reply(update, session_id, tr("aside.thinking"))
        try:
            answer = await asyncio.to_thread(
                link.request, request_id, "aside", text=tr(
                    "aside.prompt", question=question, now=self._main_work(session_id, link)))
            if answer.get("phase") == "started":
                answer = await asyncio.to_thread(link.finish, request_id, ASIDE_SECONDS)
        except (LinkLost, OSError):
            answer = {}
        link.forget(request_id)
        if notice is not None:
            self.state.schedule_message_delete(update.effective_chat.id, notice.message_id, time.time())
        text = str(answer.get("text") or "").strip()
        if answer.get("phase") == "done" and text:
            await self._reply_long(update, session_id, tr(
                "aside.answer", text=self._without_secrets(text),
                now=self._main_work(session_id, self.session_link(session_id) or link)))
        else:
            reason = str(answer.get("reason") or "")
            logger.warning("Aside in %s: %s %s", session_id, answer.get("phase") or "no answer", reason[:200])
            if reason == "empty":
                await self._reply_session(update, session_id, tr("aside.empty"))
                return
            await self._reply_session(update, session_id, tr(
                "aside.failed", reason=self._without_secrets((reason or tr("aside.silent"))[:300])))

    # --- account limits

    async def _watch_limits(self, application: Any, sessions: list[dict[str, Any]]) -> None:
        """One warning per limit window; every session reports the same account."""
        chat_id = self.state.owner_chat()
        if chat_id is None:
            return
        found: dict[str, tuple[float, float]] = {}
        for info in sessions:
            link = self.session_link(str(info.get("id") or ""))
            for row in (link.state.get("limits") if link else None) or []:
                try:
                    resets = datetime.fromisoformat(str(row["resetsAt"]).replace("Z", "+00:00")).timestamp()
                    percent, kind = float(row["percentUsed"]), str(row["kind"])
                except (KeyError, TypeError, ValueError):
                    continue
                # A resting session still holds its last reading: the newest
                # window counts, and within it usage only grows.
                window = round(resets / 3600)
                if kind in LIMIT_KINDS and resets > time.time():
                    found[kind] = max(found.get(kind, (0, 0)), (window, percent))
        for kind, (window, percent) in found.items():
            key, band = f"limit_warned:{kind}", limit_band(percent)
            warned_window, _, warned_band = (self.state.get_setting(key) or "0:0").partition(":")
            if not band or (int(warned_window) == window and int(warned_band) >= band):
                continue
            minutes = max(1, int((window * 3600 - time.time()) / 60))
            left = (tr("limits.days", days=minutes // 1440, hours=minutes % 1440 // 60) if minutes >= 1440
                    else tr("limits.hours", hours=minutes // 60, minutes=minutes % 60))
            try:
                await self._send_background_message(
                    application.bot, chat_id=chat_id,
                    text=tr("limits.warning", window=tr(f"limits.{kind}"), percent=int(percent), left=left))
            except TelegramError:
                return
            self.state.set_setting(key, f"{window}:{band}")

    # --- a message meant for another conversation (#443)

    def _held_for_conversation(self, session_id: str) -> dict[str, Any] | None:
        """The waiting head when the session has moved on to another conversation."""
        head = self.state.attachment_queue_head(session_id)
        meant = str((head or {}).get("conversation") or "")
        if not meant or head["status"] not in {"pending", "blocked"}:
            return None
        current = self._current_conversation(session_id)
        return head if current and current != meant else None

    async def _ask_conversation(self, bot: Any, session_id: str) -> None:
        """Ask once where the messages go; the card leaves when the question does.

        Its buttons act on the messages it shows and on the conversation it names.
        """
        key = f"conversation_card:{session_id}"
        head = self._held_for_conversation(session_id)
        items = self.state.conversation_items(session_id, head["conversation"]) if head else []
        current = self._current_conversation(session_id) if head else ""
        asked, _, address = (self.state.get_setting(key) or "").partition("|")
        token = f"{current}:{','.join(str(item['id']) for item in items)}" if head else ""
        if asked == token:
            return
        if address:
            chat, _, message = address.partition(":")
            self._retire_messages(int(chat), int(message))
            self.state.invalidate_action_group(key)
            self.state.clear_setting(key)
        chat_id = self.state.owner_chat()
        if not head or chat_id is None:
            return
        buttons = []
        for choice, style in (("send", "success"), ("drop", "danger")):
            action = self.state.create_action("conversation_" + choice, {
                "session_id": session_id, "current": current, "items": [item["id"] for item in items],
            }, ttl=7 * 86400, group_id=key)
            buttons.append(InlineKeyboardButton(
                tr("conversation." + choice), callback_data=f"action:{action}",
                **self._button_style(session_id, style)))
        shown = [self._without_secrets(str(
            item["label"] if item["kind"] == "control" else item["caption"] or item["label"]))[:200]
            for item in items[:5]]
        if len(items) > len(shown):
            shown.append(tr("conversation.more", count=len(items) - len(shown)))
        sent = await self._send_background_message(
            bot, _session_id=session_id, chat_id=chat_id, reply_markup=InlineKeyboardMarkup([buttons]),
            text=tr("conversation.card", title=self._session_title(session_id), text="\n".join(f"• {row}" for row in shown)))
        self.state.remember_route(sent.message_id, session_id)
        self.state.set_setting(key, f"{token}|{chat_id}:{sent.message_id}")

    async def _conversation_action(self, update: Any, action: str, payload: dict[str, Any]) -> bool:
        session_id, items = str(payload["session_id"]), list(payload["items"])
        async with self.session_locks[session_id]:
            if action == "conversation_send":
                self.state.redirect_conversation(session_id, items, str(payload["current"]))
            else:
                self.state.clear_attachments(session_id, item_ids=items)
        bot = update.get_bot()
        await self._ask_conversation(bot, session_id)
        self._schedule_attachment_queue(SimpleNamespace(bot=bot), session_id=session_id, wake=True)
        return True
