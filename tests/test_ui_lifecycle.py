"""Owner-facing UI lifecycle; all Telegram, starling and transcription calls are fake."""
from __future__ import annotations

import asyncio
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter

from starling.bot import Bridge
from starling.starling import StarlingError
from starling.state import StateStore
import test_watcher


class Telegram:
    def __init__(self):
        self.sent = []
        self.edits = []
        self.deleted = []
        self.reactions = []
        self.fail_reaction = False
        self.fail_edit = False
        self.fail_delete = False

    async def send_message(self, *, chat_id, text, **kwargs):
        sent = SimpleNamespace(message_id=1000 + len(self.sent), chat_id=chat_id,
                               text=text, kwargs=kwargs)
        self.sent.append(sent)
        return sent

    async def _post(self, endpoint, data):
        assert endpoint == "sendRichMessage"
        sent = await self.send_message(chat_id=data["chat_id"],
                                       text=data["rich_message"]["markdown"], rich=True)
        return {"message_id": sent.message_id}

    async def edit_message_text(self, *, chat_id, message_id, text, **kwargs):
        self.edits.append((message_id, text))
        if self.fail_edit:
            raise BadRequest("message to edit not found")
        message = next(item for item in self.sent if item.message_id == message_id)
        message.text = text
        return message

    async def delete_message(self, *, chat_id, message_id):
        if self.fail_delete:
            raise NetworkError("delete unavailable")
        self.deleted.append(message_id)

    async def set_message_reaction(self, *, chat_id, message_id, reaction, **kwargs):
        if self.fail_reaction:
            raise BadRequest("reactions unavailable")
        emojis = [item.get("emoji") if isinstance(item, dict) else getattr(item, "emoji", item)
                  for item in reaction]
        self.reactions.append((message_id, emojis))


class Starling:
    def __init__(self, sessions):
        self.sessions = sessions
        self.sent = []
        self.keys = []
        self.fail = False
        self.send_control = AsyncMock()

    async def list_sessions(self, active_only=False):
        return self.sessions

    async def inspect(self, session_id):
        return next(item for item in self.sessions if item["id"] == session_id)

    async def send(self, session_id, text, *, delivery_id=None):
        if self.fail:
            raise StarlingError("delivery failed; prompt was not sent")
        self.sent.append((session_id, text, delivery_id))

    async def key(self, session_id, key):
        self.keys.append((session_id, key))


class UiLifecycleTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.config = test_watcher.WatcherTests().config(self.root)
        self.transcript = self.root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
        self.transcript.write_text("")
        self.info = {"id": "s-one", "title": "Scratch", "active": True,
                     "claude": {"sessionId": "uuid-one", "status": "idle",
                                "transcript": str(self.transcript)}}
        self.starling = Starling([self.info])
        self.bot = Telegram()
        self.app = SimpleNamespace(bot=self.bot)
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge._schedule_attachment_queue = lambda *args, **kwargs: None
        self.bridge.state.set_owner_chat(100)
        self.bridge.state.set_active_session("s-one")
        self.bridge._cache_live_sessions(self.starling.sessions)

    async def asyncTearDown(self):
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.temp.cleanup()

    async def route(self, update, session_id, text, *, deliver=True):
        await self.bridge._route_prompt(update, session_id, text)
        # Let the advisory receipt start while the independent worker sends.
        await asyncio.sleep(0)
        if deliver:
            await self.bridge._deliver_attachments(session_id, now=time.time(), force=True)
        await asyncio.gather(*self.bridge.receipt_tasks)
        await self.bridge._sync_delivery_signals(self.bot)

    def update(self, text="", message_id=10):
        async def reply_text(text, **kwargs):
            return await self.bot.send_message(chat_id=100, text=text,
                                               reply_to_message_id=message_id, **kwargs)
        async def delete():
            await self.bot.delete_message(chat_id=100, message_id=message_id)
        message = SimpleNamespace(text=text, message_id=message_id, reply_to_message=None,
                                  reply_text=reply_text, delete=delete, get_bot=lambda: self.bot,
                                  chat=SimpleNamespace(id=100, send_action=AsyncMock()))
        return SimpleNamespace(effective_message=message,
                               effective_user=SimpleNamespace(id=1),
                               effective_chat=SimpleNamespace(id=100, type="private"),
                               get_bot=lambda: self.bot)

    def append(self, role, text, timestamp="2026-10-16T10:34:56Z"):
        with self.transcript.open("a") as stream:
            stream.write(json.dumps({"type": role, "timestamp": timestamp,
                                     "message": {"content": text}}) + "\n")

    async def restart(self):
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge._schedule_attachment_queue = lambda *args, **kwargs: None
        self.bridge._cache_live_sessions(self.starling.sessions)

    async def keyboard(self):
        await self.bridge._sync_session_keyboard(self.bot)
        return "▶ Scratch"

    async def tap(self, label, number=10):
        await self.bridge.text(self.update(label, number), self.app)

    async def test_active_tap_reads_latest_answer_rich_redacted_and_moscow_time(self):
        self.append("assistant", "Old answer")
        self.append("assistant", "**Latest answer** password=super-secret")
        self.append("user", "New question", "2026-10-16T11:00:00Z")
        label = await self.keyboard()
        begin = len(self.bot.sent)
        await self.tap(label)
        messages = self.bot.sent[begin:]
        body = "\n".join(item.text for item in messages)
        self.assertIn("Свободна · последний ответ 16.10 13:34 МСК", body)
        self.assertIn("**Latest answer**", body)
        self.assertNotIn("super-secret", body)
        self.assertNotIn("Old answer", body)
        self.assertNotIn("### Scratch", body)
        self.assertTrue(any(item.kwargs.get("rich") for item in messages))
        self.assertIn(10, self.bot.deleted)
        self.assertEqual(self.starling.sent, [])
        for item in messages:
            self.assertEqual(self.bridge.state.route_for_message(item.message_id), "s-one")

    async def test_replay_redacts_secret_before_truncation(self):
        # A secret that straddles the display boundary must not leave its prefix visible.
        self.append("assistant", "a" * 3480 + " password=" + "boundary-secret-" + "x" * 200)
        label = await self.keyboard()
        await self.tap(label)
        self.assertNotIn("boundary-secret", self.bot.sent[-1].text)

    async def test_busy_tap_and_long_answer_are_bounded_and_offer_history(self):
        self.info["claude"]["status"] = "busy"
        self.append("assistant", "BEGIN " + "x" * 6000 + " END")
        label = await self.keyboard()
        begin = len(self.bot.sent)
        await self.tap(label)
        body = "\n".join(item.text for item in self.bot.sent[begin:])
        self.assertIn("Работает · последний ответ", body)
        self.assertIn("BEGIN", body)
        self.assertIn("Полностью — /history", body)
        self.assertNotIn(" END", body)
        self.assertLess(len(body), 3800)

    async def test_active_tap_without_answers_explains_empty_history(self):
        self.append("user", "Only a user question")
        label = await self.keyboard()
        await self.tap(label)
        self.assertIn("В этой сессии ещё нет ответов Claude.", self.bot.sent[-1].text)
        self.assertIn(10, self.bot.deleted)

    async def test_active_taps_are_debounced_but_same_answer_can_be_replayed_after_three_seconds(self):
        self.append("assistant", "Replay this answer")
        label = await self.keyboard()
        base = time.monotonic()
        with patch("starling.bot.time.monotonic", return_value=base):
            await asyncio.gather(self.tap(label, 10), self.tap(label, 11))
        self.assertEqual(sum("Replay this answer" in m.text for m in self.bot.sent), 1)
        with patch("starling.bot.time.monotonic", return_value=base + 2.9):
            await self.tap(label, 12)
        self.assertEqual(sum("Replay this answer" in m.text for m in self.bot.sent), 1)
        with patch("starling.bot.time.monotonic", return_value=base + 3.1):
            await self.tap(label, 13)
        self.assertEqual(sum("Replay this answer" in m.text for m in self.bot.sent), 2)
        self.assertTrue({10, 11, 12, 13}.issubset(self.bot.deleted))

    async def test_selecting_other_session_is_quiet_until_pressed_again(self):
        other = {**self.info, "id": "s-two", "title": "Other"}
        self.starling.sessions.append(other)
        self.bridge._cache_live_sessions(self.starling.sessions)
        self.append("assistant", "Other answer")
        await self.keyboard()
        await self.tap("○ Other")
        self.assertEqual(self.bridge.state.active_session(), "s-two")
        self.assertFalse(any("Other answer" in item.text for item in self.bot.sent))
        await self.tap("▶ Other", 11)
        self.assertTrue(any("Other answer" in item.text for item in self.bot.sent))
        self.assertEqual(self.starling.sent, [])

    async def test_receipt_retains_message_identity_after_restart_and_keeps_reply_route(self):
        await self.route(self.update(message_id=10), "s-one", "first")
        first = self.bot.sent[-1]
        self.assertEqual(first.text, "→ Scratch")
        self.assertEqual(first.kwargs["reply_to_message_id"], 10)
        self.assertIn((10, ["👌"]), self.bot.reactions)
        await self.restart()
        self.bridge.state.save_cursor("s-one", claude_session_id="uuid-one",
                                      transcript_path=str(self.transcript), byte_offset=0,
                                      last_status="idle", pending=False)
        await self.route(self.update(message_id=11), "s-one", "second")
        second = self.bot.sent[-1]
        self.assertEqual(second.text, "→ Scratch")
        self.assertNotIn(first.message_id, self.bot.deleted)
        self.assertNotIn(second.message_id, self.bot.deleted)
        self.assertEqual(self.bridge.state.route_for_message(second.message_id), "s-one")
        reply = self.update("reply")
        reply.effective_message.reply_to_message = SimpleNamespace(message_id=second.message_id)
        self.assertEqual(self.bridge._reply_target(reply), "s-one")

    async def test_reaction_failure_does_not_break_delivery_or_receipt(self):
        self.bot.fail_reaction = True
        with self.assertLogs("starling.bot", level="WARNING"):
            await self.route(self.update(), "s-one", "deliver anyway")
        self.assertEqual(self.starling.sent[0][1], "deliver anyway")
        self.assertEqual(self.bot.sent[-1].text, "→ Scratch")
        self.assertFalse(any("Не удалось" in item.text for item in self.bot.sent))

    async def test_busy_delivery_receipt_survives_restart_without_transcript_scanning(self):
        self.info["claude"]["status"] = "busy"
        await self.route(self.update(message_id=10), "s-one", "queued prompt")
        self.assertEqual(self.bot.sent[-1].text, "→ Scratch")
        self.assertEqual(self.bot.reactions[-1], (10, ["👌"]))
        before = list(self.bot.reactions)
        await self.restart()
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertEqual(self.bot.reactions, before)
        self.assertEqual(len(self.starling.sent), 1)

    async def test_identical_prompts_have_independent_journal_receipts(self):
        self.info["claude"]["status"] = "busy"
        await self.route(self.update(message_id=10), "s-one", "same text")
        await self.route(self.update(message_id=11), "s-one", "same text")
        self.assertEqual([row["status"] for row in self.bridge.state.attachment_items()], ["delivered"] * 2)
        self.assertIn((10, ["👌"]), self.bot.reactions)
        self.assertIn((11, ["👌"]), self.bot.reactions)
        self.assertEqual(len(self.starling.sent), 2)

    async def test_malformed_transcript_records_do_not_starve_delivery_reaction(self):
        self.info["claude"]["status"] = "busy"
        await self.route(self.update(), "s-one", "queued prompt")
        with self.transcript.open("a") as stream:
            for item in ([], {"type": "user", "message": []},
                         {"type": "user", "message": {"content": None}},
                         {"type": "user", "message": {"content": 12}}):
                stream.write(json.dumps(item) + "\n")
        self.append("user", "queued prompt")
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertIn((10, ["👌"]), self.bot.reactions)

    async def test_queue_reaction_cannot_overwrite_delivery_during_slow_telegram_call(self):
        self.info["claude"]["status"] = "busy"
        started, release = asyncio.Event(), asyncio.Event()
        set_reaction = self.bot.set_message_reaction
        async def slow_reaction(**kwargs):
            reaction = kwargs["reaction"]
            if reaction == "👀":
                started.set()
                await release.wait()
            await set_reaction(**kwargs)
        self.bot.set_message_reaction = slow_reaction
        route = asyncio.create_task(self.route(self.update(), "s-one", "queued prompt"))
        try:
            await asyncio.wait_for(started.wait(), 1)
            self.append("user", "queued prompt")
            sync = asyncio.create_task(self.bridge._sync_delivery_signals(self.bot))
            await asyncio.sleep(0)
            release.set()
            await asyncio.wait_for(asyncio.gather(route, sync), 1)
        finally:
            release.set()
            if not route.done():
                route.cancel()
                await asyncio.gather(route, return_exceptions=True)
        self.assertEqual(self.bot.reactions[-1], (10, ["👌"]))

    async def test_concurrent_receipts_keep_one_line_per_input(self):
        other = {**self.info, "id": "s-two", "title": "Other"}
        self.starling.sessions.append(other)
        await asyncio.gather(
            self.route(self.update(message_id=10), "s-one", "one"),
            self.route(self.update(message_id=11), "s-two", "two"),
        )
        visible = [item for item in self.bot.sent if item.message_id not in self.bot.deleted]
        self.assertEqual(len(visible), 2)
        self.assertTrue(all(item.text.startswith("→ ") for item in visible))
        self.assertEqual(len(self.starling.sent), 2)

    async def test_attachment_text_queue_reaction_survives_restart_and_actual_delivery(self):
        attachment = self.root / "brief.txt"
        attachment.write_text("brief")
        self.bridge.state.enqueue_attachment("s-one", str(attachment), "brief.txt", "",
                                             telegram_message_id=9, title="Scratch", now=100)
        for message_id, text in ((10, "read the file"), (11, "then summarize it")):
            await self.route(self.update(message_id=message_id), "s-one", text, deliver=False)
            self.assertEqual(self.bot.sent[-1].text, "👀 → Scratch")
            self.assertIn((message_id, ["👀"]), self.bot.reactions)
        self.assertEqual(self.starling.sent, [])
        self.assertEqual(len({item["batch_id"] for item in self.bridge.state.attachment_items()}), 3)
        await self.restart()
        await self.bridge._sync_delivery_signals(self.bot)
        for message_id in (10, 11):
            self.assertNotIn((message_id, ["👌"]), self.bot.reactions)
        await self.bridge._process_attachment_queue(self.app, now=time.time() + 60, force=True)
        await self.bridge._sync_delivery_signals(self.bot)
        for message_id in (10, 11):
            self.assertEqual(self.bot.reactions.count((message_id, ["👌"])), 1)
        self.assertEqual([text for _, text, _ in self.starling.sent],
                         [f"Файл: {attachment}\n\nread the file\n\nthen summarize it"])
        self.assertEqual([item["status"] for item in self.bridge.state.attachment_items()],
                         ["delivered"] * 3)
        self.assertFalse(any(item.kwargs.get("reply_markup") for item in self.bot.sent))

    async def test_delivery_failure_remains_queued_without_success_reaction(self):
        self.starling.fail = True
        await self.route(self.update(), "s-one", "cannot send")
        item = self.bridge.state.attachment_for_message(10)
        self.assertEqual(item["status"], "pending")
        self.assertIn("delivery failed", item["last_error"])
        self.assertNotIn((10, ["👌"]), self.bot.reactions)
        await self.bridge._delete_expired_messages(self.bot, now=time.time() + 1000)
        self.assertEqual(self.bridge.state.attachment_for_message(10)["caption"], "cannot send")

    async def test_retried_busy_send_updates_each_journal_receipt(self):
        self.info["claude"]["status"] = "busy"
        self.starling.fail = True
        await self.route(self.update(message_id=10), "s-one", "same prompt")
        self.assertEqual(self.bridge.state.attachment_for_message(10)["status"], "pending")
        self.starling.fail = False
        await self.route(self.update(message_id=11), "s-one", "same prompt")
        self.assertEqual(len(self.starling.sent), 2)
        self.append("user", "same prompt")
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertIn((10, ["👌"]), self.bot.reactions)
        self.assertIn((11, ["👌"]), self.bot.reactions)
        self.append("user", "same prompt")
        await self.bridge._sync_delivery_signals(self.bot)
        self.assertIn((11, ["👌"]), self.bot.reactions)

    async def test_control_key_uses_short_receipt(self):
        result = await self.bridge._run_action(self.update(), "tui_key",
                                               {"session_id": "s-one", "key": "Enter"})
        self.assertTrue(result)
        self.assertEqual(self.starling.keys, [("s-one", "Enter")])
        self.assertEqual(self.bot.sent[-1].text, "→ Scratch")
        self.assertIn((10, ["👌"]), self.bot.reactions)

    async def test_transient_notices_expire_after_ten_seconds_across_restart(self):
        with patch("starling.bot.time.time", return_value=1000):
            await self.bridge._run_action(self.update(), "inbox", {})
            await self.bridge._run_action(self.update(), "attachment_clear_cancel", {})
            await self.bridge._run_action(self.update(), "attachment_clear", {"session_id": "s-one"})
            await self.bridge._run_action(self.update(), "unknown-action", {})
        notices = list(self.bot.sent)
        self.assertEqual(len(notices), 4)
        await self.restart()
        await self.bridge._delete_expired_messages(self.bot, now=1009)
        self.assertEqual(self.bot.deleted, [])
        await self.bridge._delete_expired_messages(self.bot, now=1011)
        self.assertEqual(set(self.bot.deleted), {item.message_id for item in notices})
        await self.bridge._delete_expired_messages(self.bot, now=1020)
        self.assertEqual(len(self.bot.deleted), len(notices))

    async def test_already_on_notice_expires_but_keyboard_message_stays(self):
        # The keyboard rides on its notice: deleting it removes the keyboard on iOS.
        with patch("starling.bot.time.time", return_value=1000):
            await self.bridge.on(self.update(), self.app)
        notice = next(item for item in self.bot.sent if "уже включён" in item.text)
        keyboard = next(item for item in self.bot.sent if "reply_markup" in item.kwargs)
        await self.restart()
        await self.bridge._delete_expired_messages(self.bot, now=1011)
        self.assertIn(notice.message_id, self.bot.deleted)
        self.assertNotIn(keyboard.message_id, self.bot.deleted)

    async def test_failed_expiry_delete_is_retried_after_restart(self):
        with patch("starling.bot.time.time", return_value=1000):
            await self.bridge._run_action(self.update(), "inbox", {})
        notice = self.bot.sent[-1]
        self.bot.fail_delete = True
        with patch("starling.bot.time.time", return_value=1011), self.assertLogs("starling.bot", level="WARNING"):
            await self.bridge._delete_expired_messages(self.bot, now=1011)
        await self.restart()
        self.bot.fail_delete = False
        await self.bridge._delete_expired_messages(self.bot, now=2000)
        self.assertIn(notice.message_id, self.bot.deleted)

    async def test_expiry_honors_retry_after_across_restart(self):
        self.bridge.state.schedule_message_delete(100, 999, 1000)
        delete = self.bot.delete_message
        self.bot.delete_message = AsyncMock(side_effect=RetryAfter(30))
        with patch("starling.bot.time.time", return_value=1010):
            await self.bridge._delete_expired_messages(self.bot, now=1010)
        await self.restart()
        self.bot.delete_message = delete
        await self.bridge._delete_expired_messages(self.bot, now=1039)
        self.assertNotIn(999, self.bot.deleted)
        await self.bridge._delete_expired_messages(self.bot, now=1041)
        self.assertIn(999, self.bot.deleted)

    async def test_permanently_forbidden_deletion_is_retired(self):
        self.bridge.state.schedule_message_delete(100, 999, 1000)
        self.bot.delete_message = AsyncMock(side_effect=Forbidden("no access"))
        with self.assertLogs("starling.bot", level="WARNING"):
            await self.bridge._delete_expired_messages(self.bot, now=1010)
        await self.restart()
        await self.bridge._delete_expired_messages(self.bot, now=2000)
        self.bot.delete_message.assert_awaited_once()

    async def test_question_and_permission_cards_are_not_scheduled_for_deletion(self):
        for event_id, name, extra in (
            ("123e4567-e89b-42d3-a456-426614174001", "PermissionRequest", {"tool_name": "Bash",
                "tool_input": {"command": "ssh host true"}, "_created_at": time.time()}),
            ("123e4567-e89b-42d3-a456-426614174002", "PreToolUse", {"tool_name": "AskUserQuestion",
                "tool_input": {"questions": [{"question": "Continue?", "header": "Choice",
                    "options": [{"label": "Yes", "description": "Continue"},
                                {"label": "No", "description": "Stop"}]}]}}),
        ):
            await self.bridge._handle_event(self.app, event_id, {
                "hook_event_name": name, "_kzc_id": "s-one", "session_id": "uuid-one",
                **extra,
            }, titles={"s-one": "Scratch"})
        self.assertGreaterEqual(len(self.bot.sent), 2)
        cards = [item.message_id for item in self.bot.sent]
        await self.bridge._delete_expired_messages(self.bot, now=time.time() + 1000)
        self.assertTrue(all(mid not in self.bot.deleted for mid in cards))

    async def test_muted_watcher_still_deletes_expired_notice(self):
        self.bridge.state.schedule_message_delete(100, 999, time.time() - 1)
        self.bridge.state.set_setting("muted", "1")
        self.bridge._process_muted_question_events = AsyncMock()
        self.bridge._ensure_question_popups = AsyncMock()
        with patch("starling.bot.asyncio.sleep", side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.bridge.watch(self.app)
        self.assertIn(999, self.bot.deleted)

    async def compact_event(self, name, trigger="manual", **fields):
        await self.bridge._handle_event(self.app, name, {
            "hook_event_name": name, "_kzc_id": "s-one", "session_id": "uuid-one",
            "trigger": trigger, **fields,
        }, titles={"s-one": "Scratch"})

    def status(self, percentage):
        test_watcher.WatcherTests().write_status(self.root, percentage)

    async def test_compaction_edits_one_message_and_preserves_id_after_restart(self):
        self.status(86)
        await self.compact_event("PreCompact")
        first = self.bot.sent[-1]
        self.assertIn("⏳ Компакция", first.text)
        self.assertIn("86%", first.text)
        await self.restart()
        self.status(21)
        await self.compact_event("PostCompact")
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(self.bot.edits[-1], (first.message_id, "✅ Компакция: 86% → 21%"))
        self.assertFalse(self.bridge._compact_in_progress("s-one"))
        self.assertEqual(self.bridge.state.route_for_message(first.message_id), "s-one")

    async def test_automatic_compaction_is_reported_only_once_it_happened(self):
        """28.12: Claude Code announced one at 92 %, went on working and never compacted."""
        self.status(92)
        await self.compact_event("PreCompact", "auto")
        self.assertEqual(self.bot.sent, [])
        self.assertTrue(self.bridge._compact_in_progress("s-one"))
        self.status(3)
        await self.compact_event("PostCompact", "auto")
        self.assertEqual([item.text for item in self.bot.sent], ["✅ Автоматическая компакция: 92% → 3%"])
        self.assertFalse(self.bridge._compact_in_progress("s-one"))

    async def test_a_helper_compacting_itself_is_not_the_session(self):
        """29.12: four helpers compacted; the owner read "30% → 31%" about the session."""
        self.status(30)
        for name in ("PreCompact", "PostCompact"):
            await self.compact_event(name, "auto", agent_id="a54e6796c13cbe34d")
        self.assertEqual(self.bot.sent, [])
        self.assertFalse(self.bridge._compact_in_progress("s-one"))
        self.assertIsNone(self.bridge.state.get_setting("compact_message:s-one"))

    async def test_compaction_edit_failure_replaces_and_deletes_old(self):
        self.status(90)
        await self.compact_event("PreCompact")
        first = self.bot.sent[-1]
        self.bot.fail_edit = True
        self.status(20)
        await self.compact_event("PostCompact")
        self.assertEqual(len(self.bot.sent), 2)
        self.assertEqual(self.bot.sent[-1].text, "✅ Компакция: 90% → 20%")
        self.assertIn(first.message_id, self.bot.deleted)
        self.assertEqual(self.bridge.state.route_for_message(self.bot.sent[-1].message_id), "s-one")

    async def test_manual_compact_command_and_precompact_share_one_message(self):
        self.status(80)
        self.bridge._inspect_idle_stable = AsyncMock(return_value=self.info)
        self.bridge._verify_submitted_control = AsyncMock()
        await self.bridge._execute_control_command(self.update(), "compact", "")
        self.starling.send_control.assert_awaited_once_with("s-one", "/compact")
        await self.compact_event("PreCompact")
        self.assertEqual(len(self.bot.sent), 1)
        self.assertIn("⏳ Компакция", self.bot.sent[0].text)
        self.assertNotIn("Компакция запущена", self.bot.sent[0].text)
        self.status(20)
        await self.compact_event("PostCompact")
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(self.bot.sent[0].text, "✅ Компакция: 80% → 20%")

    async def test_manual_compact_completion_during_verification_never_reopens_card(self):
        self.status(80)
        self.bridge._inspect_idle_stable = AsyncMock(return_value=self.info)
        started, release = asyncio.Event(), asyncio.Event()
        async def verify(*args, **kwargs):
            started.set()
            await release.wait()
        self.bridge._verify_submitted_control = verify
        command = asyncio.create_task(self.bridge._execute_control_command(self.update(), "compact", ""))
        try:
            await asyncio.wait_for(started.wait(), 1)
            await self.compact_event("PreCompact")
            self.status(20)
            await self.compact_event("PostCompact")
            release.set()
            await asyncio.wait_for(command, 1)
        finally:
            release.set()
            if not command.done():
                command.cancel()
                await asyncio.gather(command, return_exceptions=True)
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(self.bot.sent[0].text, "✅ Компакция: 80% → 20%")

    async def test_replayed_postcompact_after_restart_does_not_duplicate_completed_card(self):
        self.status(80)
        await self.compact_event("PreCompact")
        self.status(20)
        await self.compact_event("PostCompact")
        await self.restart()
        await self.compact_event("PostCompact")
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(self.bot.sent[0].text, "✅ Компакция: 80% → 20%")

    async def test_duplicate_postcompact_ignores_later_status_snapshot(self):
        self.status(80)
        await self.compact_event("PreCompact")
        self.status(20)
        await self.compact_event("PostCompact")
        await self.restart()
        self.status(25)
        await self.compact_event("PostCompact")
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(self.bot.sent[0].text, "✅ Компакция: 80% → 20%")

    async def test_late_precompact_retry_cannot_reopen_completed_card(self):
        self.status(80)
        await self.compact_event("PreCompact")
        self.status(20)
        await self.compact_event("PostCompact")
        await self.restart()
        await self.compact_event("PreCompact")
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(self.bot.sent[0].text, "✅ Компакция: 80% → 20%")
        self.assertFalse(self.bridge._compact_in_progress("s-one"))

    async def test_voice_has_compact_prefix_and_stays_permanent(self):
        async def save(bot, file_id, path):
            path.write_bytes(b"voice")
        self.bridge._save_telegram_file = save
        self.bridge.whisper.transcribe = AsyncMock(return_value="Recognized words")
        update = self.update()
        update.update_id = 10
        update.effective_message.voice = SimpleNamespace(file_id="voice", duration=2, file_size=5)
        await self.bridge.voice(update, self.app)
        item = self.bridge.state.attachment_for_message(10)
        await self.bridge._download_attachment(self.bot, item)
        voice = self.bot.sent[-1]
        self.assertEqual(voice.text, "🎤 Recognized words")
        self.assertEqual(self.bridge.state.attachment_for_message(10)["caption"], "Recognized words")
        await self.bridge._delete_expired_messages(self.bot, now=time.time() + 1000)
        self.assertNotIn(voice.message_id, self.bot.deleted)

    async def test_claude_answers_and_context_warning_are_not_ephemeral(self):
        await self.bridge.send_session_text(self.app, "s-one", "Scratch", "Claude answer")
        self.status(90)
        await self.bridge._watch_context_thresholds(self.app, [self.info])
        preserved = [item.message_id for item in self.bot.sent]
        self.assertGreaterEqual(len(preserved), 2)
        await self.bridge._delete_expired_messages(self.bot, now=time.time() + 1000)
        self.assertTrue(all(mid not in self.bot.deleted for mid in preserved))


class UiStateMigrationTests(unittest.TestCase):
    def test_existing_database_retains_routes_and_settings_when_expiry_state_is_added(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "state.db"
            with sqlite3.connect(path) as db:
                db.executescript("""
                    CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                    INSERT INTO settings VALUES ('active_session', 'legacy-session');
                    CREATE TABLE routes (telegram_message_id INTEGER PRIMARY KEY,
                                         session_id TEXT NOT NULL, created_at REAL NOT NULL);
                    INSERT INTO routes VALUES (10, 'legacy-session', 100);
                """)
            state = StateStore(path)
            self.assertEqual(state.active_session(), "legacy-session")
            self.assertEqual(state.route_for_message(10), "legacy-session")
            state.schedule_message_delete(100, 20, 1000)
            state.close()
            reopened = StateStore(path)
            try:
                self.assertEqual(len(reopened.pending_message_deletes(now=1001)), 1)
                self.assertEqual(reopened.route_for_message(10), "legacy-session")
            finally:
                reopened.close()
