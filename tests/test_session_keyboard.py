from __future__ import annotations

import asyncio
import json
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from telegram import ReplyKeyboardMarkup, ReplyKeyboardRemove
from telegram.error import BadRequest, Forbidden, NetworkError, RetryAfter

from starling.bot import Bridge
from starling.config import Config


def session(session_id: str, title: str, *, status: str = "idle") -> dict:
    return {
        "id": session_id,
        "title": title,
        "active": True,
        "claude": {"sessionId": "", "status": status, "transcript": ""},
    }


class FakeBot:
    def __init__(self) -> None:
        self.sent: list[dict] = []
        self.deleted: list[int] = []
        self.fail = False
        self.fail_delete: set[int] = set()

    async def send_message(self, **kwargs):
        if self.fail:
            raise NetworkError("down")
        self.sent.append(kwargs)
        return SimpleNamespace(message_id=100 + len(self.sent))

    async def delete_message(self, *, chat_id: int, message_id: int) -> None:
        del chat_id
        self.deleted.append(message_id)
        if message_id in self.fail_delete:
            raise NetworkError("delete failed")


class ListStarling:
    def __init__(self, sessions: list[dict]) -> None:
        self.sessions = sessions
        self.prompts: list[tuple[str, str]] = []
        self.list_error: Exception | None = None
        self.list_calls = 0

    async def list_sessions(self, active_only: bool = False):
        del active_only
        self.list_calls += 1
        if self.list_error is not None:
            raise self.list_error
        return list(self.sessions)

    async def send(self, session_id: str, text: str, *, delivery_id=None) -> None:
        del delivery_id
        self.prompts.append((session_id, text))

    async def inspect(self, session_id: str) -> dict:
        if self.list_error is not None:
            raise self.list_error
        active = any(item.get("id") == session_id and item.get("active") for item in self.sessions)
        return {"id": session_id, "active": active}


class TapMessage:
    def __init__(self, bot: FakeBot, text: str) -> None:
        self.bot = bot
        self.text = text
        self.replies: list[str] = []
        self.deleted = False
        self.reply_to_message = None

    def get_bot(self) -> FakeBot:
        return self.bot

    async def reply_text(self, text: str, **kwargs):
        del kwargs
        self.replies.append(text)
        return SimpleNamespace(message_id=1)

    async def delete(self) -> None:
        self.deleted = True


class SessionKeyboardTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.directory = tempfile.TemporaryDirectory()
        root = Path(self.directory.name)
        self.bridge = Bridge(
            Config(
                telegram_bot_token="test",
                allowed_user_id=1,
                starling_bin=Path("/bin/false"),
                data_dir=root / "data",
                groq_api_key="test",
                groq_base_url="https://example.invalid",
                groq_model="test",
                max_voice_seconds=1200,
                max_voice_bytes=20 * 1024 * 1024,
                poll_seconds=1,
                workspaces_dir=root / "workspaces",
                claude_projects_dir=root / "claude-projects",
                status_dir=root / "status",
            )
        )
        self.bridge.state.set_owner_chat(42)
        self.bot = FakeBot()
        self.starling = ListStarling([session("kt-1", "orchard"), session("vp-2", "weather")])
        self.bridge.starling = self.starling
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        self.bridge.active_sessions_refreshed_at = time.monotonic()
        self.bridge.state.set_active_session("kt-1")

    def tearDown(self) -> None:
        self.bridge.state.close()
        self.directory.cleanup()

    def labels(self, sent: dict) -> list[str]:
        markup = sent["reply_markup"]
        self.assertIsInstance(markup, ReplyKeyboardMarkup)
        return [button.text for row in markup.keyboard for button in row]

    async def tap(self, text: str, *, reply_to: int | None = None) -> TapMessage:
        message = TapMessage(self.bot, text)
        if reply_to is not None:
            message.reply_to_message = SimpleNamespace(message_id=reply_to)
        update = SimpleNamespace(
            effective_message=message,
            effective_user=SimpleNamespace(id=1),
            effective_chat=SimpleNamespace(id=42, type="private"),
        )
        await self.bridge.text(update, None)
        return message

    def command_update(self, text):
        return SimpleNamespace(
            effective_message=TapMessage(self.bot, text),
            effective_user=SimpleNamespace(id=1),
            effective_chat=SimpleNamespace(id=42, type="private"),
        )

    def settings_update(self, key, owner=True):
        update = self.command_update("/settings")
        if not owner:
            update.effective_user.id = 2
        update.callback_query = SimpleNamespace(data=f"settings:{key}", answer=AsyncMock(),
                                                 edit_message_text=AsyncMock())
        return update

    async def test_keyboard_switch_only_publishes_on_transition_in_general(self):
        await self.bridge._sync_session_keyboard(self.bot)
        update = self.settings_update("keyboard:0")
        update.effective_message.message_thread_id = 43
        await asyncio.gather(self.bridge.callback(update, None), self.bridge.callback(update, None))
        self.assertEqual(len(self.bot.sent), 2)
        self.assertEqual(update.callback_query.edit_message_text.await_count, 2)
        self.assertIn("⬜", update.callback_query.edit_message_text.await_args.kwargs[
            "reply_markup"].inline_keyboard[-1][0].text)
        self.assertIsInstance(self.bot.sent[-1]["reply_markup"], ReplyKeyboardRemove)
        self.assertNotIn("message_thread_id", self.bot.sent[-1])
        self.bridge.state.close()
        self.bridge = Bridge(self.bridge.config)
        self.bridge.starling = self.starling
        self.bridge.active_sessions_cache = self.starling.sessions
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.assertEqual(len(self.bot.sent), 2)
        await self.bridge.off(self.command_update("/off"), None)
        await self.bridge.on(self.command_update("/on"), None)
        self.assertEqual(len(self.bot.sent), 2)
        await self.bridge.callback(self.settings_update("keyboard:1"), None)
        self.assertIsInstance(self.bot.sent[-1]["reply_markup"], ReplyKeyboardMarkup)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 3)

    async def test_keyboard_enabled_while_off_is_published_once_on_resume(self):
        await self.bridge.callback(self.settings_update("keyboard:0"), None)
        await self.bridge.off(self.command_update("/off"), None)
        sent = len(self.bot.sent)
        click = self.settings_update("keyboard:1")
        await self.bridge.callback(click, None)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertTrue(self.bridge.state.session_keyboard_enabled())
        self.assertEqual(len(self.bot.sent), sent)
        click.callback_query.edit_message_text.assert_awaited_once()
        self.bridge._show_history = AsyncMock()
        await self.bridge.on(self.command_update("/on"), None)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), sent + 1)
        self.assertIsInstance(self.bot.sent[-1]["reply_markup"], ReplyKeyboardMarkup)

    async def test_settings_callbacks_refresh_cloud_and_edit_in_place(self):
        cloud = {"id": 10, "username": "bridge"}
        calls = []
        async def request(method, data):
            calls.append((method, data))
            if method == "getMe":
                return cloud.copy()
            cloud.update(data)
            return True
        self.bridge._cloud_settings_request = request
        update = self.command_update("/settings")
        update.effective_message.reply_text = AsyncMock()
        await self.bridge.settings(update, None)
        markup = update.effective_message.reply_text.await_args.kwargs["reply_markup"]
        self.assertEqual([row[0].text for row in markup.inline_keyboard], [
            "⬜ Показывать работу вживую", "⬜ Ветки по сессиям", "⬜ 🔒 Боковая панель веток",
            "✅ Нижняя клавиатура сессий"])
        self.assertEqual([row[0].callback_data for row in markup.inline_keyboard], [
            "settings:live:1", "settings:topics:1", "settings:unavailable", "settings:keyboard:0"])
        for key, field in (("topics", "has_topics_enabled"), ("sidebar", "has_topic_sidebar")):
            click = self.settings_update(key + ":1")
            before = len(calls)
            await asyncio.gather(self.bridge.callback(click, None), self.bridge.callback(click, None))
            self.assertEqual(calls[before:], [("setMySettings", {field: True, "allows_users_to_create_topics": False}),
                                          ("getMe", {})])
            self.assertEqual(click.callback_query.edit_message_text.await_count, 2)
        self.assertTrue(self.bridge.topics.enabled)
        self.assertTrue(self.bridge.topics.sidebar)
        click = self.settings_update("live:1")
        await self.bridge.callback(click, None)
        self.assertTrue(self.bridge.state.work_view_enabled())
        click.callback_query.edit_message_text.assert_awaited_once()
        click = self.settings_update("topics:0")
        await self.bridge.callback(click, None)
        self.assertFalse(self.bridge.topics.enabled)
        count = len(calls)
        await self.bridge.callback(self.settings_update("sidebar:0"), None)
        self.assertEqual(len(calls), count)

    async def test_legacy_settings_button_refreshes_without_toggling(self):
        self.bridge._cloud_settings_request = AsyncMock()
        click = self.settings_update("topics")
        await self.bridge.callback(click, None)
        self.bridge._cloud_settings_request.assert_not_awaited()
        markup = click.callback_query.edit_message_text.await_args.kwargs["reply_markup"]
        self.assertEqual(markup.inline_keyboard[1][0].callback_data, "settings:topics:1")

    async def test_settings_redrawn_after_write_if_confirmation_fails(self):
        self.bridge._cloud_settings_request = AsyncMock(side_effect=[True, OSError()])
        click = self.settings_update("topics:1")
        await self.bridge.callback(click, None)
        markup = click.callback_query.edit_message_text.await_args.kwargs["reply_markup"]
        self.assertEqual(markup.inline_keyboard[1][0].callback_data, "settings:topics:0")
        self.assertTrue(self.bridge.topics.enabled)

    async def test_settings_reject_nonowner_and_keep_state_on_cloud_error(self):
        self.bridge._cloud_settings_request = AsyncMock(side_effect=OSError())
        for key in ("topics:1", "keyboard:0", "live:1"):
            update = self.settings_update(key, owner=False)
            await self.bridge.settings(update, None)
            await self.bridge.callback(update, None)
            self.assertEqual(update.effective_message.replies, [])
            update.callback_query.edit_message_text.assert_not_awaited()
        self.assertTrue(self.bridge.state.session_keyboard_enabled())
        self.assertFalse(self.bridge.state.work_view_enabled())
        self.bridge._cloud_settings_request.assert_not_awaited()
        click = self.settings_update("topics:1")
        await self.bridge.callback(click, None)
        click.callback_query.edit_message_text.assert_not_awaited()
        self.assertTrue(click.callback_query.answer.await_args.args[0])
        self.assertFalse(self.bridge.topics.enabled)

    async def test_off_on_restores_keyboard_without_intermediate_poll(self):
        await self.bridge._sync_session_keyboard(self.bot)
        await self.bridge.off(self.command_update("/off"), None)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertEqual(record["signature"], "")
        self.bridge._show_history = AsyncMock()
        await self.bridge.on(self.command_update("/on"), None)
        self.assertEqual(len(self.bot.sent), 2)
        self.assertIsInstance(self.bot.sent[-1]["reply_markup"], ReplyKeyboardMarkup)

    async def test_on_waits_for_inflight_keyboard_removal(self):
        await self.bridge._sync_session_keyboard(self.bot)
        started, release = asyncio.Event(), asyncio.Event()
        off_update = self.command_update("/off")

        async def remove_keyboard(*args, **kwargs):
            started.set()
            await release.wait()

        off_update.effective_message.reply_text = remove_keyboard
        off_task = asyncio.create_task(self.bridge.off(off_update, None))
        await asyncio.wait_for(started.wait(), 1)
        self.bridge._show_history = AsyncMock()
        on_task = asyncio.create_task(self.bridge.on(self.command_update("/on"), None))
        await asyncio.sleep(0)
        self.assertEqual(len(self.bot.sent), 1)
        release.set()
        await asyncio.wait_for(asyncio.gather(off_task, on_task), 1)
        self.assertEqual(len(self.bot.sent), 2)
        self.assertIsInstance(self.bot.sent[-1]["reply_markup"], ReplyKeyboardMarkup)

    async def test_start_forces_publication(self):
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.sessions = AsyncMock()
        await self.bridge.start(self.command_update("/start"), None)
        self.assertEqual(len(self.bot.sent), 2)

    async def test_rejected_new_recipient_is_not_published_and_recovers_after_restart(self):
        for error in (BadRequest("rejected"), Forbidden("forbidden"), NetworkError("unknown")):
            with self.subTest(error=type(error).__name__):
                self.bridge.state.set_active_session("kt-1")
                await self.bridge._sync_session_keyboard(self.bot, force=True)
                old_signature = json.loads(self.bridge.state.get_setting("session_keyboard"))["signature"]
                self.bridge.state.set_active_session("vp-2")
                original_send = self.bot.send_message
                self.bot.send_message = AsyncMock(side_effect=error)
                await self.bridge._sync_session_keyboard(self.bot)
                record = json.loads(self.bridge.state.get_setting("session_keyboard"))
                self.assertEqual(record["signature"], old_signature)
                self.assertEqual(record["delivery"], "uncertain" if isinstance(error, NetworkError) and not isinstance(error, BadRequest) else "rejected")
                record["retry_at"] = 0
                self.bridge.state.set_setting("session_keyboard", json.dumps(record))
                config = self.bridge.config
                self.bridge.state.close()
                self.bridge = Bridge(config)
                self.bridge.starling = self.starling
                self.bridge.active_sessions_cache = self.starling.sessions
                self.bot.send_message = original_send
                await self.bridge._sync_session_keyboard(self.bot)
                self.assertIn("▶ weather", self.labels(self.bot.sent[-1]))

    async def test_keyboard_marks_only_the_recipient(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 1)
        sent = self.bot.sent[0]
        self.assertEqual(self.labels(sent), ["▶ orchard", "○ weather"])
        markup = sent["reply_markup"]
        self.assertTrue(markup.is_persistent)
        self.assertTrue(markup.resize_keyboard)
        self.assertIn("orchard", markup.input_field_placeholder)
        self.assertTrue(sent["disable_notification"])
        self.assertIn("orchard", sent["text"])
        # A Reply to the keyboard message goes to the recipient it names.
        self.assertEqual(self.bridge.state.route_for_message(101), "kt-1")

    async def test_busy_idle_changes_do_not_redraw(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.active_sessions_cache = [
            session("kt-1", "orchard", status="busy"),
            session("vp-2", "weather"),
        ]
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 1)

    async def test_activity_updates_status_and_sessions_without_republishing_keyboard(self):
        await self.bridge._sync_session_keyboard(self.bot)
        turn = SimpleNamespace(agents={}, started=time.time(),
                               generation="one")
        self.bridge.work_cards.turns["kt-1"] = turn
        await self.bridge._sync_session_keyboard(self.bot)
        turn.agents["agent-id"] = "🤖 Explore · Read"
        self.assertFalse(self.bridge.state.work_view_enabled())
        text, _ = self.bridge._sessions_view(self.starling.sessions)
        self.assertIn("⏳ orchard", text)
        self.assertIn("🤖 Explore", text)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertIn("▶ orchard", self.labels(self.bot.sent[-1]))
        self.bridge._reply_session = AsyncMock()
        update = SimpleNamespace(effective_user=SimpleNamespace(id=1),
                                 effective_chat=SimpleNamespace(id=42, type="private"),
                                 effective_message=SimpleNamespace(reply_to_message=None))
        self.bridge._resolve_target = AsyncMock(return_value="kt-1")
        await self.bridge.status(update, None)
        overview = self.bridge._reply_session.await_args.args[2]
        self.assertIn("🤖 Explore", overview)
        self.assertIn("weather", overview)
        self.starling.sessions[0]["claude"]["status"] = "waiting"
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.work_cards.turns.clear()
        self.starling.sessions[0]["claude"]["status"] = "idle"
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(self.bot.deleted, [])

    async def test_new_session_redraws_and_removes_the_old_keyboard(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.active_sessions_cache.append(session("ai-3", "atlas"))
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 2)
        self.assertEqual(
            self.labels(self.bot.sent[1]), ["○ atlas", "▶ orchard", "○ weather"]
        )
        self.assertEqual(self.bot.deleted, [101])

    async def test_tap_switches_without_sending_a_prompt(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        message = await self.tap("○ weather")
        self.assertEqual(self.bridge.state.active_session(), "vp-2")
        self.assertEqual(self.starling.prompts, [])
        self.assertTrue(message.deleted)
        self.assertEqual(self.labels(self.bot.sent[-1]), ["○ orchard", "▶ weather"])
        self.assertIn("weather", self.bot.sent[-1]["reply_markup"].input_field_placeholder)
        self.assertEqual(self.bot.deleted, [101])

    async def test_old_generation_keeps_its_session_after_selection_and_rename(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        old_label = self.labels(self.bot.sent[-1])[1]
        await self.tap(old_label)
        self.starling.sessions[1]["title"] = "renamed"
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        await self.bridge._sync_session_keyboard(self.bot)
        # Two redraws later, an already visible button still means vp-2.
        await self.tap(old_label)
        self.assertEqual(self.bridge.state.active_session(), "vp-2")
        self.assertEqual(self.starling.prompts, [])

    async def test_expired_history_is_rejected_without_prompt(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        old_label = self.labels(self.bot.sent[-1])[1]
        for title in ("renamed once", "renamed twice", "renamed thrice"):
            self.starling.sessions[1]["title"] = title
            self.bridge.active_sessions_cache = list(self.starling.sessions)
            await self.bridge._sync_session_keyboard(self.bot)
        self.bridge._route_prompt = AsyncMock()
        for reply_to in (None, 900):
            message = await self.tap(old_label, reply_to=reply_to)
            self.bridge._route_prompt.assert_not_awaited()
            self.assertIn("устарела", message.replies[0])

    async def test_forced_redraws_do_not_evict_recent_labels(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        old_label = self.labels(self.bot.sent[-1])[1]
        self.starling.sessions[1]["title"] = "renamed"
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        await self.bridge._sync_session_keyboard(self.bot)
        for _ in range(4):
            await self.bridge._sync_session_keyboard(self.bot, force=True)
        await self.tap(old_label)
        self.assertEqual(self.bridge.state.active_session(), "vp-2")

    async def test_tap_on_a_gone_session_is_not_a_prompt(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.starling.sessions = [session("kt-1", "orchard")]
        message = await self.tap("○ weather")
        self.assertEqual(self.bridge.state.active_session(), "kt-1")
        self.assertEqual(self.starling.prompts, [])
        self.assertIn("нет", message.replies[0])
        self.assertEqual(self.labels(self.bot.sent[-1]), ["▶ orchard"])

    async def test_ordinary_text_is_not_a_tap(self) -> None:
        message = TapMessage(self.bot, "weather")
        update = SimpleNamespace(effective_message=message)
        self.assertFalse(await self.bridge._session_key_pressed(update, "weather"))
        self.assertFalse(
            await self.bridge._session_key_pressed(update, "○ weather\nи ещё строка")
        )

    async def test_confirmed_dead_recipient_switches_to_a_live_session(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.state.set_setting("title:kt-1", "orchard")
        self.starling.sessions = [session("vp-2", "weather")]
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertGreater(self.starling.list_calls, 0)
        self.assertEqual(self.bridge.state.active_session(), "vp-2")
        self.assertEqual(self.labels(self.bot.sent[-1]), ["▶ weather"])
        self.assertIn("«orchard» закрыта", self.bot.sent[-1]["text"])

    async def test_no_live_sessions_removes_the_keyboard(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.starling.sessions = []
        self.bridge.active_sessions_cache = []
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertIsInstance(self.bot.sent[-1]["reply_markup"], ReplyKeyboardRemove)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 2)

    async def test_uncertain_send_is_persisted_and_retried_after_deadline(self) -> None:
        self.bot.fail = True
        await self.bridge._sync_session_keyboard(self.bot)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertEqual(record["delivery"], "uncertain")
        self.assertIn("○ weather", record["labels"])
        self.bot.fail = False
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.assertEqual(self.bot.sent, [])
        self.bridge.session_keyboard_retry_at = 0.0
        record["retry_at"] = 0
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 1)
        self.assertEqual(json.loads(self.bridge.state.get_setting("session_keyboard"))["delivery"], "confirmed")

    async def test_duplicate_and_truncated_titles_keep_stable_identity(self) -> None:
        prefix = "same project " * 4
        self.starling.sessions = [
            session("a-shared", prefix + "A"),
            session("b-shared", prefix + "B"),
            session("c-shared", prefix + "B"),
            session("d-shared", prefix + "B"),
        ]
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        self.bridge.state.set_active_session("a-shared")
        await self.bridge._sync_session_keyboard(self.bot)
        original = self.labels(self.bot.sent[-1])
        self.assertEqual(len(set(original)), 4)
        for label, info in zip(original, self.starling.sessions):
            self.assertIn(prefix[:40], label)
            self.assertTrue(label.count(" · ") <= 1)
        await self.tap(original[1])
        # The old unselected label must continue to mean B after B is selected.
        await self.tap(original[1])
        self.assertEqual(self.bridge.state.active_session(), "b-shared")
        self.assertEqual(self.bot.sent[-1]["text"], "В этой сессии ещё нет ответов Claude.")
        keyboard = next(sent for sent in reversed(self.bot.sent) if "reply_markup" in sent)
        current = self.labels(keyboard)
        self.assertEqual([label[2:] for label in original], [label[2:] for label in current])
        await self.tap(original[2])
        self.assertEqual(self.bridge.state.active_session(), "c-shared")

    async def test_unknown_prefixed_text_uses_normal_and_reply_routes(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge._route_prompt = AsyncMock()
        self.bridge.state.remember_route(900, "vp-2")
        for text in ("○ проверить резервную копию", "▶ проверить резервную копию"):
            for reply_to, target in ((None, "kt-1"), (900, "vp-2")):
                with self.subTest(text=text, reply_to=reply_to):
                    self.bridge._route_prompt.reset_mock()
                    message = await self.tap(text, reply_to=reply_to)
                    self.bridge._route_prompt.assert_awaited_once()
                    call = self.bridge._route_prompt.await_args
                    self.assertEqual(call.args[1:], (target, text))
                    self.assertEqual(call.kwargs, {"switch_active": reply_to is None})
                    self.assertFalse(message.deleted)
                    self.assertEqual(message.replies, [])

    async def test_reply_to_known_button_still_selects_without_prompt(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        label = self.labels(self.bot.sent[-1])[1]
        self.bridge.state.remember_route(900, "kt-1")
        self.bridge._route_prompt = AsyncMock()
        message = await self.tap(label, reply_to=900)
        self.bridge._route_prompt.assert_not_awaited()
        self.assertEqual(self.bridge.state.active_session(), "vp-2")
        self.assertTrue(message.deleted)

    async def test_only_exact_button_text_switches(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        label = self.labels(self.bot.sent[-1])[1]
        target = json.loads(self.bridge.state.get_setting("session_keyboard"))["labels"][label]
        self.bridge._route_prompt = AsyncMock()
        # Telegram never sends edge spaces of a tapped label: they never make it a prompt.
        await self.tap(" " + label + " ")
        self.bridge._route_prompt.assert_not_awaited()
        self.assertEqual(self.bridge.state.active_session(), target)
        await self.tap(label + " и ещё текст")
        self.bridge._route_prompt.assert_awaited_once()

    async def test_pending_question_blocks_switch_and_names_actual_recipient(self) -> None:
        for kind in ("ask_user_question", "elicitation"):
            with self.subTest(kind=kind):
                self.bridge.state.set_active_session("kt-1")
                self.bridge.state.set_pending_question({
                    "expires_at": time.time() + 300, "event_id": "question-1", "session_id": "kt-1", "kind": kind,
                })
                await self.bridge._sync_session_keyboard(self.bot, force=True)
                message = await self.tap("○ weather")
                self.assertEqual(self.bridge.state.active_session(), "kt-1")
                self.assertEqual(self.starling.prompts, [])
                self.assertTrue(message.replies)
                self.assertIn("kt-1", message.replies[0])
                self.assertEqual(self.bridge.state.pending_question()["session_id"], "kt-1")
                self.assertIn("▶ orchard", self.labels(self.bot.sent[-1]))

    async def test_pending_question_names_answer_target_but_highlights_file_target(self) -> None:
        self.bridge.state.set_active_session("vp-2")
        self.bridge.state.set_pending_question({
            "expires_at": time.time() + 300, "event_id": "question-1", "session_id": "kt-1", "kind": "ask_user_question",
        })
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.labels(self.bot.sent[-1]), ["○ orchard", "▶ weather"])
        self.assertIn("kt-1", self.bot.sent[-1]["text"])
        self.assertIn("weather", self.bot.sent[-1]["text"])
        self.assertIn("weather", self.bot.sent[-1]["reply_markup"].input_field_placeholder)
        self.assertEqual(self.bridge.state.route_for_message(101), "vp-2")

    async def test_reply_to_other_session_takes_priority_over_question(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.state.remember_route(900, "vp-2")
        self.bridge._advance_question = AsyncMock()
        self.bridge._finish_elicitation = AsyncMock()
        self.bridge._route_prompt = AsyncMock()
        for kind, text in (("ask_user_question", "○ answer"), ("elicitation", '{"answer": "yes"}')):
            payload = {"expires_at": time.time() + 300, "event_id": "question-1", "session_id": "kt-1", "kind": kind}
            self.bridge.state.set_pending_question(payload)
            self.bridge._route_prompt.reset_mock()
            await self.tap(text, reply_to=900)
            self.assertEqual(self.bridge._route_prompt.await_args.args[1:], ("vp-2", text))
        self.bridge._advance_question.assert_not_awaited()
        self.bridge._finish_elicitation.assert_not_awaited()
        self.assertEqual(self.bridge.state.active_session(), "kt-1")

    async def test_known_label_reply_is_button_and_names_pending_recipient(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        payload = {"expires_at": time.time() + 300, "event_id": "question-1", "session_id": "kt-1", "kind": "ask_user_question"}
        self.bridge.state.set_pending_question(payload)
        self.bridge._remember_question_route(900, payload)
        self.bridge._advance_question = AsyncMock()
        label = "○ weather"
        message = await self.tap(label, reply_to=900)
        self.bridge._advance_question.assert_not_awaited()
        self.assertIn("kt-1", message.replies[0])
        self.assertIn("Ответ без Reply", message.replies[0])
        self.assertEqual(self.bridge.state.active_session(), "kt-1")

    async def test_muted_tap_does_not_switch_or_promise_delivery(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.state.set_setting("muted", "1")
        message = await self.tap("○ weather")
        self.assertEqual(self.bridge.state.active_session(), "kt-1")
        self.assertEqual(self.starling.prompts, [])
        self.assertIn("выключен", message.replies[0])
        self.assertEqual(len(self.bot.sent), 1)

    async def test_incomplete_snapshot_and_recovery_preserve_recipient(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge.active_sessions_cache = [session("vp-2", "weather")]
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertGreater(self.starling.list_calls, 0)
        self.assertEqual(self.bridge.state.active_session(), "kt-1")
        self.assertIn("▶ orchard", self.labels(self.bot.sent[-1]))
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bridge.state.active_session(), "kt-1")

    async def test_failed_confirmation_preserves_visible_recipient_until_recovery(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.starling.list_error = OSError("temporary snapshot failure")
        self.bridge.active_sessions_cache = [session("vp-2", "weather")]
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bridge.state.active_session(), "kt-1")
        selected = [label for label in self.labels(self.bot.sent[-1]) if label.startswith("▶ ")]
        self.assertEqual(selected, [])
        self.assertIn("остановлена", self.bot.sent[-1]["text"])
        self.starling.list_error = None
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bridge.state.active_session(), "kt-1")
        self.assertIn("▶ orchard", self.labels(self.bot.sent[-1]))

    async def test_failed_confirmation_keeps_next_text_on_original_recipient(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.starling.list_error = OSError("temporary snapshot failure")
        self.bridge._route_prompt = AsyncMock()
        for snapshot in ([session("vp-2", "weather")], []):
            with self.subTest(snapshot=snapshot):
                self.bridge.state.set_active_session("kt-1")
                self.bridge.active_sessions_cache = snapshot
                self.bridge.active_sessions_refreshed_at = time.monotonic()
                await self.bridge._sync_session_keyboard(self.bot)
                self.assertEqual(self.bridge.state.active_session(), "kt-1")
                self.bridge._route_prompt.reset_mock()
                message = await self.tap("continue the original task")
                self.bridge._route_prompt.assert_awaited_once()
                self.assertEqual(
                    self.bridge._route_prompt.await_args.args[1:],
                    ("kt-1", "continue the original task"),
                )
                self.assertEqual(self.bridge.state.active_session(), "kt-1")
                self.assertEqual(message.replies, [])

    async def test_question_or_off_while_waiting_for_session_lock_blocks_switch(self) -> None:
        class ObservedLock(asyncio.Lock):
            def __init__(self) -> None:
                super().__init__()
                self.waiting = asyncio.Event()

            async def acquire(self) -> bool:
                if self.locked():
                    self.waiting.set()
                return await super().acquire()

        for guard in ("ask_user_question", "elicitation", "off"):
            with self.subTest(guard=guard):
                self.bridge.state.clear_pending_question()
                self.bridge.state.set_setting("muted", "0")
                self.bridge.state.set_active_session("kt-1")
                await self.bridge._sync_session_keyboard(self.bot, force=True)
                sent_count = len(self.bot.sent)
                lock = ObservedLock()
                self.bridge.session_locks["vp-2"] = lock
                await lock.acquire()
                tap_task = asyncio.create_task(self.tap("○ weather"))
                try:
                    await asyncio.wait_for(lock.waiting.wait(), timeout=1)
                    self.assertFalse(tap_task.done())
                    if guard == "off":
                        self.bridge.state.set_setting("muted", "1")
                    else:
                        self.bridge.state.set_pending_question({
                            "expires_at": time.time() + 300, "event_id": "question-race", "session_id": "kt-1", "kind": guard,
                        })
                finally:
                    lock.release()
                    message = await asyncio.wait_for(tap_task, timeout=1)
                self.assertEqual(self.bridge.state.active_session(), "kt-1")
                self.assertEqual(self.starling.prompts, [])
                self.assertFalse(message.deleted)
                self.assertTrue(message.replies)
                if guard == "off":
                    self.assertIn("выключен", message.replies[0])
                    self.assertEqual(len(self.bot.sent), sent_count)
                else:
                    self.assertIn("kt-1", message.replies[0])
                    self.assertEqual(self.bridge.state.pending_question()["session_id"], "kt-1")
                for sent in self.bot.sent[sent_count:]:
                    self.assertNotIn("Сообщения идут в «weather", sent["text"])

    async def test_old_confirmation_cannot_overwrite_a_new_tap_selection(self) -> None:
        class ObservedLock(asyncio.Lock):
            def __init__(self) -> None:
                super().__init__()
                self.waiting = asyncio.Event()

            async def acquire(self) -> bool:
                if self.locked():
                    self.waiting.set()
                return await super().acquire()

        original_list = self.starling.list_sessions
        for failed_confirmation in (True, False):
            with self.subTest(failed_confirmation=failed_confirmation):
                self.starling.sessions = [
                    session("kt-1", "orchard"),
                    session("vp-2", "weather"),
                    session("ai-3", "atlas"),
                ]
                self.bridge.active_sessions_cache = list(self.starling.sessions)
                self.bridge.state.set_active_session("kt-1")
                await self.bridge._sync_session_keyboard(self.bot, force=True)
                self.bridge.active_sessions_cache = [session("vp-2", "weather")]
                confirmation_started = asyncio.Event()
                release_confirmation = asyncio.Event()
                calls = 0

                async def list_sessions(*, active_only=False):
                    nonlocal calls
                    calls += 1
                    if calls == 1:
                        confirmation_started.set()
                        await release_confirmation.wait()
                        if failed_confirmation:
                            raise OSError("old confirmation failed")
                        return [session("vp-2", "weather")]
                    return [session("vp-2", "weather"), session("ai-3", "atlas")]

                self.starling.list_sessions = list_sessions
                keyboard_lock = ObservedLock()
                self.bridge.session_keyboard_lock = keyboard_lock
                sync_task = asyncio.create_task(self.bridge._sync_session_keyboard(self.bot))
                tap_task = None
                try:
                    await asyncio.wait_for(confirmation_started.wait(), timeout=1)
                    tap_task = asyncio.create_task(self.tap("○ atlas"))
                    await asyncio.wait_for(keyboard_lock.waiting.wait(), timeout=1)
                    self.assertEqual(self.bridge.state.active_session(), "ai-3")
                    self.assertFalse(tap_task.done())
                finally:
                    release_confirmation.set()
                    tasks = [sync_task] + ([tap_task] if tap_task is not None else [])
                    try:
                        await asyncio.wait_for(asyncio.gather(*tasks), timeout=1)
                    finally:
                        self.starling.list_sessions = original_list
                self.assertEqual(self.bridge.state.active_session(), "ai-3")
                self.assertIn("ai-3", {item["id"] for item in self.bridge.active_sessions_cache})
                self.assertIn("▶ atlas", self.labels(self.bot.sent[-1]))
                self.bridge._route_prompt = AsyncMock()
                await self.tap("continue newly selected task")
                self.bridge._route_prompt.assert_awaited_once()
                self.assertEqual(
                    self.bridge._route_prompt.await_args.args[1:],
                    ("ai-3", "continue newly selected task"),
                )

    async def test_selected_ninth_session_is_visible(self) -> None:
        self.starling.sessions = [session(f"s-{index}", f"project {index}") for index in range(10)]
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        self.bridge.state.set_active_session("s-9")
        await self.bridge._sync_session_keyboard(self.bot)
        labels = self.labels(self.bot.sent[-1])
        self.assertEqual(len(labels), 10)
        self.assertIn("▶ project 9", labels)
        self.assertIn("project 9", self.bot.sent[-1]["text"])
        self.assertEqual(self.bridge.state.route_for_message(101), "s-9")

    async def test_empty_keyboard_message_is_recorded_and_deleted_on_recovery(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.starling.sessions = []
        self.bridge.active_sessions_cache = []
        await self.bridge._sync_session_keyboard(self.bot)
        saved = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertEqual(saved["message_id"], 102)
        self.starling.sessions = [session("kt-1", "orchard")]
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.deleted, [101, 102])
        self.assertEqual(len(self.bot.sent), 3)

    async def test_failed_deletion_is_persisted_and_retried_without_redraw(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bot.fail_delete.add(101)
        self.bridge.active_sessions_cache.append(session("ai-3", "atlas"))
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.deleted, [101])
        self.assertEqual(len(self.bot.sent), 2)
        # A failed cleanup is recorded in durable settings for the next sync.
        persisted = self.bridge.state.get_setting("session_keyboard")
        self.assertIn("101", persisted)
        self.bot.fail_delete.clear()
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        record["delete_retry_at"] = 0
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        config = self.bridge.config
        sessions = list(self.bridge.active_sessions_cache)
        self.bridge.state.close()
        self.bridge = Bridge(config)
        self.bridge.starling = self.starling
        self.bridge.active_sessions_cache = sessions
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.deleted, [101, 101])
        self.assertEqual(len(self.bot.sent), 2)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.deleted, [101, 101])

    async def test_failed_empty_message_deletion_retries_alongside_new_keyboard(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.starling.sessions = []
        self.bridge.active_sessions_cache = []
        await self.bridge._sync_session_keyboard(self.bot)
        self.bot.fail_delete.add(102)
        self.starling.sessions = [session("kt-1", "orchard")]
        self.bridge.active_sessions_cache = list(self.starling.sessions)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.deleted, [101, 102])
        self.bot.fail_delete.clear()
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        record["delete_retry_at"] = 0
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.deleted, [101, 102, 102])
        self.assertEqual(len(self.bot.sent), 3)

    async def test_legacy_and_unknown_protocol_labels_are_always_actions(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        self.bridge._route_prompt = AsyncMock()
        for label in ("○ ancient title · gone-123",):
            for reply_to in (None, 900):
                message = await self.tap(label, reply_to=reply_to)
                self.assertIn("устарела", message.replies[0])
        self.bridge._route_prompt.assert_not_awaited()

    async def test_forced_sync_republishes_unchanged_keyboard(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.assertEqual(len(self.bot.sent), 2)
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 2)

    async def test_lost_send_reply_retains_visible_actions_after_restart(self) -> None:
        original_send = self.bot.send_message

        async def lost_reply(**kwargs):
            await original_send(**kwargs)
            raise NetworkError("response lost after acceptance")

        self.bot.send_message = lost_reply
        await self.bridge._sync_session_keyboard(self.bot)
        label = self.labels(self.bot.sent[-1])[1]
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertEqual(record["delivery"], "uncertain")
        self.assertIn(label, record["labels"])
        config = self.bridge.config
        self.bridge.state.close()
        self.bridge = Bridge(config)
        self.bridge.starling = self.starling
        self.bridge._cache_live_sessions(self.starling.sessions)
        self.bot.send_message = original_send
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.assertEqual(len(self.bot.sent), 1)
        await self.tap(label)
        self.assertEqual(self.bridge.state.active_session(), "vp-2")
        self.assertEqual(self.starling.prompts, [])

    async def test_restart_during_send_treats_prepared_publication_as_uncertain(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        record.update(delivery="prepared", signature="old-publication")
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.assertEqual(len(self.bot.sent), 1)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertEqual(record["delivery"], "uncertain")
        record["retry_at"] = 0
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        self.bridge.session_keyboard_retry_at = 0
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(len(self.bot.sent), 2)

    async def test_retry_after_stops_cleanup_and_forced_publications(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        record["pending_delete_ids"] = [50, 51, 52]
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        calls = []

        async def limited_delete(**kwargs):
            calls.append(kwargs["message_id"])
            raise RetryAfter(123)

        self.bot.delete_message = limited_delete
        self.bridge.active_sessions_cache.append(session("new-3", "new"))
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.assertEqual(calls, [50])
        self.assertEqual(len(self.bot.sent), 1)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertGreater(record["retry_at"], time.time() + 120)
        self.assertEqual(record["pending_delete_ids"], [50, 51, 52])

    async def test_send_retry_after_is_retryable_only_after_deadline(self) -> None:
        self.bot.send_message = AsyncMock(side_effect=RetryAfter(123))
        await self.bridge._sync_session_keyboard(self.bot)
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.assertEqual(self.bot.send_message.await_count, 1)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertEqual(record["delivery"], "rejected")
        self.assertGreater(record["retry_at"], time.time() + 120)
        record["retry_at"] = 0
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        self.bridge.session_keyboard_retry_at = 0
        self.bot.send_message = AsyncMock(return_value=SimpleNamespace(message_id=900))
        await self.bridge._sync_session_keyboard(self.bot, force=True)
        self.bot.send_message.assert_awaited_once()

    async def test_cleanup_is_bounded_and_permanent_errors_are_terminal(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        record["pending_delete_ids"] = list(range(1, 201))
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        self.bot.delete_message = AsyncMock(side_effect=BadRequest("message can't be deleted"))
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.delete_message.await_count, 8)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        self.assertEqual(len(record["pending_delete_ids"]), 56)
        self.assertNotIn(137, record["pending_delete_ids"])

    async def test_cleanup_transient_errors_have_bounded_retries(self) -> None:
        await self.bridge._sync_session_keyboard(self.bot)
        record = json.loads(self.bridge.state.get_setting("session_keyboard"))
        record["pending_delete_ids"] = [20]
        self.bridge.state.set_setting("session_keyboard", json.dumps(record))
        self.bot.delete_message = AsyncMock(side_effect=NetworkError("down"))
        for _ in range(5):
            record = json.loads(self.bridge.state.get_setting("session_keyboard"))
            record["delete_retry_at"] = 0
            self.bridge.state.set_setting("session_keyboard", json.dumps(record))
            await self.bridge._sync_session_keyboard(self.bot)
        self.assertEqual(self.bot.delete_message.await_count, 3)
        self.assertEqual(json.loads(self.bridge.state.get_setting("session_keyboard"))["pending_delete_ids"], [])

    async def test_off_during_send_repairs_promise_and_removes_keyboard(self) -> None:
        started, release = asyncio.Event(), asyncio.Event()
        original_send = self.bot.send_message

        async def paused_send(**kwargs):
            if not started.is_set():
                started.set()
                await release.wait()
            return await original_send(**kwargs)

        self.bot.send_message = paused_send
        task = asyncio.create_task(self.bridge._sync_session_keyboard(self.bot))
        await asyncio.wait_for(started.wait(), 1)
        self.bridge.state.set_setting("muted", "1")
        release.set()
        await asyncio.wait_for(task, 1)
        self.assertEqual(len(self.bot.sent), 2)
        self.assertIsInstance(self.bot.sent[-1]["reply_markup"], ReplyKeyboardRemove)
        self.assertIn("выключен", self.bot.sent[-1]["text"])
        self.assertIn(101, self.bot.deleted)

    async def test_question_during_send_repairs_recipient_and_event_version(self) -> None:
        started, release = asyncio.Event(), asyncio.Event()
        original_send = self.bot.send_message

        async def paused_send(**kwargs):
            if not started.is_set():
                started.set()
                await release.wait()
            return await original_send(**kwargs)

        self.bot.send_message = paused_send
        task = asyncio.create_task(self.bridge._sync_session_keyboard(self.bot))
        await asyncio.wait_for(started.wait(), 1)
        self.bridge.state.set_pending_question({
            "event_id": "q-race", "session_id": "vp-2", "kind": "ask_user_question",
            "index": 1, "expires_at": time.time() + 300,
        })
        release.set()
        await asyncio.wait_for(task, 1)
        self.assertEqual(len(self.bot.sent), 2)
        self.assertIn("вопрос", self.bot.sent[-1]["text"])
        self.assertIn("vp-2", self.bot.sent[-1]["text"])
        self.assertIn(101, self.bot.deleted)
        self.assertEqual(self.bridge.state.route_for_message(102), "kt-1")

    async def test_remaining_question_without_active_pointer_controls_keyboard(self) -> None:
        for event, target in (("q-a", "kt-1"), ("q-b", "vp-2")):
            self.bridge.state.set_pending_question({
                "event_id": event, "session_id": target, "kind": "ask_user_question",
                "expires_at": time.time() + 300,
            }, activate=event == "q-a")
        self.bridge.state.clear_pending_question("q-a")
        self.assertIsNone(self.bridge.state.pending_question())
        await self.bridge._sync_session_keyboard(self.bot)
        message = await self.tap("▶ orchard")
        self.assertIn("vp-2", message.replies[0])
        self.assertIn("Ответ без Reply", message.replies[0])
        self.assertIn("▶ orchard", self.labels(self.bot.sent[-1]))
        self.assertEqual(self.bridge.state.active_session(), "kt-1")

    async def test_multiple_questions_keyboard_requires_explicit_reply(self) -> None:
        for event, target in (("q-a", "kt-1"), ("q-b", "vp-2")):
            self.bridge.state.set_pending_question({
                "event_id": event, "session_id": target, "kind": "ask_user_question",
                "expires_at": time.time() + 300,
            })
        await self.bridge._sync_session_keyboard(self.bot)
        self.assertIn("▶ orchard", self.labels(self.bot.sent[-1]))
        message = await self.tap("○ weather")
        self.assertIn("нескольких", message.replies[0])
        self.assertIn("Reply", message.replies[0])
        self.assertEqual(self.bridge.state.active_session(), "kt-1")

    async def test_missing_cached_recipient_does_not_switch_before_keyboard_sync(self) -> None:
        self.bridge._cache_live_sessions([session("vp-2", "weather")])
        self.assertEqual(await self.bridge._live_target(), "kt-1")
        self.assertEqual(self.bridge.state.active_session(), "kt-1")



if __name__ == "__main__":
    unittest.main()
