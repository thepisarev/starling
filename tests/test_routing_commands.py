"""Command routing, voice dispatch and secret redaction regressions."""
from __future__ import annotations

import asyncio
import io
import json
import logging
import tempfile
import time
import traceback
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telegram.error import TelegramError

from starling.bot import Bridge, _install_secret_log_redaction
from starling.history import encoded_project_dir
import test_routing
from test_routing import FakeMessage
from test_attachment_queue import FakeBot


class CommandRoutingTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.root = Path(self.directory.name)
        self.bridge = Bridge(test_routing.RoutingTests.config(self.root))
        self.workspace = self.bridge.config.workspaces_dir
        self.workspace.mkdir()
        self.message = FakeMessage()
        self.message.message_id = 100
        self.message.chat = SimpleNamespace(send_action=AsyncMock())
        self.update = SimpleNamespace(
            effective_user=SimpleNamespace(id=1),
            effective_chat=SimpleNamespace(id=1, type="private"),
            effective_message=self.message,
        )
        self.session = {
            "id": "s-a", "title": "Project A", "active": True,
            "claude": {"sessionId": "uuid-a", "transcript": str(self.root / "a.jsonl")},
        }
        self.app = SimpleNamespace(bot=FakeBot())
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge.state.set_active_session("s-a")
        self.bridge._cache_live_sessions([self.session])
        self.bridge.starling = SimpleNamespace(
            inspect=AsyncMock(return_value=self.session),
            new_session=AsyncMock(return_value=self.session),
            rename=AsyncMock(), interrupt=AsyncMock(), stop=AsyncMock(), send=AsyncMock(),
            capture=AsyncMock(return_value="❯ "),
            list_sessions=AsyncMock(return_value=[self.session]),
        )

    async def asyncTearDown(self):
        await self.bridge._stop_voice_task()
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.directory.cleanup()

    def question(self, session_id="s-a", event_id="event-a"):
        payload = {
            "session_id": session_id, "event_id": event_id, "index": 0,
            "expires_at": time.time() + 300,
            "questions": [{"question": "Continue?"}], "answers": {},
        }
        self.bridge.state.set_pending_question(payload)
        return payload

    async def test_new_session_from_workspace_root_picker(self):
        (self.workspace / "sample-app").mkdir()
        await self.bridge.new(self.update, SimpleNamespace(args=[]))

        buttons = [row[0] for row in self.message.reply_markups[-1].inline_keyboard]
        self.assertTrue(any("sample-app" in button.text for button in buttons))
        roots = [button for button in buttons if "~/workspaces" in button.text]
        self.assertEqual(len(roots), 1)
        root = roots[0]
        action = self.bridge.state.consume_action(root.callback_data.removeprefix("action:"))
        await self.bridge._run_action(self.update, *action)

        self.assertEqual(self.bridge.starling.new_session.await_args.args[0], str(self.workspace.resolve()))
        self.assertIsNone(self.bridge.starling.new_session.await_args.kwargs["resume_uuid"])

    async def test_resume_workspace_root_history(self):
        session_uuid = "123e4567-e89b-42d3-a456-426614174000"
        encoded = encoded_project_dir(self.bridge.config.claude_projects_dir, self.workspace.resolve())
        encoded.mkdir(parents=True)
        (encoded / f"{session_uuid}.jsonl").write_text(
            json.dumps({"type": "user", "message": {"content": "Root dialogue"}}) + "\n",
            encoding="utf-8",
        )
        await self.bridge.resume(self.update, SimpleNamespace(args=[]))
        self.assertIn("Root dialogue", self.message.replies[-1])

        for expected in ("resume_project", "resume"):
            button = self.message.reply_markups[-1].inline_keyboard[0][0]
            action = self.bridge.state.consume_action(button.callback_data.removeprefix("action:"))
            self.assertEqual(action[0], expected)
            await self.bridge._run_action(self.update, *action)
        self.assertEqual(self.bridge.starling.new_session.await_args.args[0], str(self.workspace.resolve()))
        self.assertEqual(self.bridge.starling.new_session.await_args.kwargs["resume_uuid"], session_uuid)

    async def test_resume_keeps_worktree_session_cwd(self):
        worktree = self.root / "worktrees" / "sample-app" / "s-test"
        worktree.mkdir(parents=True)
        session_uuid = "123e4567-e89b-42d3-a456-426614174000"
        await self.bridge._run_action(
            self.update,
            "resume",
            {"path": str(worktree), "uuid": session_uuid},
        )
        self.assertEqual(self.bridge.starling.new_session.await_args.args[0], str(worktree.resolve()))
        self.assertEqual(self.bridge.starling.new_session.await_args.kwargs["resume_uuid"], session_uuid)

    async def test_launch_rejects_sibling_paths_and_symlinks_outside_roots(self):
        sibling = self.root / "workspaces-other"
        sibling.mkdir()
        alias = self.workspace / "external"
        alias.symlink_to(sibling, target_is_directory=True)

        await self.bridge.projects(self.update, None)
        buttons = self.message.reply_markups[-1].inline_keyboard
        self.assertFalse(any("external" in row[0].text for row in buttons))
        await self.bridge._run_action(
            self.update,
            "resume",
            {"path": str(alias), "uuid": "123e4567-e89b-42d3-a456-426614174000"},
        )
        self.bridge.starling.new_session.assert_not_awaited()

    async def test_session_command_messages_remember_reply_recipient(self):
        for command, args in (("rename", ["Renamed"]), ("stop", []),
                              ("interrupt", []), ("status", []),
                              ("context_info", []), ("keys", [])):
            with self.subTest(command=command):
                await getattr(self.bridge, command)(self.update, SimpleNamespace(args=args))
                self.assertEqual(self.bridge.state.route_for_message(len(self.message.replies)), "s-a")
        await self.bridge._connect_live_session(self.update, self.session)
        self.assertEqual(self.bridge.state.route_for_message(len(self.message.replies)), "s-a")
        await self.bridge._start_path(self.update, self.workspace, "project")
        self.assertEqual(self.bridge.state.route_for_message(len(self.message.replies)), "s-a")

    async def test_stopped_new_session_is_not_advertised_or_selected(self):
        self.bridge.starling.new_session.return_value = {"id": "s-dead"}
        self.bridge.starling.inspect.return_value = {"id": "s-dead", "active": False}
        await self.bridge._start_path(self.update, self.workspace, "project")
        self.assertEqual(self.bridge.state.active_session(), "s-a")
        self.assertIn("Не удалось запустить", self.message.replies[-1])

    async def test_unknown_reply_keeps_text_but_never_aims_a_command(self):
        self.message.reply_to_message = SimpleNamespace(message_id=998)
        self.bridge._route_prompt = AsyncMock()
        await self.bridge._handle_user_text(self.update, "do it")
        self.bridge._route_prompt.assert_awaited_once_with(
            self.update, "s-a", "[ответ на сообщение без текста]\ndo it", switch_active=False)
        await self.bridge.interrupt(self.update, None)
        await asyncio.gather(*self.bridge.control_tasks)
        self.bridge.starling.interrupt.assert_not_awaited()
        self.assertIn("Reply", "\n".join(self.message.replies))

    async def test_reply_to_b_does_not_answer_question_a(self):
        payload = self.question()
        self.bridge.state.remember_route(999, "s-b")
        self.message.reply_to_message = SimpleNamespace(message_id=999)
        self.bridge._route_prompt = AsyncMock()
        await self.bridge._handle_user_text(self.update, "for B")
        self.bridge._route_prompt.assert_awaited_once_with(
            self.update, "s-b", "for B", switch_active=False)
        self.assertEqual(self.bridge.state.pending_question("event-a"), payload)

    async def test_stale_event_reply_never_answers_new_event_in_same_session(self):
        payload = self.question(event_id="old-event")
        self.bridge._remember_question_route(999, payload)
        self.bridge.state.clear_pending_question("old-event")
        replacement = self.question(event_id="new-event")
        self.message.reply_to_message = SimpleNamespace(message_id=999)
        self.bridge._route_prompt = AsyncMock()
        await self.bridge._handle_user_text(self.update, "old answer")
        self.assertEqual(self.bridge.state.pending_question("new-event"), replacement)
        self.bridge._route_prompt.assert_not_awaited()
        self.assertIn("ответ не отправлен", self.message.replies[-1])

    async def test_stop_confirmation_preserves_selection_without_automatic_switch(self):
        await self.bridge._run_action(self.update, "stop", {"session_id": "s-a"})
        self.bridge.starling.stop.assert_awaited_once_with("s-a")
        self.assertEqual(self.bridge.state.active_session(), "s-a")
        self.assertEqual(self.bridge.state.route_for_message(len(self.message.replies)), "s-a")
        self.assertIn("Выбери получателя", self.message.replies[-1])

    async def test_voice_dispatch_is_bounded_and_does_not_block_interrupt(self):
        started, release = asyncio.Event(), asyncio.Event()
        async def save(bot, file_id, path):
            started.set()
            await release.wait()
            path.write_bytes(b"voice")
        self.bridge._save_telegram_file = save
        self.bridge.whisper.transcribe = AsyncMock(return_value="voice for A")
        self.bridge._route_prompt = AsyncMock()
        self.message.voice = SimpleNamespace(file_id="v", duration=1, file_size=5)
        await self.bridge.voice(self.update, self.app)
        worker = asyncio.create_task(self.bridge._process_attachment_queue(self.app))
        await asyncio.wait_for(started.wait(), 1)
        await self.bridge.interrupt(self.update, None)
        await asyncio.gather(*self.bridge.control_tasks)
        self.bridge.starling.interrupt.assert_awaited_once_with("s-a")
        self.bridge.whisper.transcribe.side_effect = ["first voice", "second voice"]
        self.message.message_id = 101
        await self.bridge.voice(self.update, self.app)
        self.assertEqual(len(self.bridge.state.attachment_items()), 2)
        self.assertFalse(any("распознаётся" in reply for reply in self.message.replies))
        self.bridge.state.set_active_session("s-b")
        self.bridge._route_prompt.assert_not_awaited()
        release.set()
        await worker
        await self.bridge._process_attachment_queue(self.app)
        calls = self.bridge.starling.send.await_args_list
        self.assertEqual({call.args[0] for call in calls}, {"s-a"})
        self.assertEqual("\n\n".join(call.args[1] for call in calls), "first voice\n\nsecond voice")
        self.assertEqual(self.bridge.state.active_session(), "s-b")

    async def test_voice_timeout_and_shutdown_remove_partial_download(self):
        started = asyncio.Event()
        async def save(bot, file_id, path):
            path.write_bytes(b"partial")
            started.set()
            await asyncio.Event().wait()
        self.bridge._save_telegram_file = save
        self.bridge._route_prompt = AsyncMock()
        self.message.voice = SimpleNamespace(file_id="v", duration=1, file_size=5)
        with patch("starling.bot.VOICE_DOWNLOAD_TIMEOUT", 0.02), patch("starling.bot.VOICE_RETRY_WINDOW", 0):
            await self.bridge.voice(self.update, self.app)
            for _ in range(3):
                await self.bridge._process_attachment_queue(self.app, force=True)
        self.assertIn("истекло", self.bridge.state.attachment_items()[0]["last_error"])
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "failed")
        self.assertFalse(list(self.bridge.config.inbox_dir.glob("voice-*")))
        started.clear()
        self.message.message_id = 101
        await self.bridge.voice(self.update, self.app)
        worker = asyncio.create_task(self.bridge._process_attachment_queue(self.app))
        self.bridge.attachment_tasks["s-a"] = worker
        await asyncio.wait_for(started.wait(), 1)
        await self.bridge._stop_attachment_tasks()
        self.assertFalse(list(self.bridge.config.inbox_dir.glob("voice-*")))
        self.bridge._route_prompt.assert_not_awaited()

    async def test_off_during_transcription_prevents_delivery(self):
        started, release = asyncio.Event(), asyncio.Event()
        async def save(bot, file_id, path):
            path.write_bytes(b"voice")
            started.set()
            await release.wait()
        self.bridge._save_telegram_file = save
        self.bridge.whisper.transcribe = AsyncMock(return_value="do work")
        self.bridge._route_prompt = AsyncMock()
        self.bridge._rebase_delivery_cursors = AsyncMock()
        self.message.voice = SimpleNamespace(file_id="v", duration=1, file_size=5)
        await self.bridge.voice(self.update, self.app)
        worker = asyncio.create_task(self.bridge._process_attachment_queue(self.app))
        await asyncio.wait_for(started.wait(), 1)
        await self.bridge.off(self.update, None)
        release.set()
        await worker
        self.bridge.starling.send.assert_not_awaited()
        self.assertTrue(self.bridge.state.has_pending_attachments("s-a"))
        self.bridge._route_prompt.assert_not_awaited()
        self.assertIn("выключен", self.message.replies[-1])

    async def test_download_exception_does_not_publish_secret_url(self):
        self.bridge.config = replace(self.bridge.config, telegram_api_base="http://localhost")
        bot = SimpleNamespace(get_file=AsyncMock(return_value=SimpleNamespace(file_path="voice/file.ogg")))
        dest = self.bridge.config.inbox_dir / "voice.ogg"
        with patch("starling.bot.asyncio.sleep", new=AsyncMock()), patch(
            "starling.bot._stream_http_file", new=AsyncMock(side_effect=RuntimeError(
                "https://api.telegram.org/file/bottest/voice/file.ogg"))
        ):
            try:
                await self.bridge._save_telegram_file(bot, "id", dest)
            except TelegramError as exc:
                rendered = "".join(traceback.format_exception(exc))
                self.assertNotIn("bottest", rendered)
                self.assertIsNone(exc.__cause__)
            else:
                self.fail("download should fail")


class SecretLoggingTests(unittest.TestCase):
    def test_propagated_child_and_chained_traceback_are_redacted(self):
        stream = io.StringIO()
        handler = logging.StreamHandler(stream)
        root = logging.getLogger()
        child = logging.getLogger("starling.secret-test.child")
        child.setLevel(logging.WARNING)
        secret = "123456:dummy-private-token"
        all_loggers = [root, *(value for value in logging.Logger.manager.loggerDict.values()
                              if isinstance(value, logging.Logger))]
        originals = {h: (h.formatter, h.filters[:]) for item in all_loggers for h in item.handlers}
        try:
            with patch.object(root, "handlers", [handler]):
                _install_secret_log_redaction(secret)
                try:
                    try:
                        raise RuntimeError(f"download https://api.telegram.org/file/bot{secret}/file")
                    except RuntimeError as cause:
                        raise TelegramError("outer " + secret) from cause
                except TelegramError:
                    child.exception("request token=%s", secret)
            output = stream.getvalue()
            self.assertNotIn(secret, output)
            self.assertIn("<token>", output)
            self.assertIn("Traceback", output)
            self.assertIn("direct cause", output)
        finally:
            for existing, (formatter, filters) in originals.items():
                existing.setFormatter(formatter)
                existing.filters = filters
