"""Exercise English copy at the Telegram boundary, including reply keyboards."""
import os
import tempfile
import unittest
import uuid
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.bot import Bridge
import test_questions
from test_session_keyboard import FakeBot, ListStarling, session


class EnglishInterfaceTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.enterContext(patch.dict(os.environ, BOT_LANG="en"))
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        config = replace(test_questions.QuestionTests.config(root), groq_api_key="", status_dir=root / "status")
        self.bridge = Bridge(config)
        self.addCleanup(self.bridge.state.close)
        self.bot = FakeBot()
        self.bridge.starling = ListStarling([session("s-one", "Orchard", status="busy")])
        self.bridge.state.set_owner_chat(42)
        self.bridge.state.set_active_session("s-one")
        self.context = SimpleNamespace(bot=self.bot)
        self.update = SimpleNamespace(
            effective_user=SimpleNamespace(id=1),
            effective_chat=SimpleNamespace(id=42, type="private"),
            effective_message=SimpleNamespace(
                get_bot=lambda: self.bot, reply_text=AsyncMock(), reply_to_message=None,
            ),
        )

    def assert_english(self, text, markup=None):
        self.assertTrue(text.strip())
        self.assertNotRegex(text, r"[\u0400-\u04ff]")
        if markup is None:
            return []
        rows = getattr(markup, "inline_keyboard", None) or getattr(markup, "keyboard", [])
        labels = [button.text for row in rows for button in row]
        for label in labels:
            self.assertNotRegex(label, r"[\u0400-\u04ff]")
        return labels

    async def test_start_sessions_and_input_placeholder(self):
        await self.bridge.start(self.update, self.context)
        welcome, sessions = self.update.effective_message.reply_text.await_args_list
        self.assert_english(welcome.args[0])
        self.assertIn("connected", welcome.args[0])
        labels = self.assert_english(sessions.args[0], sessions.kwargs["reply_markup"])
        self.assertIn("Refresh", labels)
        self.assertIn("Orchard", sessions.args[0])
        notice = self.bot.sent[-1]
        self.assert_english(notice["text"], notice["reply_markup"])
        self.assertEqual(notice["reply_markup"].input_field_placeholder, "Message → Orchard")

    async def test_question_and_permission(self):
        async def receive(name, tool, fields):
            event = {"hook_event_name": name, "tool_name": tool, "tool_input": fields, "_starling_id": "s-one"}
            await self.bridge._handle_event(self.context, str(uuid.uuid4()), event, titles={"s-one": "Orchard"})
            card = self.bot.sent[-1]
            return card["text"], self.assert_english(card["text"], card["reply_markup"])

        question, buttons = await receive("PreToolUse", "AskUserQuestion", {"questions": [{}]})
        self.assertIn("Orchard · Claude asks", question)
        self.assertEqual(buttons, ["Answer in text", "Cancel"])
        permission, buttons = await receive("PermissionRequest", "Read", {"file_path": "/tmp/example"})
        self.assertIn("Orchard", permission)
        self.assertEqual(buttons, ["Allow", "Deny"])

    async def test_voice_attachment_and_errors(self):
        message = self.update.effective_message
        message.voice = SimpleNamespace(file_id="voice")
        await self.bridge.voice(self.update, self.context)
        self.assertIn("text", message.reply_text.await_args.args[0])
        message.voice = None
        message.document = SimpleNamespace(file_name="brief.md", file_size=1 + self.bridge.config.max_attachment_bytes)
        await self.bridge.attachment(self.update, self.context)
        self.assertIn("brief.md", message.reply_text.await_args.args[0])
        self.bridge.starling.list_error = OSError("test failure")
        with self.assertLogs("starling.bot", level="ERROR"):
            await self.bridge.sessions(self.update, self.context)
        self.assertEqual(message.reply_text.await_count, 3)
        for call in message.reply_text.await_args_list:
            self.assert_english(call.args[0])

    async def test_attachment_failure_card(self):
        item = self.bridge.state.claim_attachment(
            10, "s-one", "/tmp/brief.md", "brief.md", "", file_id="doc", title="Orchard",
        )
        self.bridge.state.finish_attachment_download(item["id"], "Download failed", permanent=True)
        message = self.update.effective_message
        message.reply_text.return_value = SimpleNamespace(message_id=101)
        await self.bridge._update_attachment_summaries(self.bot, batch_id=item["batch_id"], reply_message=message)
        card = message.reply_text.await_args
        self.assertIn("Orchard", card.args[0])
        self.assertIn("Clear queue", self.assert_english(card.args[0], card.kwargs["reply_markup"]))

    def test_short_interrupt_commands_reach_the_interrupt_handler(self):
        application = self.bridge.build_application()
        routed = {}
        for group in application.handlers.values():
            for handler in group:
                for command in getattr(handler, "commands", ()):
                    routed[command] = getattr(handler.callback, "__func__", handler.callback)
        interrupt = type(self.bridge).interrupt
        for command in ("x", "esc", "interrupt"):
            with self.subTest(command=command):
                self.assertIs(routed.get(command), interrupt)

    async def test_command_menu(self):
        self.bridge.start_background = AsyncMock()
        self.bridge.watch = AsyncMock()
        application = self.bridge.build_application()
        menu = AsyncMock()
        app = SimpleNamespace(bot=SimpleNamespace(set_my_commands=menu),
                              update_queue=application.update_queue)
        await application.post_init(app)
        await self.bridge.watch_task
        for call in menu.await_args_list:
            commands = {entry.command: entry.description for entry in call.args[0]}
            self.assertIn("x", commands)
            self.assertIn("help", commands)
            self.assertIn("settings", commands)
            for description in commands.values():
                self.assert_english(description)
        self.assertTrue(menu.await_count)
