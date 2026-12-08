"""/cap: the terminal tail and its keys in one message that redraws itself."""
from __future__ import annotations

import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.bot import SCREEN_MAX_CHARS, Bridge
from starling.config import Config


class ScreenStarling:
    def __init__(self, panes):
        self.panes = list(panes)
        self.keys = []
        self.captures = 0

    async def inspect(self, session_id):
        return {"id": session_id, "active": True, "title": "work"}

    async def capture(self, session_id, lines=80):
        self.captures += 1
        return self.panes.pop(0) if len(self.panes) > 1 else self.panes[0]

    async def key(self, session_id, key):
        self.keys.append((session_id, key))


class Message:
    def __init__(self):
        self.sent = []

    async def reply_text(self, text, **kwargs):
        self.sent.append((text, kwargs))
        return SimpleNamespace(message_id=len(self.sent))


class TerminalScreenTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.bridge = Bridge(Config(
            telegram_bot_token="test", allowed_user_id=1,
            starling_bin=Path("/bin/false"), data_dir=Path(directory.name) / "data",
            groq_api_key="test", groq_base_url="https://example.invalid",
            groq_model="test", max_voice_seconds=1200, max_voice_bytes=1024, poll_seconds=1,
        ))
        self.addCleanup(lambda: self.bridge.state.close())
        self.bridge.allowed = lambda update: True
        self.bridge._resolve_target = AsyncMock(return_value="s-one")
        self.message = Message()

    async def open_screen(self, panes, command="capture"):
        self.bridge.starling = ScreenStarling(panes)
        await getattr(self.bridge, command)(SimpleNamespace(effective_message=self.message), None)
        text, kwargs = self.message.sent[-1]
        return text, kwargs["reply_markup"]

    def payload(self, markup, label):
        for row in markup.inline_keyboard:
            for button in row:
                if button.text == label:
                    return self.bridge.state.consume_action(button.callback_data.removeprefix("action:"))
        raise AssertionError(f"no button {label}")

    def query(self):
        return SimpleNamespace(edit_message_text=AsyncMock(), edit_message_reply_markup=AsyncMock(),
                               message=SimpleNamespace(delete=AsyncMock()))

    async def press(self, markup, label):
        action, payload = self.payload(markup, label)
        self.assertEqual(action, "tui_screen")
        query = self.query()
        update = SimpleNamespace(callback_query=query, effective_message=self.message)
        with patch("starling.bot.asyncio.sleep", AsyncMock()):
            await self.bridge._screen_callback(update, payload)
        return query

    async def test_cap_shows_the_escaped_terminal_with_keys(self):
        text, markup = await self.open_screen(["❯ <prompt> & more"])
        self.assertEqual(text, "<pre>❯ &lt;prompt&gt; &amp; more</pre>")
        labels = [button.text for row in markup.inline_keyboard for button in row]
        for label in ("↑", "↓", "Enter", "Esc", "Tab", "1", "9"):
            self.assertIn(label, labels)
        self.assertEqual(self.message.sent[-1][1]["parse_mode"], "HTML")

    async def test_keys_and_capture_open_the_same_screen(self):
        cap_text, _ = await self.open_screen(["same screen"], "capture")
        keys_text, keys_markup = await self.open_screen(["same screen"], "keys")
        self.assertEqual(cap_text, keys_text)
        self.assertTrue(keys_markup.inline_keyboard)

    async def test_a_key_is_sent_once_and_the_same_message_redraws(self):
        _, markup = await self.open_screen(["› 1. Yes\n  2. No", "› 1. Yes\n  2. No", "done ❯"])
        query = await self.press(markup, "Enter")
        self.assertEqual(self.bridge.starling.keys, [("s-one", "Enter")])
        query.edit_message_text.assert_awaited_once()
        self.assertEqual(query.edit_message_text.await_args.args[0], "<pre>done ❯</pre>")
        self.assertIsNotNone(query.edit_message_text.await_args.kwargs["reply_markup"])
        # The pressed screen's whole key set is spent: no second press from it.
        self.assertIsNone(self.payload_or_none(markup, "Esc"))

    def payload_or_none(self, markup, label):
        try:
            return self.payload(markup, label)
        except AssertionError:
            return None

    async def test_a_slow_redraw_is_captured_again(self):
        _, markup = await self.open_screen(["before", "before", "before", "after"])
        query = await self.press(markup, "2")
        self.assertEqual(self.bridge.starling.keys, [("s-one", "2")])
        self.assertEqual(query.edit_message_text.await_args.args[0], "<pre>after</pre>")

    async def test_refresh_redraws_without_a_key(self):
        _, markup = await self.open_screen(["old", "new"])
        query = await self.press(markup, "🔄 Обновить")
        self.assertEqual(self.bridge.starling.keys, [])
        self.assertEqual(query.edit_message_text.await_args.args[0], "<pre>new</pre>")

    async def test_close_deletes_the_screen_and_sends_nothing(self):
        # 08.12 owner: "close" removes the screen message, not only its keys.
        _, markup = await self.open_screen(["screen"])
        query = await self.press(markup, "Закрыть")
        self.assertEqual(self.bridge.starling.keys, [])
        query.message.delete.assert_awaited_once()
        query.edit_message_text.assert_not_awaited()
        query.edit_message_reply_markup.assert_not_awaited()

    async def test_close_drops_the_keys_when_the_screen_cannot_be_deleted(self):
        from telegram.error import BadRequest
        _, markup = await self.open_screen(["screen"])
        action, payload = self.payload(markup, "Закрыть")
        query = self.query()
        query.message.delete.side_effect = BadRequest("Message can't be deleted")
        update = SimpleNamespace(callback_query=query, effective_message=self.message)
        await self.bridge._screen_callback(update, payload)
        query.edit_message_reply_markup.assert_awaited_once_with(reply_markup=None)

    async def test_a_tampered_key_is_refused(self):
        query = self.query()
        self.bridge.starling = ScreenStarling(["screen"])
        update = SimpleNamespace(callback_query=query, effective_message=self.message)
        await self.bridge._screen_callback(update, {"session_id": "s-one", "key": "C-c"})
        self.assertEqual(self.bridge.starling.keys, [])
        query.edit_message_text.assert_not_awaited()

    def test_a_long_pane_keeps_its_bottom(self):
        pane = "top line\n" + "x" * (SCREEN_MAX_CHARS * 2) + "\n❯ prompt"
        text = Bridge._screen_text(pane)
        self.assertTrue(text.endswith("❯ prompt</pre>"))
        self.assertNotIn("top line", text)
        self.assertLess(len(text), 4096)


if __name__ == "__main__":
    unittest.main()
