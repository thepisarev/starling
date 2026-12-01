"""A tapped session label arrives without edge spaces: it must still select the session."""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from starling.bot import Bridge
from starling.config import Config

TITLE = "Слушай, ну вот теперь, учитывая вот то, что было"  # 40th char is a space


class LabelEdges(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.bridge = Bridge(Config(
            telegram_bot_token="test", allowed_user_id=1,
            starling_bin=Path("/bin/false"), data_dir=root / "data",
            groq_api_key="test", groq_base_url="https://example.invalid", groq_model="test",
            max_voice_seconds=1200, max_voice_bytes=1024 * 1024, poll_seconds=1,
            claude_projects_dir=root, status_dir=root / "status",
        ))
        self.addCleanup(self.bridge.state.close)
        self.sessions = [{"id": "s-one", "active": True, "title": "olga"},
                         {"id": "s-two", "active": True, "title": TITLE}]

    def test_cut_label_has_no_trailing_space(self):
        buttons, _ = self.bridge._session_keyboard_view(self.sessions)
        label = dict((sid, text) for text, sid in buttons)["s-two"]
        self.assertEqual(label, label.rstrip())
        self.assertTrue(label.endswith("то,"))

    async def pressed(self, text, stored_label):
        self.bridge.state.set_setting("session_keyboard", json.dumps(
            {"labels": {stored_label: "s-two"}, "generations": [{stored_label: "s-two"}], "retired": []}))
        self.bridge.muted = lambda: True  # stop right after recognition
        message = SimpleNamespace(replies=[], get_bot=lambda: None)
        async def reply_text(value, **kwargs):
            message.replies.append(value)
        message.reply_text = reply_text
        update = SimpleNamespace(effective_message=message)
        return await self.bridge._session_key_pressed(update, text), message.replies

    async def test_label_stored_with_a_trailing_space_is_still_a_key(self):
        stored = "○ " + TITLE[:40]
        self.assertTrue(stored.endswith(" "))
        handled, replies = await self.pressed(stored.rstrip(), stored)
        self.assertTrue(handled)
        self.assertNotIn("устарела", " ".join(replies))

    async def test_ordinary_text_is_not_a_key(self):
        handled, _ = await self.pressed("○ просто текст пользователя", "○ " + TITLE[:40])
        self.assertFalse(handled)


if __name__ == "__main__":
    unittest.main()
