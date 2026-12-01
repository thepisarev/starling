"""Unknown Replies keep their quote and use the recipient selected at admission."""
from __future__ import annotations

import asyncio
import json
import time
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

from starling.bot import Bridge
from starling.config import Config
from starling.starling import StarlingError


def update(reply_to=None):
    message = SimpleNamespace(
        reply_to_message=SimpleNamespace(message_id=reply_to) if reply_to is not None else None,
        message_id=999, voice=None, replies=[],
        chat=SimpleNamespace(send_action=AsyncMock()),
    )
    async def reply_text(text, **kwargs):
        message.replies.append(text)
        return SimpleNamespace(message_id=1000 + len(message.replies))
    message.reply_text = reply_text
    return SimpleNamespace(effective_message=message, callback_query=None,
                           effective_user=SimpleNamespace(id=1),
                           effective_chat=SimpleNamespace(id=1, type="private"))


class NeverDropReply(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.root = root
        self.bridge = Bridge(Config(
            telegram_bot_token="test", allowed_user_id=1,
            starling_bin=Path("/bin/false"), data_dir=root / "data",
            groq_api_key="test", groq_base_url="https://example.invalid", groq_model="test",
            max_voice_seconds=1200, max_voice_bytes=1024 * 1024, poll_seconds=1,
            claude_projects_dir=root, status_dir=root / "status",
        ))
        self.addCleanup(self.bridge.state.close)
        self.bridge.state.set_owner_chat(1)
        self.bridge._set_live_owners([{"id": "s-one", "active": True}, {"id": "s-two", "active": True}])
        self.bridge._live_target = AsyncMock(return_value="s-one")
        self.bridge._route_prompt = AsyncMock()
        self.bridge.starling = SimpleNamespace(send=AsyncMock(), inspect=AsyncMock())

    def routed(self):
        self.bridge._route_prompt.assert_awaited_once()
        call = self.bridge._route_prompt.await_args
        return call.args[1], call.args[2], call.kwargs["switch_active"]

    def pending(self):
        self.bridge._route_prompt.assert_not_awaited()
        item = self.bridge.state.attachment_for_message(999)
        self.assertEqual(item["session_id"], "")
        self.assertEqual(item["status"], "pending")
        return item

    async def test_unknown_reply_follows_current_recipient_without_waiting_for_a_route(self):
        message = update(reply_to=123456)
        await self.bridge._handle_user_text(message, "пересланный текст")
        self.assertEqual(self.routed(), ("s-one", "[ответ на сообщение без текста]\nпересланный текст", False))

    async def test_reply_to_a_known_session_message_keeps_that_session(self):
        self.bridge.state.remember_route(555, "s-two")
        await self.bridge._handle_user_text(update(reply_to=555), "ответ")
        self.assertEqual(self.routed(), ("s-two", "ответ", False))

    async def test_reply_to_an_expired_question_card_reaches_its_session(self):
        self.bridge.state.set_setting("hook_reply:77", json.dumps({"event_id": "gone", "session_id": "s-two"}))
        message = update(reply_to=77)
        await self.bridge._handle_user_text(message, "поздний ответ")
        self.bridge._route_prompt.assert_not_awaited()
        retained = self.bridge.state.attachment_for_message(999)
        self.assertEqual((retained["session_id"], retained["status"]), ("s-two", "failed"))
        self.assertIn("не отправлен", message.effective_message.replies[-1])

    async def test_expired_card_of_a_stopped_session_keeps_its_original_recipient(self):
        self.bridge.state.set_setting("hook_reply:78", json.dumps({"event_id": "gone", "session_id": "s-dead"}))
        await self.bridge._handle_user_text(update(reply_to=78), "текст")
        self.bridge._route_prompt.assert_not_awaited()
        retained = self.bridge.state.attachment_for_message(999)
        self.assertEqual((retained["session_id"], retained["status"]), ("s-dead", "failed"))
        self.assertEqual(retained["caption"], "текст")

    async def test_unreadable_card_binding_does_not_drop_the_text(self):
        self.bridge.state.set_setting("hook_reply:79", "not json")
        await self.bridge._handle_user_text(update(reply_to=79), "текст")
        self.assertEqual(self.routed()[1], "[ответ на сообщение без текста]\nтекст")

    async def test_unknown_reply_without_live_session_is_retained_without_inventing_one(self):
        self.bridge._live_target = AsyncMock(return_value=None)
        message = update(reply_to=123456)
        await self.bridge._handle_user_text(message, "текст")
        self.bridge._route_prompt.assert_not_awaited()
        self.assertEqual(self.pending()["caption"], "[ответ на сообщение без текста]\nтекст")
        self.assertIn("сохранено в /queue", message.effective_message.replies[-1])

    async def test_forwarded_answer_to_a_forwarded_picture_names_that_file(self):
        picture = self.bridge.state.claim_attachment(
            7001, "s-one", "/inbox/photo.jpg", "photo.jpg", "", 4001, None,
            file_id="file-1", title="t", original_name="photo.jpg")
        self.assertIsNotNone(picture)
        await self.bridge._handle_user_text(update(reply_to=4001), "вот что на картинке")
        self.assertEqual(self.routed()[1], "[ответ на: /inbox/photo.jpg]\nвот что на картинке")

    async def test_forwarded_answer_to_forwarded_text_quotes_it_briefly(self):
        message = update(reply_to=4002)
        message.effective_message.reply_to_message.text = "первая   строка\n" + "я" * 500
        await self.bridge._handle_user_text(message, "ответ")
        prompt = self.routed()[1]
        self.assertTrue(prompt.startswith("[ответ на: «первая строка я"))
        self.assertLess(len(prompt), 240)
        self.assertTrue(prompt.endswith("]\nответ"))

    async def test_plain_message_and_known_session_reply_get_no_note(self):
        await self.bridge._handle_user_text(update(), "обычное")
        self.assertEqual(self.routed(), ("s-one", "обычное", True))
        self.bridge._route_prompt.reset_mock()
        self.bridge.state.remember_route(555, "s-two")
        await self.bridge._handle_user_text(update(reply_to=555), "ответ")
        self.assertEqual(self.routed()[1], "ответ")

    async def test_forwarded_file_replying_to_unknown_is_kept_with_the_note(self):
        message = update(reply_to=4003)
        message.effective_message.reply_to_message.caption = "подпись"
        message.effective_message.document = SimpleNamespace(file_name="ответ.pdf", file_id="f", file_size=10)
        message.effective_message.caption = "мой файл"
        message.effective_message.media_group_id = None
        self.bridge._download_attachment = AsyncMock()
        self.bridge._schedule_attachment_queue = lambda *a, **k: None
        self.bridge._update_attachment_summaries = AsyncMock()
        await self.bridge.attachment(message, SimpleNamespace(bot=SimpleNamespace()))
        self.assertEqual(message.effective_message.replies, [])
        saved = self.bridge.state.attachment_for_message(999)
        self.assertEqual(saved["session_id"], "s-one")
        self.assertIsNone(saved["reply_to_message_id"])
        self.assertEqual(saved["caption"], "[ответ на: «подпись»]\nмой файл")

    async def test_forwarded_message_names_its_author_in_every_origin(self):
        cases = [
            (SimpleNamespace(sender_user=SimpleNamespace(full_name="Ольга  Иванова")), "[переслано от: Ольга Иванова]"),
            (SimpleNamespace(sender_user_name="Скрытый Автор"), "[переслано от: Скрытый Автор]"),
            (SimpleNamespace(sender_chat=SimpleNamespace(title="Группа")), "[переслано от: Группа]"),
            (SimpleNamespace(chat=SimpleNamespace(title="Канал"), author_signature="Редактор"), "[переслано от: Канал]"),
            (SimpleNamespace(), "[переслано, автор скрыт]"),
        ]
        for origin, note in cases:
            with self.subTest(note=note):
                self.bridge._route_prompt.reset_mock()
                message = update()
                message.effective_message.forward_origin = origin
                await self.bridge._handle_user_text(message, "текст")
                self.assertEqual(self.routed()[1], note + "\nтекст")

    async def test_author_and_reply_link_come_together(self):
        message = update(reply_to=4010)
        message.effective_message.forward_origin = SimpleNamespace(sender_user=SimpleNamespace(full_name="Ольга"))
        message.effective_message.reply_to_message.text = "картинка выше"
        await self.bridge._handle_user_text(message, "ответ")
        self.assertEqual(self.routed()[1], "[переслано от: Ольга]\n[ответ на: «картинка выше»]\nответ")

    async def test_forwarded_file_names_its_author_in_the_caption(self):
        message = update()
        message.effective_message.forward_origin = SimpleNamespace(sender_user=SimpleNamespace(full_name="Ольга"))
        message.effective_message.document = SimpleNamespace(file_name="a.pdf", file_id="f", file_size=10)
        message.effective_message.caption = "подпись"
        message.effective_message.media_group_id = None
        self.bridge._download_attachment = AsyncMock()
        self.bridge._schedule_attachment_queue = lambda *a, **k: None
        self.bridge._update_attachment_summaries = AsyncMock()
        await self.bridge.attachment(message, SimpleNamespace(bot=SimpleNamespace()))
        self.assertEqual(self.bridge.state.attachment_for_message(999)["caption"], "[переслано от: Ольга]\nподпись")


class BusyFieldWaits(unittest.IsolatedAsyncioTestCase):
    """Text in the terminal field: the message waits and leaves by itself, with no error."""

    REFUSAL = "Claude input is not empty or a modal dialog is open; prompt was not sent"

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.transcript = root / "t.jsonl"
        self.transcript.write_text("")
        self.bridge = Bridge(Config(
            telegram_bot_token="test", allowed_user_id=1,
            starling_bin=Path("/bin/false"), data_dir=root / "data",
            groq_api_key="test", groq_base_url="https://example.invalid", groq_model="test",
            max_voice_seconds=1200, max_voice_bytes=1024 * 1024, poll_seconds=1,
            claude_projects_dir=root, status_dir=root / "status",
        ))
        self.addCleanup(self.bridge.state.close)
        self.bridge.state.set_owner_chat(1)
        info = {"id": "s-one", "active": True, "title": "Ольга",
                "claude": {"sessionId": "u-1", "transcript": str(self.transcript), "status": "idle"}}
        self.bridge._set_live_owners([info])
        self.bridge._baseline_session = AsyncMock()
        self.bridge._delivery_receipt = AsyncMock()
        self.bridge._reply_session = AsyncMock()
        self.bridge.starling = SimpleNamespace(send=AsyncMock(), inspect=AsyncMock(return_value=info))

    async def test_refused_paste_waits_in_the_queue_without_an_error(self):
        self.bridge.starling.send.side_effect = StarlingError(self.REFUSAL)
        await self.bridge._route_prompt(update(), "s-one", "из телеграма")
        await asyncio.gather(*self.bridge.receipt_tasks)
        await self.bridge._deliver_attachments("s-one", now=time.time(), force=True)
        self.bridge._reply_session.assert_not_awaited()
        self.assertTrue(self.bridge.state.has_pending_attachments("s-one"))
        self.assertEqual(self.bridge.state.attachment_for_message(999)["caption"], "из телеграма")
        self.bridge._delivery_receipt.assert_awaited_once()
        self.assertTrue(self.bridge._delivery_receipt.await_args.kwargs["queued"])

    async def test_uncertain_send_retains_later_messages_in_fifo_order(self):
        self.bridge.starling.send.side_effect = StarlingError("A previous exact delivery may have pasted without acceptance proof; refusing duplicate paste")
        await self.bridge._route_prompt(update(), "s-one", "текст")
        await asyncio.gather(*self.bridge.receipt_tasks)
        await self.bridge._deliver_attachments("s-one", now=time.time(), force=True)
        self.bridge._reply_session.assert_not_awaited()
        self.assertEqual(self.bridge.state.attachment_for_message(999)["status"], "uncertain")
        self.bridge.state.enqueue_attachment_text("s-one", "дальше", telegram_message_id=1000, title="Ольга")
        self.assertIsNone(self.bridge.state.prepare_attachment_delivery("s-one", force=True))
        self.assertEqual(self.bridge.state.attachment_for_message(1000)["status"], "pending")
        self.bridge.starling.send.assert_awaited_once()

    async def test_queue_retries_with_bounded_backoff_and_delivers_when_the_field_clears(self):
        state = self.bridge.state
        state.enqueue_attachment_text("s-one", "ждёт", telegram_message_id=5, title="Ольга", now=100.0)
        steps = []
        now = 200.0
        for attempt in range(30):
            delivery = state.prepare_attachment_delivery("s-one", now=now)
            self.assertIsNotNone(delivery, attempt)
            state.start_attachment_delivery(delivery["id"], now=now)
            state.finish_attachment_delivery(delivery["id"], self.REFUSAL, now=now, session_id="s-one")
            row = state._db.execute("SELECT next_attempt_at FROM attachment_deliveries WHERE id=?", (delivery["id"],)).fetchone()
            steps.append(round(row[0] - now, 1))
            now = row[0]
        self.assertEqual(steps[:8], [.5, 1, 2, 4, 8, 16, 32, 60])
        self.assertEqual(steps[8:], [60] * 22)
        delivery = state.prepare_attachment_delivery("s-one", now=now)
        state.start_attachment_delivery(delivery["id"], now=now)
        state.finish_attachment_delivery(delivery["id"], now=now, session_id="s-one")
        self.assertFalse(state.has_pending_attachments("s-one"))
        self.assertEqual(state.attachment_for_message(5)["status"], "delivered")

    async def test_a_long_wait_does_not_keep_editing_the_summary(self):
        state = self.bridge.state
        state.enqueue_attachment_text("s-one", "ждёт", telegram_message_id=6, title="Ольга", now=100.0)
        for attempt in range(3):
            now = 200.0 + attempt * 3
            delivery = state.prepare_attachment_delivery("s-one", now=now)
            state.start_attachment_delivery(delivery["id"], now=now)
            state.finish_attachment_delivery(delivery["id"], self.REFUSAL, now=now, session_id="s-one")
            if attempt == 0:
                revision = state._db.execute("SELECT MAX(summary_revision) FROM attachment_batches").fetchone()[0]
        self.assertEqual(state._db.execute("SELECT MAX(summary_revision) FROM attachment_batches").fetchone()[0], revision)


if __name__ == "__main__":
    unittest.main()
