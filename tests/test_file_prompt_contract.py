"""File payloads remain exact text through Claude's prompt hook."""
import unittest
from types import SimpleNamespace

import test_attachment_queue as fixtures


class FilePromptContract(unittest.IsolatedAsyncioTestCase):
    asyncSetUp = fixtures.AttachmentQueueTests.asyncSetUp
    asyncTearDown = fixtures.AttachmentQueueTests.asyncTearDown
    update = fixtures.AttachmentQueueTests.update
    receive = fixtures.AttachmentQueueTests.receive
    drain = fixtures.AttachmentQueueTests.drain
    items = fixtures.AttachmentQueueTests.items

    async def test_captionless_photo_is_inserted_as_text_with_file_prefix(self):
        update = self.update()
        update.effective_message.document = None
        update.effective_message.photo = [SimpleNamespace(file_id="photo", file_size=10)]
        await self.bridge.attachment(update, self.application)
        await self.bridge._download_attachment(self.bot, self.items()[0])
        await self.drain(force=True)
        item = self.items()[0]
        self.assertEqual(item["status"], "delivered")
        self.assertEqual([call[1] for call in self.starling.calls], [f"Файл: {item['path']}"])

    async def test_caption_bytes_and_file_batch_order_are_preserved(self):
        caption = "  е\u0301 ❤️\r\n\tkeep every byte  \n"
        await self.receive(1, caption=caption)
        await self.receive(2)
        await self.drain()
        first, second = self.items()
        expected = f"{caption}\nФайл: {first['path']}\n\nФайл: {second['path']}"
        self.assertEqual([call[1] for call in self.starling.calls], [expected])
        self.assertEqual([item["status"] for item in self.items()], ["delivered", "delivered"])

    async def test_explicit_resend_formats_surviving_files_with_prefix(self):
        await self.receive(1, caption="с подписью")
        await self.receive(2)
        state = self.bridge.state
        frozen = state.prepare_attachment_delivery("s-one", now=1004)
        state.start_attachment_delivery(frozen["id"], now=1004)
        state.finish_attachment_delivery(frozen["id"], "no proof", uncertain=True, now=1004)
        state.clear_attachments("s-one", item_ids=[self.items()[0]["id"]])
        self.assertEqual(state.resolve_uncertain_attachment(frozen["id"], "resend"), "s-one")
        resend = state.prepare_attachment_delivery("s-one", force=True)
        self.assertNotEqual(resend["id"], frozen["id"])
        self.assertEqual(resend["prompt"], f"Файл: {self.items()[1]['path']}")

    async def test_retry_keeps_previously_frozen_legacy_payload_and_id(self):
        await self.receive(1)
        state = self.bridge.state
        frozen = state.prepare_attachment_delivery("s-one", now=1004)
        legacy_prompt = self.items()[0]["path"]
        state._db.execute("UPDATE attachment_deliveries SET prompt=? WHERE id=?",
                          (legacy_prompt, frozen["id"]))
        state._db.commit()
        retry = state.prepare_attachment_delivery("s-one", force=True)
        self.assertEqual(retry["id"], frozen["id"])
        self.assertEqual(retry["prompt"], legacy_prompt)
