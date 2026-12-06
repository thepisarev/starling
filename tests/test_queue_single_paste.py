"""Batch ready input without losing FIFO order across uncertain deliveries."""
from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import test_attachment_queue as queue_helpers

from starling.bot import Bridge
from starling.starling import StarlingError
from starling.state import StateStore


class SinglePaste(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.state = StateStore(Path(temp.name) / "state.sqlite3")
        self.addCleanup(self.state.close)
        self.update_id = 0

    def text(self, value, session="s", now=100.0):
        self.update_id += 1
        return self.state.enqueue_attachment_text(
            session, value, telegram_message_id=self.update_id, update_id=self.update_id, now=now, title="t")

    def file(self, name, *, ready=True, session="s", now=100.0, group=None):
        self.update_id += 1
        item = self.state.claim_attachment(
            self.update_id, session, f"/inbox/{name}", name, "", self.update_id, group,
            file_id=f"file-{name}", title="t", original_name=name, now=now)
        if ready:
            self.state.start_attachment_download(item["id"])
            self.state.finish_attachment_download(item["id"])
        return item

    def statuses(self):
        return [row[0] for row in self.state._db.execute(
            "SELECT status FROM attachment_queue WHERE removed=0 ORDER BY queue_order,id")]

    def deliver(self, now=200.0):
        delivery = self.state.prepare_attachment_delivery("s", now=now)
        if delivery is None:
            return None
        self.state.start_attachment_delivery(delivery["id"], now=now)
        self.state.finish_attachment_delivery(delivery["id"], now=now, session_id="s")
        return delivery["prompt"]

    def test_many_messages_and_files_leave_in_one_paste_in_order(self):
        self.text("первое")
        self.file("a.jpg")
        for n in range(20):
            self.text(f"текст {n}")
        self.file("b.jpg")
        prompt = self.deliver()
        expected = ["первое", "Файл: /inbox/a.jpg"] + [f"текст {n}" for n in range(20)] + ["Файл: /inbox/b.jpg"]
        self.assertEqual(prompt.split("\n\n"), expected)
        self.assertEqual(set(self.statuses()), {"delivered"})
        self.assertIsNone(self.deliver())

    def test_paste_stops_at_a_file_still_downloading_and_keeps_order(self):
        self.text("до")
        self.file("late.jpg", ready=False)
        self.text("после")
        self.assertEqual(self.deliver(), "до")
        self.assertIsNone(self.deliver())
        self.assertEqual(self.statuses(), ["delivered", "pending", "pending"])

    def test_size_limit_splits_without_loss_or_reorder(self):
        big = "я" * 20000  # 40 KB each: only one fits in 64 KB
        self.text(big + "1")
        self.text(big + "2")
        self.text("короткое")
        self.assertEqual(self.deliver(), big + "1")
        self.assertEqual(self.deliver(), big + "2\n\nкороткое")
        self.assertIsNone(self.deliver())

    def test_other_session_is_untouched(self):
        self.text("мне")
        self.text("чужое", session="other")
        self.assertEqual(self.deliver(), "мне")
        self.assertTrue(self.state.has_pending_attachments("other"))

    def uncertain_head(self):
        self.text("сомнительное")
        delivery = self.state.prepare_attachment_delivery("s", now=150.0)
        self.state.start_attachment_delivery(delivery["id"], now=150.0)
        self.state.finish_attachment_delivery(delivery["id"], "no proof", now=150.0, session_id="s", uncertain=True)
        return delivery

    def test_undecided_delivery_holds_later_input_until_owner_choice(self):
        head = self.uncertain_head()
        self.assertFalse(self.state.has_pending_attachments("s"))
        self.text("новое")
        self.assertIsNone(self.state.attachment_next_wake("s"))
        self.assertIsNone(self.deliver())
        self.assertEqual(self.statuses(), ["uncertain", "pending"])
        self.state.resolve_uncertain_attachment(head["id"], "delivered")
        self.assertEqual(self.deliver(), "новое")
        self.assertEqual(self.statuses(), ["delivered", "delivered"])

    def test_undecided_delivery_keeps_its_choice_and_resend_goes_out(self):
        delivery = self.uncertain_head()
        self.assertEqual(self.state.resolve_uncertain_attachment(delivery["id"], "resend"), "s")
        self.assertEqual(self.deliver(), "сомнительное")

    def test_undecided_span_of_two_batches_resolves_as_a_whole(self):
        self.text("один")
        self.file("два.jpg")
        delivery = self.state.prepare_attachment_delivery("s", now=150.0)
        self.state.start_attachment_delivery(delivery["id"], now=150.0)
        self.state.finish_attachment_delivery(delivery["id"], "no proof", now=150.0, session_id="s", uncertain=True)
        self.assertEqual(self.statuses(), ["uncertain", "uncertain"])
        self.state._db.execute("UPDATE attachment_batches SET summary_dirty=0")
        self.state.resolve_uncertain_attachment(delivery["id"], "delivered")
        self.assertEqual(self.statuses(), ["delivered", "delivered"])
        dirty = self.state._db.execute("SELECT COUNT(*) FROM attachment_batches WHERE summary_dirty=1").fetchone()[0]
        self.assertEqual(dirty, 2)


    def test_fifty_item_boundary_across_batches_preserves_every_item(self):
        expected = [f"item-{n:03}" for n in range(103)]
        for value in expected:
            self.text(value)
        chunks = [self.deliver(), self.deliver(), self.deliver()]
        self.assertEqual([len(chunk.split("\n\n")) for chunk in chunks], [50, 50, 3])
        self.assertEqual([part for chunk in chunks for part in chunk.split("\n\n")], expected)
        self.assertEqual(self.statuses(), ["delivered"] * 103)
        self.assertIsNone(self.deliver())

    def test_exact_utf8_byte_boundary_counts_separators(self):
        first = "я" * 16384
        second = "б" * 16383
        for value in (first, second, "next"):
            self.text(value)
        prompt = self.deliver()
        self.assertEqual(prompt, first + "\n\n" + second)
        self.assertEqual(len(prompt.encode("utf-8")), 64 * 1024)
        self.assertEqual(self.deliver(), "next")
        self.assertEqual(self.statuses(), ["delivered"] * 3)
        self.assertIsNone(self.deliver())

    def test_collecting_album_after_ready_text_holds_its_first_item_and_tail(self):
        self.text("prefix", now=100.0)
        self.file("album-1.jpg", now=100.0, group="album")
        self.assertEqual(self.deliver(100.1), "prefix")
        self.file("album-2.jpg", now=100.2, group="album")
        self.text("tail", now=100.2)
        self.assertIsNone(self.deliver(100.4))
        self.assertEqual(self.statuses(), ["delivered", "pending", "pending", "pending"])
        self.assertAlmostEqual(self.state.attachment_next_wake("s", now=100.4), 100.5)
        self.assertEqual(self.deliver(100.6), "Файл: /inbox/album-1.jpg\n\nФайл: /inbox/album-2.jpg\n\ntail")
        self.assertEqual(self.statuses(), ["delivered"] * 4)
        self.assertIsNone(self.deliver())

    def test_clear_snapshot_invalidates_spanning_frozen_prompt_without_losing_survivor(self):
        self.file("remove.jpg")
        snapshot = [row["id"] for row in self.state.attachment_items()]
        self.state.close_attachment_batches("s")
        self.text("keep exact  \r\n")
        self.file("keep.jpg")
        frozen = self.state.prepare_attachment_delivery("s", now=200.0)
        self.assertEqual(frozen["prompt"], "Файл: /inbox/remove.jpg\n\nkeep exact  \r\n\n\nФайл: /inbox/keep.jpg")
        self.state.start_attachment_delivery(frozen["id"], now=200.0)
        self.state.finish_attachment_delivery(frozen["id"], "input busy; prompt was not sent", now=200.0, blocked=True)
        self.state.clear_attachments("s", item_ids=snapshot)
        self.assertFalse(self.state.attachment_delivery_pending("s", frozen["id"]))
        replacement = self.state.prepare_attachment_delivery("s", now=201.0)
        self.assertNotEqual(replacement["id"], frozen["id"])
        self.assertEqual(replacement["prompt"], "keep exact  \r\n\n\nФайл: /inbox/keep.jpg")
        self.assertEqual(self.deliver(202.0), replacement["prompt"])
        self.assertEqual(self.statuses(), ["delivered", "delivered"])
        self.assertTrue(self.state.attachment_items()[0]["removed"])
        self.assertIsNone(self.deliver())

    def test_reassign_spanning_retry_preserves_prompt_receipt_and_recipient_order(self):
        self.text("original text")
        self.file("original.jpg")
        frozen = self.state.prepare_attachment_delivery("s", now=200.0)
        self.state.start_attachment_delivery(frozen["id"], now=200.0)
        self.state.finish_attachment_delivery(frozen["id"], "input busy", now=200.0)
        self.text("target first", session="target")
        self.state.reassign_attachments("s", "target")
        self.text("target last", session="target")
        delivered = []
        for expected in ("target first", frozen["prompt"], "target last"):
            delivery = self.state.prepare_attachment_delivery("target", now=210.0)
            self.assertEqual(delivery["prompt"], expected)
            self.assertEqual(delivery["session_id"], "target")
            self.state.start_attachment_delivery(delivery["id"], now=210.0)
            self.state.finish_attachment_delivery(delivery["id"], now=210.0, session_id="target")
            delivered.append(delivery)
        self.assertEqual(delivered[1]["id"], frozen["id"])
        self.assertEqual(self.statuses(), ["delivered"] * 4)
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=220.0))
        self.assertIsNone(self.state.prepare_attachment_delivery("target", now=220.0))


    def test_partial_clear_after_an_unknown_send_error_never_resends_the_survivor(self):
        self.text("remove")
        self.text("survivor")
        frozen = self.state.prepare_attachment_delivery("s", now=200.0)
        self.state.start_attachment_delivery(frozen["id"], now=200.0)
        # Claude may have accepted it: the receipt failed to persist after the paste.
        self.state.finish_attachment_delivery(frozen["id"], "cannot persist receipt", now=200.0, uncertain=True)
        self.state.clear_attachments("s", item_ids=[self.state.attachment_items()[0]["id"]])
        self.assertEqual(self.statuses(), ["uncertain"])
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=300.0, force=True))

    def test_partial_clear_during_retry_retains_uncertainty_without_automatic_duplicate(self):
        self.text("remove")
        self.file("survivor.jpg")
        frozen = self.state.prepare_attachment_delivery("s", now=200.0)
        self.state.start_attachment_delivery(frozen["id"], now=200.0)
        self.state.finish_attachment_delivery(frozen["id"], "busy", now=200.0)
        # A second attempt can paste before the bridge loses its response.
        self.state.start_attachment_delivery(frozen["id"], now=201.0)
        snapshot = [self.state.attachment_items()[0]["id"]]
        self.state.clear_attachments("s", item_ids=snapshot)
        self.assertEqual(self.statuses(), ["uncertain"])
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=210.0, force=True))
        survivor = self.state.attachment_items()[-1]
        self.assertEqual(self.state.uncertain_attachment_deliveries(survivor["batch_id"])[0]["id"], frozen["id"])
        # A late success cannot silently reopen or resend the removed prompt.
        self.state.finish_attachment_delivery(frozen["id"], now=211.0, session_id="s")
        self.assertTrue(self.state.attachment_items()[0]["removed"])
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=212.0))
        self.text("new")
        self.assertIsNone(self.deliver(213.0))
        self.assertEqual(self.statuses(), ["uncertain", "pending"])
        self.state.resolve_uncertain_attachment(frozen["id"], "delivered")
        self.assertEqual(self.deliver(214.0), "new")
        self.assertEqual(self.statuses(), ["delivered", "delivered"])

    def test_partial_clear_uncertain_resend_contains_only_surviving_rows(self):
        self.text("remove")
        self.file("survivor.jpg")
        self.text("keep exactly  \r\n")
        frozen = self.state.prepare_attachment_delivery("s", now=200.0)
        self.state.start_attachment_delivery(frozen["id"], now=200.0)
        self.state.finish_attachment_delivery(frozen["id"], "no proof", now=200.0, uncertain=True)
        self.state.clear_attachments("s", item_ids=[self.state.attachment_items()[0]["id"]])
        self.assertEqual(self.statuses(), ["uncertain"] * 2)
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=210.0, force=True))
        self.assertEqual(self.state.resolve_uncertain_attachment(frozen["id"], "resend"), "s")
        resend = self.state.prepare_attachment_delivery("s", now=220.0)
        self.assertNotEqual(resend["id"], frozen["id"])
        self.assertEqual(resend["prompt"], "Файл: /inbox/survivor.jpg\n\nkeep exactly  \r\n")
        self.assertEqual(self.deliver(221.0), resend["prompt"])
        self.assertEqual(self.statuses(), ["delivered"] * 2)
        for choice in ("resend", "delivered", "remove"):
            self.assertIsNone(self.state.resolve_uncertain_attachment(frozen["id"], choice))
        self.assertIsNone(self.deliver())


    def test_uncertain_span_survives_pruning_its_removed_first_batch(self):
        self.text("remove")
        self.file("survivor.jpg")
        frozen = self.state.prepare_attachment_delivery("s", now=200.0)
        self.state.start_attachment_delivery(frozen["id"], now=200.0)
        self.state.finish_attachment_delivery(frozen["id"], "no proof", now=200.0, uncertain=True)
        with patch("starling.state.time.time", return_value=201.0):
            self.state.clear_attachments("s", item_ids=[self.state.attachment_items()[0]["id"]])
        self.state.prune_attachment_history(now=201.0 + 9 * 86400)
        self.assertEqual([item["path"] for item in self.state.attachment_items()], ["/inbox/survivor.jpg"])
        self.assertEqual(self.state.resolve_uncertain_attachment(frozen["id"], "resend"), "s")
        self.assertEqual(self.deliver(201.0 + 10 * 86400), "Файл: /inbox/survivor.jpg")
        self.assertEqual(self.statuses(), ["delivered"])
        self.assertIsNone(self.deliver())

    def test_partial_uncertain_transfer_names_destination_of_explicit_resend(self):
        self.text("remove")
        self.file("survivor.jpg")
        frozen = self.state.prepare_attachment_delivery("s", now=200.0)
        self.state.start_attachment_delivery(frozen["id"], now=200.0)
        self.state.finish_attachment_delivery(frozen["id"], "no proof", now=200.0, uncertain=True)
        self.state.clear_attachments("s", item_ids=[self.state.attachment_items()[0]["id"]])
        self.state.reassign_attachments("s", "target", title="New recipient")
        batch_id = self.state.attachment_items()[-1]["batch_id"]
        self.assertEqual(self.state.uncertain_attachment_deliveries(batch_id)[0]["uncertain_title"], "t")
        self.assertEqual(self.state.resolve_uncertain_attachment(frozen["id"], "resend"), "target")
        resend = self.state.prepare_attachment_delivery("target", now=210.0)
        self.assertEqual(resend["prompt"], "Файл: /inbox/survivor.jpg")
        self.state.start_attachment_delivery(resend["id"], now=210.0)
        self.state.finish_attachment_delivery(resend["id"], "no proof", now=210.0, session_id="target", uncertain=True)
        self.assertEqual(self.state.uncertain_attachment_deliveries(batch_id)[0]["uncertain_title"], "New recipient")
        self.assertEqual(self.statuses(), ["uncertain"])


class MultiBatchBridge(unittest.IsolatedAsyncioTestCase):
    # Reuse the offline fixture without inheriting or rerunning its test cases.
    asyncSetUp = queue_helpers.AttachmentQueueTests.asyncSetUp
    asyncTearDown = queue_helpers.AttachmentQueueTests.asyncTearDown
    update = queue_helpers.AttachmentQueueTests.update
    receive = queue_helpers.AttachmentQueueTests.receive
    drain = queue_helpers.AttachmentQueueTests.drain
    settle_workers = queue_helpers.AttachmentQueueTests.settle_workers
    items = queue_helpers.AttachmentQueueTests.items
    click_attachment = queue_helpers.AttachmentQueueTests.click_attachment

    async def span(self):
        await self.receive(1, caption="first  \r\n")
        with patch("starling.bot.time.time", return_value=1000):
            self.assertTrue(await self.bridge._queue_prompt_behind_attachments(
                self.update(2), "s-one", "middle exact", switch_active=False))
        await self.receive(3, caption="last")
        items = self.items()
        self.assertEqual(len({item["batch_id"] for item in items}), 3)
        return "\n\n".join(item["caption"] if item["kind"] == "text" else
                            f"{item['caption']}\nФайл: {item['path']}" for item in items)

    async def test_spanning_success_updates_each_summary_and_each_reaction_once(self):
        expected = await self.span()
        with patch("starling.bot.time.time", return_value=1000):
            self.assertTrue(await self.bridge._queue_prompt_behind_attachments(
                self.update(4), "s-one", "last queued text", switch_active=False))
        expected += "\n\nlast queued text"
        await self.drain()
        self.assertEqual([call[1] for call in self.starling.calls], [expected])
        self.assertEqual([item["status"] for item in self.items()], ["delivered"] * 4)
        self.assertEqual(sorted(message for message, reaction in self.bot.reactions if reaction == "👌"), [1, 2, 3, 4])
        self.assertTrue(all(item["signal_signature"] for item in self.bridge.state.delivery_signal_rows()))
        summaries = self.bridge.state.attachment_batches()
        for batch in summaries:
            self.assertEqual((batch["received"], batch["delivered"], batch["pending"]), (1, 1, 0))
            self.assertIsNone(batch["summary_message_id"])
        reactions = list(self.bot.reactions)
        await self.drain(1010)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual(self.bot.reactions, reactions)

    async def test_spanning_failed_retry_keeps_exact_receipt_and_excludes_new_batch(self):
        expected = await self.span()
        self.starling.failures = 1
        await self.drain()
        original = self.starling.calls[0]
        self.assertEqual(original[1], expected)
        self.assertEqual([item["status"] for item in self.items()], ["blocked"] * 3)
        await self.receive(4, at=1004.1)
        await self.drain(1004.2)
        self.assertEqual(self.starling.calls, [original])
        await self.drain(1010)
        self.assertEqual(self.starling.calls[1], original)
        self.assertEqual(len(self.starling.calls), 3)
        self.assertEqual(self.starling.calls[2][1], "Файл: " + self.items()[-1]["path"])
        self.assertNotEqual(self.starling.calls[2][2], original[2])
        self.assertEqual([item["status"] for item in self.items()], ["delivered"] * 4)

    async def test_spanning_send_restart_requires_decision_after_lost_result(self):
        expected = await self.span()
        send = self.starling.send

        async def interrupted(session_id, text, *, delivery_id=None):
            await send(session_id, text, delivery_id=delivery_id)
            raise asyncio.CancelledError()

        self.starling.send = interrupted
        with self.assertRaises(asyncio.CancelledError):
            await self.drain()
        self.assertEqual(self.starling.calls[0][1], expected)
        self.assertEqual([item["attempts"] for item in self.items()], [1] * 3)
        self.assertEqual([item["status"] for item in self.items()], ["inserting"] * 3)
        before = self.items()
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.starling.send = send
        self.bridge.starling = self.starling
        self.assertEqual([item["status"] for item in self.items()], ["uncertain"] * 3)
        await self.drain(1010)
        self.assertEqual(len(self.starling.calls), 1)
        self.bridge.state.resolve_uncertain_attachment(before[0]["delivery_id"], "delivered")
        self.assertEqual([item["status"] for item in self.items()], ["delivered"] * 3)

    async def uncertain_span(self):
        expected = await self.span()

        async def refused(session_id, text, *, delivery_id=None):
            self.starling.calls.append((session_id, text, delivery_id))
            raise StarlingError("may have pasted without acceptance proof")

        with patch.object(self.starling, "send", side_effect=refused):
            await self.drain()
        self.assertEqual(self.starling.calls[0][1], expected)
        self.assertEqual([item["status"] for item in self.items()], ["uncertain"] * 3)
        # One immutable insertion spanning batches needs one decision card.
        buttons = []
        for batch in self.bridge.state.attachment_batches():
            if batch["summary_message_id"] is None:
                continue
            message = next(m for m in self.bot.messages if m.message_id == batch["summary_message_id"])
            choices = [b for row in message.reply_markup.inline_keyboard for b in row]
            self.assertEqual([b.text for b in choices],
                             ["Дослать заново", "Уже дошло", "Убрать", "Почему не уходит?"])
            buttons.append(message.reply_markup.inline_keyboard[0])
        self.assertEqual(len(buttons), 1)
        await self.receive(4, at=1005)
        await self.drain(1008)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual([item["status"] for item in self.items()], ["uncertain"] * 3 + ["pending"])
        return buttons

    async def resolve_span(self, choice, index):
        buttons = await self.uncertain_span()
        original = self.starling.calls[0]
        await self.click_attachment("", at=1010, button=buttons[-1][index])
        if choice == "resend":
            self.assertEqual(len(self.starling.calls), 3)
            self.assertEqual(self.starling.calls[1][:2], original[:2])
            self.assertNotEqual(self.starling.calls[1][2], original[2])
            self.assertEqual(self.starling.calls[2][1], "Файл: " + self.items()[-1]["path"])
            self.assertEqual([item["status"] for item in self.items()], ["delivered"] * 4)
        elif choice == "delivered":
            self.assertEqual(len(self.starling.calls), 2)
            self.assertEqual([item["status"] for item in self.items()], ["delivered"] * 4)
        else:
            self.assertEqual(len(self.starling.calls), 2)
            self.assertEqual([item["removed"] for item in self.items()], [1, 1, 1, 0])
            self.assertTrue(all(Path(item["path"]).is_file() for item in self.items() if item["kind"] != "text"))
        await self.drain(1020)
        for batch in self.bridge.state.attachment_batches():
            if batch["summary_message_id"] is not None:
                message = next(m for m in self.bot.messages if m.message_id == batch["summary_message_id"])
                self.assertIsNone(message.reply_markup)
        before, calls = self.items(), list(self.starling.calls)
        for row in buttons:
            for button in row:
                update = await self.click_attachment("", at=1030, button=button)
                self.assertEqual(update.callback_query.answer.call_args.args[0], "Кнопка устарела")
        self.assertEqual(self.items(), before)
        self.assertEqual(self.starling.calls, calls)

    async def test_uncertain_spanning_transfer_keeps_original_notice_and_resends_to_new_owner(self):
        buttons = await self.uncertain_span()
        original = self.starling.calls[0]
        self.starling.sessions["s-one"] = False
        self.bridge.state.set_active_session("s-two")
        self.bridge.state.enqueue_attachment_text("s-two", "target first", now=1009)
        with patch("starling.bot.time.time", return_value=1010):
            await self.bridge._run_action(self.update(99), "attachment_reassign", {"session_id": "s-one"})
            await self.settle_workers()
        self.assertEqual(self.starling.calls[-1][:2], ("s-two", "target first"))
        moved = [item for item in self.items() if item["status"] == "uncertain"]
        self.assertEqual(len(moved), 3)
        self.assertEqual({item["session_id"] for item in moved}, {"s-two"})
        for batch in self.bridge.state.attachment_batches():
            if batch["uncertain"] and batch["summary_message_id"] is not None:
                message = next(m for m in self.bot.messages if m.message_id == batch["summary_message_id"])
                self.assertIn("«s-one»", message.text)
                self.assertEqual(self.bridge.state.route_for_message(message.message_id), "s-two")
        await self.click_attachment("", at=1020, button=buttons[-1][0])
        self.assertEqual(self.starling.calls[-2][:2], ("s-two", original[1]))
        self.assertNotEqual(self.starling.calls[-2][2], original[2])
        self.assertEqual(self.starling.calls[-1][:2], ("s-two", "Файл: " + self.bridge.state.attachment_for_message(4)["path"]))
        self.assertEqual([item["status"] for item in self.items()], ["delivered"] * 5)
        self.assertEqual(len(self.starling.calls), 4)

    async def test_uncertain_spanning_resend_preserves_exact_payload_and_invalidates_all_cards(self):
        await self.resolve_span("resend", 0)

    async def test_uncertain_spanning_delivered_acknowledges_all_without_resending(self):
        await self.resolve_span("delivered", 1)

    async def test_uncertain_spanning_remove_preserves_files_and_later_delivery(self):
        await self.resolve_span("remove", 2)


if __name__ == "__main__":
    unittest.main()
