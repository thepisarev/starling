"""27.11: the owner browses subagents at an attached tmux; the focus card was noise."""

import time
import unittest
from unittest.mock import AsyncMock, Mock

import test_attachment_queue as fixtures
from starling.starling import StarlingError


class TasksFocusAutoTests(unittest.IsolatedAsyncioTestCase):
    update = fixtures.AttachmentQueueTests.update
    items = fixtures.AttachmentQueueTests.items

    async def asyncSetUp(self):
        await fixtures.AttachmentQueueTests.asyncSetUp(self)
        self.bridge._schedule_attachment_queue = Mock()
        self.focus = AsyncMock()
        object.__setattr__(self.bridge.starling, "focus_composer", self.focus)

    async def asyncTearDown(self):
        await self.bridge._stop_attachment_tasks()

    async def waiting(self):
        update = self.update(1)
        update.effective_message.text = "сообщение"
        await self.bridge.text(update, self.application)

    async def settle(self, idle):
        self.bridge._terminal_idle_seconds = AsyncMock(return_value=idle)
        return await self.bridge._settle_tasks_focus(self.application, "s-one", "sock")

    async def test_nothing_waiting_means_no_card_and_no_keys(self):
        self.assertFalse(await self.settle(None))
        self.focus.assert_not_awaited()

    async def test_owner_pressing_keys_is_left_alone_without_a_card(self):
        await self.waiting()
        self.assertFalse(await self.settle(5.0))
        self.focus.assert_not_awaited()

    async def test_idle_or_unattended_terminal_gets_the_focus_back_without_a_card(self):
        await self.waiting()
        for idle in (None, 90.0):
            with self.subTest(idle=idle):
                self.assertFalse(await self.settle(idle))
        self.assertEqual(self.focus.await_count, 2)
        self.bridge._schedule_attachment_queue.assert_called()

    async def test_only_legacy_retry_revives_all_failed_in_session(self):
        state = self.bridge.state
        for number, sid in enumerate(("s-one", "s-two"), 1):
            row = state.claim_attachment(number, sid, "file", "file", "", number,
                                         kind="text", file_id=f"file-{number}")
            state.finish_attachment_download(row["id"], "down", permanent=True)
        for payload, expected in (({"item_ids": []}, "failed"), ({}, "pending")):
            await self.bridge._attachment_action(self.update(10), "attachment_retry",
                                                 {"session_id": "s-one", **payload})
            self.assertEqual([r["status"] for r in self.items()], [expected, "failed"])

    async def test_focus_preserves_failed_rows_and_download_backoff(self):
        state = self.bridge.state
        for number in range(1, 4):
            row = state.claim_attachment(number, "s-one", "voice.ogg", "voice", "", number,
                                         kind="text", file_id=f"voice-{number}")
            state.finish_attachment_download(row["id"], "down", retry_after=300, permanent=number < 3)
        first, second, pending = self.items()
        self.assertFalse(await self.settle(None))
        self.assertEqual(self.items(), [first, second, pending])
        self.assertFalse(self.bridge._schedule_attachment_queue.call_args.kwargs.get("force"))
        state.retry_attachments("s-one")  # Automatic wakeup
        self.assertEqual(self.items()[:2], [first, second])
        state.retry_attachments("s-one", failed_ids=(first["id"],))
        self.assertEqual([item["status"] for item in self.items()], ["pending", "failed", "pending"])

    async def test_failed_return_and_long_wait_bring_the_card(self):
        await self.waiting()
        self.focus.side_effect = StarlingError("no composer")
        self.assertTrue(await self.settle(None))
        self.focus.side_effect = None
        self.bridge.state._db.execute("UPDATE attachment_queue SET created_at=?", (time.time() - 400,))
        self.assertTrue(await self.settle(5.0))

    async def test_after_a_card_an_idle_terminal_still_gets_the_focus_back(self):
        # Astra 27.11: once the card was out, the same screen never re-ran the
        # automatic return.
        await self.waiting()
        self.bridge.state.set_setting("tui_alert:s-one", "tasks-focus:list")
        self.assertFalse(await self.settle(None))
        self.focus.assert_awaited_once()
        self.assertEqual(self.bridge.state.get_setting("tui_alert:s-one"), "")
