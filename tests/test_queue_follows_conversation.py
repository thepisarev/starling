"""The queue belongs to the Claude conversation, not to one starling process.

A session restarted under a new starling id while a message waited
in its queue: the message stayed with the dead id, marked "session
unavailable", although the same conversation was live again.
"""

import asyncio
import unittest
from unittest.mock import Mock

import test_attachment_queue as fixtures


class QueueFollowsConversationTests(unittest.IsolatedAsyncioTestCase):
    update = fixtures.AttachmentQueueTests.update
    items = fixtures.AttachmentQueueTests.items

    async def asyncSetUp(self):
        await fixtures.AttachmentQueueTests.asyncSetUp(self)
        self.bridge._schedule_attachment_queue = Mock()

    async def asyncTearDown(self):
        await self.bridge._stop_attachment_tasks()

    async def text(self, number, text):
        update = self.update(number)
        update.effective_message.text = text
        await self.bridge.text(update, self.application)

    async def drain(self, polls=1):
        for _ in range(polls):
            self.bridge.live_owners = None
            self.bridge.active_sessions_cache = []
            await self.bridge._process_attachment_queue(self.application, force=True)
            await asyncio.gather(*self.bridge.receipt_tasks)

    def restart_as(self, new_id, *, transcript=None):
        """s-one stops; new_id continues the same transcript (resume)."""
        same = transcript or self.starling.transcript
        self.bridge.state.set_setting("transcript:s-one", str(self.starling.transcript))
        self.starling.sessions = {"s-one": False, new_id: True}
        original = self.starling.inspect

        async def inspect(session_id):
            info = await original(session_id)
            if session_id == new_id:
                info["claude"]["transcript"] = str(same)
            return info

        self.starling.inspect = inspect

    async def test_waiting_message_follows_the_resumed_conversation(self):
        self.starling.sessions = {"s-one": False}
        await self.text(1, "про деревки")
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "blocked")
        self.restart_as("s-new")
        await self.drain()
        self.assertEqual(self.items()[0]["session_id"], "s-new")
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertEqual([call[0] for call in self.starling.calls], ["s-new"])

    async def test_resume_wakes_the_stopped_queue_before_its_timer(self):
        self.starling.sessions = {"s-one": False}
        await self.text(1, "ждёт возобновления")
        await self.bridge._attachment_worker(self.application, "s-one")
        self.assertIn("s-one", self.bridge.attachment_timers)
        self.bridge._schedule_attachment_queue.reset_mock()
        self.restart_as("s-new")
        await self.bridge._refresh_live_owners()
        self.bridge._wake_recovered_attachment_queues(self.application)
        self.bridge._schedule_attachment_queue.assert_called_once_with(
            self.application, session_id="s-one", wake=True,
        )

    async def test_an_unrelated_live_session_never_receives_the_queue(self):
        # Queued while s-one was the live recipient; s-one stops before delivery.
        self.starling.sessions = {"s-one": True, "s-two": True}
        await self.text(1, "только своей беседе")
        self.starling.sessions = {"s-one": False, "s-two": True}
        await self.drain()
        self.assertEqual(self.items()[0]["session_id"], "s-one")
        self.assertEqual(self.items()[0]["status"], "blocked")
        self.assertFalse(self.starling.calls)

    async def test_new_message_after_a_confirmed_stop_goes_to_the_live_session(self):
        self.starling.sessions = {"s-one": False, "s-two": True}
        await self.text(1, "новое после закрытия")
        self.assertEqual(self.items()[0]["session_id"], "s-two")
        self.assertEqual(self.bridge.state.active_session(), "s-two")

    async def test_manual_reassign_moves_messages_marked_unavailable(self):
        self.starling.sessions = {"s-one": False}
        await self.text(1, "в мёртвую сессию")
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "blocked")
        self.bridge.state.reassign_attachments("s-one", "s-two", title="s-two")
        self.assertEqual(self.items()[0]["session_id"], "s-two")

    async def test_settled_failures_stay_with_the_stopped_session(self):
        self.starling.sessions = {"s-one": False}
        await self.text(1, "ждёт")
        await self.drain()
        failed_id = self.items()[0]["id"]
        self.bridge.state._db.execute("UPDATE attachment_queue SET status='failed',last_error='отказ' WHERE id=?", (failed_id,))
        self.bridge.state._db.commit()
        await self.text(2, "ждёт тоже")
        self.restart_as("s-new")
        await self.drain()
        rows = {row["id"]: row for row in self.items()}
        self.assertEqual(rows[failed_id]["session_id"], "s-one")
        self.assertEqual(rows[failed_id]["status"], "failed")
        self.assertEqual([call[1] for call in self.starling.calls], ["ждёт тоже"])

    async def test_late_acknowledgment_is_looked_up_where_the_paste_went(self):
        from starling.starling import StarlingError
        await self.text(1, "альбом")

        async def unproven(session_id, text, *, delivery_id=None):
            self.starling.calls.append((session_id, text, delivery_id))
            raise StarlingError("A previous exact delivery may have pasted without acceptance proof; refusing duplicate paste")

        original = self.starling.send
        self.starling.send = unproven
        await self.drain()
        self.starling.send = original
        self.assertEqual(self.items()[0]["status"], "uncertain")
        await self.text(2, "про деревки")
        looked = []

        def adopt_late(session_id, delivery_id, text, since):
            looked.append(session_id)
            return 9 if session_id == "s-one" else None

        self.restart_as("s-new")
        self.bridge.starling.fast = Mock(spec=["outcome"], outcome=lambda *args: (
            "" if adopt_late(*args) is None else "delivered"))
        await self.drain()
        # 08.12: starling confirms s-one stopped, so the first poll is not held.
        # The uncertain paste is still looked up where it went before the
        # next message goes on, and nothing is pasted twice.
        self.assertEqual(looked, ["s-one"])
        self.assertEqual([call[0] for call in self.starling.calls], ["s-one", "s-new"])
        rows = self.items()
        self.assertEqual(rows[0]["status"], "delivered")
        self.assertEqual(rows[1]["status"], "delivered")
        self.assertEqual(rows[1]["session_id"], "s-new")
