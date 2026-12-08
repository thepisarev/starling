"""Private-topic intake and general commands on the production handlers."""
import tempfile
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import AsyncMock, Mock, patch

from telegram.ext import ApplicationHandlerStop

from starling.bot import Bridge
from starling.work_cards import WorkTurn
import test_routing


class TopicIntakeFixture(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.bridge = Bridge(test_routing.RoutingTests.config(Path(self.directory.name)))
        self.addCleanup(self.bridge.state.close)
        self.addAsyncCleanup(self.bridge.message_ledger.run, self.bridge.message_ledger.close)
        self.addAsyncCleanup(self.bridge.stop_background)
        self.bridge.topics.enabled = True
        self.bridge.topics.username = "test_bot"
        self.sessions = [
            {"id": "s-a", "active": True, "title": "One"},
            {"id": "s-b", "active": True, "title": "Two"},
        ]
        self.bridge._cache_live_sessions(self.sessions)
        self.bridge.state.set_active_session("s-a")
        self.bridge.state.set_owner_chat(1)
        self.attempt = self.bridge.state.begin_topic(1, "s-b", "Two", time.time())
        self.bridge.state.finish_topic(self.attempt, 70)
        self.bot = NS(id=100, send_message=AsyncMock())
        self.ctx = NS(bot=self.bot, args=[])
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge._background_receipt = Mock()

    def update(self, ident=10, **kwargs):
        fields = dict(message_thread_id=70, message_id=ident, reply_to_message=None,
                      reply_text=AsyncMock(), get_bot=lambda: self.bot, text="Go")
        fields.update(kwargs)
        message = NS(**fields)
        return NS(effective_message=message, message=message, update_id=ident,
                  effective_chat=NS(type="private", id=1), effective_user=NS(id=1))


class TopicIntakeTests(TopicIntakeFixture):
    def prepare_topic_drafts(self):
        self.sessions[1]["claude"] = {"status": "busy", "sessionId": "generation"}
        self.bridge._set_live_owners(self.sessions)
        self.bridge.state.set_work_view(True)
        self.bot.send_message.return_value = NS(message_id=90)
        self.bot.send_message_draft = AsyncMock(return_value=True)
        turn = WorkTurn("generation", "turn", 1, 5, text="Черновик")
        self.bridge.work_cards.turns["s-b"] = turn
        return turn

    async def test_text_voice_file_and_command_persist_topic_recipient_and_keep_drafts(self):
        turn = self.prepare_topic_drafts()
        self.bridge._pending_text_questions = lambda: [{"session_id": "s-a"}]
        self.ctx.args = ["high"]
        inputs = [
            (self.bridge.text, self.update()),
            (self.bridge.voice, self.update(11, voice=NS(file_id="v", duration=3, file_size=500))),
            (self.bridge.attachment, self.update(12, document=NS(file_id="f", file_name="a.txt"))),
            (self.bridge.effort, self.update(13, text="/effort high")),
        ]
        with patch("starling.work_cards.monotonic", return_value=20) as clock:
            for handler, update in inputs:
                with self.subTest(handler=handler.__name__):
                    self.bot.send_message_draft.reset_mock()
                    clock.return_value += 2  # past the draft pacing interval
                    await self.bridge._session_send(self.bot, "s-b", self.bot.send_message,
                                                    chat_id=1, text="Ответ")
                    turn.text = f"Черновик {update.update_id}"
                    await self.bridge.work_cards.show(self.bot, "s-b", turn, 10)
                    self.bot.send_message_draft.assert_awaited_once()

                    await handler(update, self.ctx)
                    item = self.bridge.state.attachment_for_message(update.message.message_id)
                    self.assertEqual(item["session_id"], "s-b")
                    self.assertTrue(item["input_in_session_topic"])
                    clock.return_value += 2
                    turn.text += " продолжение"
                    await self.bridge.work_cards.show(self.bot, "s-b", turn, 12)
                    # 08.12: the owner's input no longer hides the status line.
                    self.assertEqual(self.bot.send_message_draft.await_count, 2)
        self.assertEqual(self.bridge.state.active_session(), "s-a")

    async def test_routing_receipt_from_general_stays_in_general(self):
        turn = self.prepare_topic_drafts()
        self.bridge.state.set_active_session("s-b")
        self.bot.set_message_reaction = AsyncMock()
        self.bot.edit_message_text = AsyncMock()
        await self.bridge.text(self.update(message_thread_id=None), self.ctx)
        self.assertEqual(self.bridge.state.attachment_for_message(10)["session_id"], "s-b")
        await self.bridge._sync_delivery_signals(self.bot)
        self.bot.send_message.assert_awaited_once()
        receipt = self.bot.send_message.await_args.kwargs
        self.assertEqual(receipt["text"], "👀 → Two")
        self.assertNotIn("message_thread_id", receipt)
        self.assertEqual(self.bridge.state.route_for_message(90), "s-b")

        delivery = self.bridge.state.prepare_attachment_delivery("s-b")
        self.bridge.state.start_attachment_delivery(delivery["id"])
        self.bridge.state.finish_attachment_delivery(delivery["id"])
        await self.bridge._sync_delivery_signals(self.bot)
        self.bot.edit_message_text.assert_awaited_once_with(chat_id=1, message_id=90, text="→ Two")
        self.bot.send_message.assert_awaited_once()

        await self.bridge._session_send(self.bot, "s-b", self.bot.send_message, chat_id=1, text="Ответ")
        await self.bridge.work_cards.show(self.bot, "s-b", turn, 10)
        self.bot.send_message_draft.assert_awaited_once()
        self.assertEqual(self.bot.send_message_draft.await_args.kwargs["message_thread_id"], 70)

    async def test_no_routing_receipt_for_input_from_session_topic(self):
        self.bot.set_message_reaction = AsyncMock()
        await self.bridge.text(self.update(), self.ctx)
        await self.bridge._sync_delivery_signals(self.bot)
        self.bot.send_message.assert_not_awaited()
        self.bot.set_message_reaction.assert_awaited_once_with(chat_id=1, message_id=10, reaction="👀")

        delivery = self.bridge.state.prepare_attachment_delivery("s-b")
        self.bridge.state.start_attachment_delivery(delivery["id"])
        self.bridge.state.finish_attachment_delivery(delivery["id"])
        await self.bridge._sync_delivery_signals(self.bot)
        self.bot.send_message.assert_not_awaited()
        self.bot.set_message_reaction.assert_awaited_with(chat_id=1, message_id=10, reaction="👌")

    async def test_terminal_control_receipt_uses_general_and_skips_its_topic(self):
        self.bot.set_message_reaction = AsyncMock()
        general = self.update(message_thread_id=None)
        general.message.reply_text.return_value = NS(message_id=90)
        await self.bridge._delivery_receipt(general, "s-b", "Two")
        general.message.reply_text.assert_awaited_once_with("→ Two")
        self.assertEqual(self.bridge.state.route_for_message(90), "s-b")

        topic = self.update(11)
        await self.bridge._delivery_receipt(topic, "s-b", "Two")
        topic.message.reply_text.assert_not_awaited()
        self.bot.send_message.assert_not_awaited()

    async def test_reply_wins_and_known_topic_survives_disabled_capability(self):
        self.bridge.state.remember_route(25, "s-a")
        reply = self.update(reply_to_message=NS(message_id=25))
        self.assertEqual((await self.bridge._capture_text_route(reply))["session_id"], "s-a")
        self.assertEqual(await self.bridge._resolve_target(reply), "s-a")
        self.assertEqual(await self.bridge._resolve_target(self.update(message_thread_id=None)), "s-a")
        self.bridge.topics.enabled = False
        self.assertEqual(await self.bridge._resolve_target(self.update()), "s-b")

    async def test_closed_topic_stops_every_kind_of_intake(self):
        self.bridge.state.set_topic_status(self.attempt, "open", "closed")
        for ident, text in enumerate(["go", "", "/effort high"], start=30):
            update = self.update(ident, text=text)
            with self.assertRaises(ApplicationHandlerStop):
                await self.bridge.guard(update, self.ctx)
            args, kwargs = update.message.reply_text.await_args
            self.assertIn("/sessions", args[0])
            self.assertEqual(kwargs["message_thread_id"], 70)
            self.assertTrue(self.bridge.state.update_processed(ident))
            self.assertIsNone(self.bridge.state.attachment_for_message(ident))

    async def test_closed_topic_service_event_is_silent(self):
        self.bridge.state.set_topic_status(self.attempt, "open", "closed")
        update = self.update(40, text=None, forum_topic_closed=NS())
        with self.assertRaises(ApplicationHandlerStop):
            await self.bridge.guard(update, self.ctx)
        update.message.reply_text.assert_not_awaited()
        self.assertTrue(self.bridge.state.update_processed(40))

    async def test_general_sessions_contains_link_to_existing_thread(self):
        self.bridge.starling = NS(list_sessions=AsyncMock(return_value=self.sessions), close=AsyncMock())
        update = self.update(text="/sessions")
        await self.bridge.sessions(update, self.ctx)
        kwargs = self.bot.send_message.await_args.kwargs
        self.assertNotIn("message_thread_id", kwargs)
        links = [button.url for row in kwargs["reply_markup"].inline_keyboard for button in row if button.url]
        self.assertEqual(links, ["https://t.me/test_bot/70"])
        update.message.reply_text.assert_not_awaited()

    async def test_only_bot_authored_creation_recovers_an_intent(self):
        self.bridge.state.begin_topic(1, "s-c", "Three", time.time())
        for sender in [1, self.bot.id]:
            update = self.update(sender + 200, message_thread_id=71, forum_topic_created=NS(name="Three"),
                                 from_user=NS(id=sender), date=datetime.now(timezone.utc))
            update.effective_user = update.message.from_user
            with self.assertRaises(ApplicationHandlerStop):
                await self.bridge.guard(update, self.ctx)
            row = self.bridge.state.topic(1, "s-c")
            self.assertEqual(row["thread_id"], 71 if sender == self.bot.id else None)
