import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram.error import BadRequest, Forbidden, NetworkError, TimedOut

from starling.bot import Bridge
import test_watcher


class TopicDeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.config = test_watcher.WatcherTests().config(Path(temporary.name))
        self.bridge = Bridge(self.config)
        self.addCleanup(self.bridge.state.close)
        self.bridge.state.set_owner_chat(100)
        self.bridge.topics.enabled = True
        self.info = {"id": "s-one", "active": True, "title": "Первая", "claude": {"status": "busy"}}
        self.bridge._set_live_owners([self.info])
        # 08.12: a session gets a topic once the owner talks to it.
        self.bridge.state.set_setting("topic_wanted:s-one", "1")
        self.bot = SimpleNamespace(
            create_forum_topic=AsyncMock(side_effect=[SimpleNamespace(message_thread_id=i) for i in (12, 34)]),
            send_document=AsyncMock(return_value=SimpleNamespace(message_id=72)),
            send_message=AsyncMock(return_value=SimpleNamespace(message_id=73, message_thread_id=12)),
            send_chat_action=AsyncMock(), edit_message_text=AsyncMock(),
            _post=AsyncMock(return_value={"message_id": 74}),
        )
        self.bridge._reserve_outgoing = AsyncMock(return_value=True)

    async def test_confirmed_setting_survives_get_me_failure_and_allows_immediate_probe(self):
        topics = self.bridge.topics
        await topics.cloud_settings(AsyncMock(return_value={"id": 1, "username": "bridge",
                                                           "has_topics_enabled": True}))
        request = AsyncMock(side_effect=[True, TimedOut()])
        await topics.cloud_settings(request, {"has_topic_sidebar": True})
        self.assertTrue(topics.enabled)
        self.assertTrue(topics.sidebar)
        self.assertEqual(topics.username, "bridge")
        self.bot.get_me = AsyncMock(return_value=SimpleNamespace(has_topic_sidebar=False))
        await topics.refresh(self.bot)
        self.bot.get_me.assert_awaited_once()
        self.assertFalse(topics.sidebar)

    async def test_durable_rich_reply_without_header_and_cloud_transport(self):
        key = self.bridge._enqueue_text("s-one", "Первая", "Ответ", "first")
        await self.bridge._deliver_item(self.bot, 100, key, explicit=True)
        self.assertEqual(self.bot._post.await_args.kwargs["data"], {
            "chat_id": 100, "message_thread_id": 12, "rich_message": {"markdown": "Ответ"},
        })
        self.bridge.config = replace(self.config, telegram_api_base="http://local")
        with patch("starling.bot._cloud_send_rich_message", new=AsyncMock(return_value=81)) as send:
            await self.bridge._send_rich_markdown(self.bot, 100, "**next**", session_id="s-one")
        self.assertEqual(send.await_args.kwargs["message_thread_id"], 12)
        self.bot.create_forum_topic.assert_awaited_once_with(chat_id=100, name="Первая")

    async def test_owner_deleted_thread_falls_back_and_stays_in_general(self):
        self.bot.send_message.side_effect = [BadRequest("TOPIC_DELETED"), SimpleNamespace(message_id=80),
                                             SimpleNamespace(message_id=81)]
        async def card(text):
            return await self.bridge._send_background_message(
                self.bot, _session_id="s-one", chat_id=100, text=text)
        await card("⏸")
        await card("продолжение")
        seen = [call.kwargs for call in self.bot.send_message.await_args_list]
        # 08.12: a topic the owner deleted is not recreated while the session runs.
        self.assertEqual([v.get("message_thread_id") for v in seen], [12, None, None])
        self.assertIn("Первая · Claude", seen[1]["text"])
        self.assertIn("⏸", seen[1]["text"])
        self.assertEqual(self.bot.create_forum_topic.await_count, 1)

    async def test_only_definite_thread_refusal_can_fall_back(self):
        for error in (TimedOut(), NetworkError("connection lost"), BadRequest("bad markup"),
                      Forbidden("bot was blocked by the user")):
            with self.subTest(error=error):
                self.bot.send_message.reset_mock()
                self.bot.send_message.side_effect = error
                with self.assertRaises(type(error)):
                    await self.bridge._session_send(self.bot, "s-one", self.bot.send_message,
                                                    chat_id=100, text="Ответ")
                self.bot.send_message.assert_awaited_once_with(chat_id=100, message_thread_id=12, text="Ответ")

    async def test_late_receipt_tries_closed_topic_without_reopening(self):
        attempt = self.bridge.state.begin_topic(100, "s-one", "Первая", 1)
        self.bridge.state.finish_topic(attempt, 12)
        self.bridge.state.set_topic_status(attempt, "open", "closed")
        self.bridge._set_live_owners([])
        self.bot.send_message.side_effect = [BadRequest("TOPIC_CLOSED"), SimpleNamespace(message_id=80)]
        await self.bridge._session_send(self.bot, "s-one", self.bot.send_message, chat_id=100, text="Принято")
        threaded, general = [call.kwargs for call in self.bot.send_message.await_args_list]
        self.assertEqual(threaded, {"chat_id": 100, "message_thread_id": 12, "text": "Принято"})
        self.assertIn("Первая · Claude", general["text"])
        self.assertEqual(self.bridge.state.topic(100, "s-one")["status"], "closed")

    async def test_final_delivery_reaches_thread_before_the_card_and_removal(self):
        await self.bridge.topics.thread_for(self.bot, 100, "s-one", "Первая")
        self.bridge._set_live_owners([])
        self.bridge.starling = SimpleNamespace(inspect=AsyncMock(return_value={"active": False}))
        self.bot.delete_forum_topic = AsyncMock()
        item = self.bridge.state.enqueue_delivery("s-one", "final", {})
        await self.bridge._sync_session_topics(self.bot, [])
        self.bot.send_message.assert_not_awaited()
        self.bot.delete_forum_topic.assert_not_awaited()
        await self.bridge._session_send(self.bot, "s-one", self.bot.send_message, chat_id=100, text="Ответ")
        self.bridge.state.update_delivery(item, status="sent")
        await self.bridge._sync_session_topics(self.bot, [])
        answer, card = [call.kwargs for call in self.bot.send_message.await_args_list]
        self.assertEqual(answer, {"chat_id": 100, "message_thread_id": 12, "text": "Ответ"})
        self.assertNotIn("message_thread_id", card)
        self.assertTrue(card["text"].startswith("✓ Первая · завершена"))
        self.bot.delete_forum_topic.assert_awaited_once_with(chat_id=100, message_thread_id=12)
        self.assertEqual(self.bridge.state.topic(100, "s-one")["status"], "ended")

    async def test_large_file_waits_longer_than_the_default_upload_timeout(self):
        import tempfile
        from starling.bot import upload_timeout
        with tempfile.TemporaryDirectory() as tmp:
            big = Path(tmp) / "book.pdf"
            big.write_bytes(b"x" * 11_000_000)
            self.assertAlmostEqual(upload_timeout(big), 170.0)
            await self.bridge._send_file(self.bot, 100, big, filename="book.pdf", caption="", session_id="s-one")
            kwargs = self.bot.send_document.await_args.kwargs
            self.assertEqual((kwargs["read_timeout"], kwargs["write_timeout"]), (170.0, 170.0))
        self.assertEqual(upload_timeout(Path("/nonexistent")), 60.0)

    async def test_media_typing_and_compaction_edit_address(self):
        await self.bridge._send_file(self.bot, 100, Path("result.txt"),
                                     filename="result.txt", caption="Результат", session_id="s-one")
        self.assertEqual(self.bot.send_document.await_args.kwargs["message_thread_id"], 12)
        self.bridge.state.set_active_session("s-one")
        await self.bridge._send_typing_status(SimpleNamespace(bot=self.bot), [self.info])
        self.bot.send_chat_action.assert_awaited_once_with(chat_id=100, message_thread_id=12, action="typing")
        self.bridge.state.set_active_session("s-other")
        await self.bridge._compact_message(self.bot, "s-one", "Первая", 80, event_id="start")
        self.assertEqual(self.bot.send_message.await_args.kwargs["message_thread_id"], 12)
        await self.bridge._compact_message(self.bot, "s-one", "Первая", 80, after=20, completed=True,
                                           event_id="finish")
        edit = self.bot.edit_message_text.await_args.kwargs
        self.assertEqual((edit["chat_id"], edit["message_id"]), (100, 73))
        self.assertNotIn("· Claude", edit["text"])

    async def test_draft_guard_and_reply_reference(self):
        from starling.work_cards import WorkTurn

        self.bot.send_message_draft = AsyncMock(return_value=True)
        self.info["claude"]["sessionId"] = "generation"
        self.bridge.state.set_owner_chat(self.config.allowed_user_id)
        self.bridge.state.set_work_view(True)
        attempt = self.bridge.state.begin_topic(self.config.allowed_user_id, "s-one", "Первая", 1)
        self.bridge.state.finish_topic(attempt, 12)
        turn = WorkTurn("generation", "turn", 1, 5, text="черновик")
        self.bridge.work_cards.turns["s-one"] = turn
        await self.bridge.work_cards.show(self.bot, "s-one", turn, 10)
        self.bot.send_message_draft.assert_not_awaited()
        await self.bridge._send_file(self.bot, self.config.allowed_user_id, Path("result.txt"),
                                     filename="result.txt", caption="Результат", session_id="s-one")
        await self.bridge.work_cards.show(self.bot, "s-one", turn, 10)
        draft = self.bot.send_message_draft.await_args.kwargs
        self.assertEqual((draft["message_thread_id"], draft["text"]), (12, "черновик"))
        await self.bridge._session_send(self.bot, "s-one", self.bot.send_message, chat_id=100,
                                        reply_to_message_id=91, text="Принято")
        reply = self.bot.send_message.await_args.kwargs
        self.assertEqual((reply["message_thread_id"], reply["reply_to_message_id"]), (12, 91))

    async def test_full_html_message_survives_fallback_for_stopped_session(self):
        formatted = "<pre>" + "x" * 4084 + "</pre>"
        self.bridge._set_live_owners([])
        await self.bridge._session_send(self.bot, "s-one", self.bot.send_message, chat_id=100,
                                        parse_mode="HTML", text=formatted)
        self.bot.create_forum_topic.assert_not_awaited()
        self.bridge._reserve_outgoing.assert_awaited_once_with(self.bot, session_id="s-one")
        label, body = [call.kwargs for call in self.bot.send_message.await_args_list]
        self.assertIn("Первая", label["text"])
        self.assertEqual(body, {"chat_id": 100, "parse_mode": "HTML", "text": formatted})

    async def test_startup_receipt_does_not_create_topic_for_stopped_session(self):
        self.bridge.live_owners = None
        self.bridge.registry_available = False
        self.bridge.starling = SimpleNamespace(inspect=AsyncMock(return_value={"active": False}))
        await self.bridge._session_send(self.bot, "s-old", self.bot.send_message, chat_id=100, text="Принято")
        self.bot.create_forum_topic.assert_not_awaited()
        self.assertNotIn("message_thread_id", self.bot.send_message.await_args.kwargs)
        self.assertEqual(self.bridge.state.route_for_message(73), "s-old")

    def typing_session(self, sid, status, thread=None):
        if thread is not None:
            # Space out the existing topics beyond the creation rate limit.
            topic = self.bridge.state.begin_topic(100, sid, sid, thread * 60)
            self.assertEqual(self.bridge.state.finish_topic(topic, thread), thread)
        return {"id": sid, "active": True, "claude": {"status": status}}

    async def test_typing_in_open_busy_topics_and_general(self):
        sessions = [
            self.typing_session("busy", "busy", 12),
            self.typing_session("pending", "idle", 34),
            self.typing_session("idle", "idle", 56),
            self.typing_session("waiting", "waiting", 78),
            self.typing_session("card", "busy", 90),
            self.typing_session("stopped", "busy", 91),
            self.typing_session("unselected", "busy"),
            self.typing_session("selected", "busy"),
        ]
        self.bridge._set_live_owners(sessions)
        self.bridge.state.set_active_session("selected")
        self.bridge.state.set_setting("waiting_card_id:card", "123")
        self.bridge.session_stopped_at["stopped"] = 1
        for sid in ("pending", "waiting"):
            self.bridge.state.save_cursor(sid, claude_session_id=None, transcript_path=None,
                                          byte_offset=0, last_status="idle", pending=True)
        await self.bridge._send_typing_status(SimpleNamespace(bot=self.bot), sessions)
        self.assertCountEqual([c.kwargs.get("message_thread_id") for c in
                               self.bot.send_chat_action.await_args_list], [12, 34, None])
        self.bot.create_forum_topic.assert_not_awaited()
        self.bridge._reserve_outgoing.assert_not_awaited()

    async def test_typing_cap_cooldown_and_errors_leave_topics_open(self):
        sessions = [self.typing_session(f"s-{i}", "busy", i) for i in range(1, 11)]
        self.bridge._set_live_owners(sessions)
        app = SimpleNamespace(bot=self.bot)
        self.bot.send_chat_action.side_effect = NetworkError("connection lost")
        with patch("starling.bot.time.monotonic", return_value=100) as clock:
            await self.bridge._send_typing_status(app, sessions)
            self.assertEqual(self.bot.send_chat_action.await_count, 8)
            clock.return_value += 3.99
            await self.bridge._send_typing_status(app, sessions)
            self.assertCountEqual([c.kwargs["message_thread_id"] for c in
                                   self.bot.send_chat_action.await_args_list], range(1, 11))
            clock.return_value = 104
            await self.bridge._send_typing_status(app, sessions)
            self.assertEqual(self.bot.send_chat_action.await_count, 18)
        self.assertTrue(all(self.bridge.state.topic(100, row["id"])["status"] == "open"
                            for row in sessions))
        self.bot.create_forum_topic.assert_not_awaited()

    async def test_typing_leaves_reply_budget_and_skips_empty_bucket(self):
        sessions = [self.typing_session("busy", "busy", 12)]
        self.bridge._set_live_owners(sessions)
        limiter = self.bridge.outbound
        limiter._clock = lambda: 100
        tokens = limiter._tokens
        await self.bridge._send_typing_status(SimpleNamespace(bot=self.bot), sessions)
        self.assertEqual(limiter._tokens, tokens)
        sessions = [self.typing_session("next", "busy", 13)]
        self.bridge._set_live_owners(sessions)
        limiter._tokens = 0
        await self.bridge._send_typing_status(SimpleNamespace(bot=self.bot), sessions)
        self.bot.send_chat_action.assert_awaited_once()
