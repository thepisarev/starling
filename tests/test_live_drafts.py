import asyncio
import hashlib
import json
import uuid
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telegram.error import RetryAfter, TimedOut

from test_work_cards import ActivityFixture


class LiveDraftTests(ActivityFixture, unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        super().setUp()
        clock = patch("starling.work_cards.monotonic", side_effect=lambda: self.now)
        clock.start()
        self.addCleanup(clock.stop)
        language = patch.dict("os.environ", {"BOT_LANG": "ru"})
        language.start()
        self.addCleanup(language.stop)
        self.send = self.bot.send_message_draft
        self.bridge.work_cards.record_bot_message("one")

    async def owner_text(self, message_id):
        self.now += .01
        self.bridge._cache_live_sessions([self.info])
        self.bridge.state.set_active_session("one")
        user_id = self.config.allowed_user_id
        message = SimpleNamespace(text="Ещё одно сообщение", message_id=message_id,
                                  reply_text=AsyncMock(), get_bot=lambda: self.bot)
        update = SimpleNamespace(effective_chat=SimpleNamespace(id=user_id, type="private"),
                                 effective_user=SimpleNamespace(id=user_id),
                                 effective_message=message, update_id=message_id)
        with patch.object(self.bridge, "_schedule_attachment_queue", Mock()), \
             patch.object(self.bridge, "_background_receipt", Mock()):
            await self.bridge.text(update, SimpleNamespace(bot=self.bot))
        self.assertEqual(self.bridge.state.attachment_for_message(message_id)["session_id"], "one")

    async def bot_message(self, session_id="one"):
        await self.bridge._session_send(self.bot, session_id, self.bot.send_message,
                                        chat_id=self.config.allowed_user_id, text="Ответ")

    def frame(self, text, index=0, message="msg", turn="t", final=False):
        self.now += .01
        directory = self.config.data_dir / "activity"
        directory.mkdir(exist_ok=True)
        key = hashlib.sha256(b"one").hexdigest()[:16]
        path = directory / f"{int(self.now * 1e9):020}-{key}-{uuid.uuid4().hex}.display.json"
        path.write_text(json.dumps({"_kzc_id": "one", "session_id": "generation",
            "_created_at": self.now, "hook_event_name": "MessageDisplay",
            "turn_id": turn, "message_id": message, "index": index, "delta": text, "final": final}))

    def assert_draft(self, expected):
        self.assertEqual(self.send.await_args.kwargs["text"].encode("utf-8"), expected.encode("utf-8"))

    async def test_owner_message_suppresses_frames_until_session_reply(self):
        await self.owner_text(10)
        self.frame("first")
        await self.tick(5)
        self.send.assert_not_awaited()
        turn = self.bridge.work_cards.turns["one"]

        await self.bot_message("two")
        await self.tick(2)
        self.send.assert_not_awaited()
        await self.bot_message()
        await self.tick()
        self.assert_draft("first")
        draft_id = self.send.await_args.kwargs["draft_id"]

        await self.owner_text(11)
        self.frame(" update", index=1)
        await self.tick(2)
        self.send.assert_awaited_once()
        self.assertIs(self.bridge.work_cards.turns["one"], turn)
        await self.bot_message()
        await self.tick()
        self.assertEqual(self.send.await_count, 2)
        self.assert_draft("first update")
        self.assertEqual(self.send.await_args.kwargs["draft_id"], draft_id)

    async def test_draft_typing_edit_reaction_and_failed_send_do_not_anchor(self):
        async def owner_writes_during_draft(**kwargs):
            await self.owner_text(10)
            return True

        self.send.side_effect = owner_writes_during_draft
        self.frame("first")
        await self.tick(5)
        self.send.assert_awaited_once()
        self.send.side_effect = None

        self.bot.send_chat_action = AsyncMock(return_value=True)
        await self.bridge._send_typing_status(SimpleNamespace(bot=self.bot), [self.info])
        self.bot.send_chat_action.assert_awaited_once()
        self.bot.edit_message_text.return_value = SimpleNamespace(message_id=123)
        await self.bridge._retire_delivery_notice(self.bot, self.config.allowed_user_id, 123)
        self.bot.edit_message_text.assert_awaited_once()
        self.bot.set_message_reaction = AsyncMock(return_value=True)
        await self.bridge._set_delivery_reaction(self.bot, self.config.allowed_user_id, 10, "👌")
        self.bot.set_message_reaction.assert_awaited_once()
        self.bot.send_message.side_effect = TimedOut()
        with self.assertRaises(TimedOut):
            await self.bot_message()

        self.frame(" update", index=1)
        await self.tick(2)
        self.send.assert_awaited_once()

    async def test_restart_requires_a_new_bot_message(self):
        await self.bot_message()
        self.bridge = self.make_bridge()
        self.frame("after restart")
        await self.tick(5)
        self.send.assert_not_awaited()
        await self.bot_message()
        await self.tick()
        self.assert_draft("after restart")

    async def test_general_command_blocks_draft_before_routing_or_reply(self):
        self.frame("working")
        user_id = self.config.allowed_user_id
        message = SimpleNamespace(text="/v on")
        update = SimpleNamespace(effective_chat=SimpleNamespace(id=user_id, type="private"),
                                 effective_user=SimpleNamespace(id=user_id),
                                 effective_message=message, message=message, update_id=10)
        with patch.object(self.bridge, "_refresh_live_owners", AsyncMock()):
            await self.bridge.guard(update, SimpleNamespace(bot=self.bot))
            await self.bridge.registry_refresh_task
        await self.tick(5)
        self.send.assert_not_awaited()

        await self.bot_message()
        await self.tick()
        self.assert_draft("working")

    async def test_animated_pulse_emoji_replaces_the_frame_and_does_not_force_updates(self):
        object.__setattr__(self.config, "pulse_emoji_id", "5242640383774601803")  # frozen dataclass
        self.emit("PreToolUse", tool_name="Read", target="RAW TARGET")
        await self.tick(5)
        status = self.send.await_args.kwargs
        # 08.12: the entity covers the emoji its sticker is bound to; over "✻"
        # Telegram refused every draft with ENTITY_TEXT_INVALID.
        self.assert_draft("✳️ ◇ Read")
        emoji = [e for e in status["entities"] if e.type == "custom_emoji"]
        self.assertEqual([(e.offset, e.length, e.custom_emoji_id) for e in emoji], [(0, 2, "5242640383774601803")])
        sent = self.send.await_count
        # A new event that only advances the pulse frame leaves the text unchanged.
        self.emit("PostToolUse", tool_name="Read", target="RAW TARGET")
        await self.tick(2)
        self.assertEqual(self.send.await_count, sent)

    async def test_refused_animated_star_falls_back_to_the_plain_status(self):
        from telegram.error import BadRequest
        object.__setattr__(self.config, "pulse_emoji_id", "5242640383774601803")  # frozen dataclass
        self.send.side_effect = [BadRequest("ENTITY_TEXT_INVALID"), None]
        self.emit("PreToolUse", tool_name="Read", target="RAW TARGET")
        await self.tick(5)
        await self.tick(2)
        status = self.send.await_args.kwargs
        self.assertFalse(any(e.type == "custom_emoji" for e in status["entities"]))
        self.assertEqual(self.send.await_count, 2)

    async def test_one_draft_across_tool_and_text_blocks_without_card_or_summary(self):
        self.emit("PreToolUse", tool_name="Read", target="RAW TARGET")
        await self.tick(4.99)
        self.send.assert_not_awaited()
        await self.tick(.01)
        status = self.send.await_args.kwargs
        self.assert_draft("✢ ◇ Read")
        self.assertEqual(set(status), {"chat_id", "draft_id", "text", "entities"})
        # 07.12: the status line is a quoted italic line, never plain like a message.
        self.assertEqual([(e.type, e.offset, e.length) for e in status["entities"]],
                         [("blockquote", 0, 8), ("italic", 0, 8)])
        self.frame("x" * 4500 + " " + self.config.telegram_bot_token + " password=secret")
        await self.tick(1.48)
        self.send.assert_awaited_once()
        await self.tick(.02)
        preview = self.send.await_args.kwargs
        self.assertEqual(preview["draft_id"], status["draft_id"])
        self.assertEqual(len(preview["text"]), 4096)
        self.assertNotIn("secret", preview["text"])
        self.assertNotIn(self.config.telegram_bot_token, preview["text"])
        self.assertNotIn("entities", preview)  # the typed answer stays plain text
        await self.tick(19)
        self.assertEqual(self.send.await_count, 3)
        self.assertEqual(self.send.await_args.kwargs, preview)
        self.frame("", index=1, final=True)
        await self.tick(2)
        self.assert_draft("✶ ◇ Read")
        await self.tick(120)
        self.assert_draft("💤 2 мин  ◇ Read")
        self.emit("Stop")
        await self.tick(2)
        await self.tick(20)
        self.assertEqual(self.send.await_count, 5)
        self.bot.send_message.assert_not_awaited()
        self.bot.edit_message_text.assert_not_awaited()

    async def test_short_and_waiting_turns(self):
        self.emit("PreToolUse", tool_name="Read")
        await self.tick(3)
        self.emit("Stop")
        await self.tick(30)
        self.send.assert_not_awaited()
        self.frame("start typing", turn="next")
        self.info["claude"]["status"] = "waiting"
        await self.tick(10)
        self.info["claude"]["status"] = "busy"
        self.bridge.state.set_setting("waiting_card_id:one", "678")
        await self.tick(10)
        self.send.assert_not_awaited()
        self.bridge.state.set_setting("waiting_card_id:one", "")
        await self.tick()
        self.assertEqual(self.send.await_args.kwargs["text"], "start typing")

    async def test_prompt_starts_clock_before_first_busy_snapshot(self):
        self.info["claude"]["status"] = "idle"
        self.emit("UserPromptSubmit")
        await self.tick()
        self.info["claude"]["status"] = "busy"
        await self.tick(5)
        self.assert_draft("✢")

    async def test_approved_status_lines(self):
        prompt = self.emit("UserPromptSubmit")
        start = prompt["_created_at"]
        await self.tick(5)
        self.assert_draft("✢")

        self.emit("PreToolUse", tool_name="Grep", kind="grep", desc="trainer_reviews", tool_use_id="search")
        await self.tick(2)
        self.assert_draft("✷ ⌕ trainer_reviews")
        self.now = start + 120
        self.emit("PreToolUse", tool_name="Read", kind="read", desc="state.py", tool_use_id="state")
        await self.tick()
        self.assert_draft("✶ 2 мин  ≡ state.py")

        self.now = start + 180
        self.emit("PostToolUse", tool_name="Grep", tool_use_id="search")
        self.emit("PostToolUse", tool_name="Read", tool_use_id="state")
        for agent in ("one", "two"):
            self.emit("SubagentStart", agent_id=agent)
            self.emit("PreToolUse", tool_name="Read", agent_id=agent, kind="read", desc="worker.py")
        self.emit("PreToolUse", tool_name="Edit", kind="edit", desc="bot.py")
        await self.tick()
        self.assert_draft("✻ 3 мин  ✎ bot.py  🤖 2")

        self.now = start + 240
        self.emit("SubagentStop", agent_id="one")
        self.emit("SubagentStop", agent_id="two")
        self.emit("PostToolUse", tool_name="Edit")
        self.emit("PreToolUse", tool_name="Bash", kind="plain", desc="прогон тестов моста", tool_use_id="tests")
        self.emit("PreToolUse", tool_name="Read", agent_id="worker", kind="read", desc="worker.py")
        self.emit("PostToolUse", tool_name="Read", agent_id="worker", kind="read", desc="worker.py")
        self.emit("PostToolUseFailure", tool_name="Bash", tool_use_id="tests")
        await self.tick()
        self.assert_draft("✽ 4 мин  ✗ прогон тестов моста")

        self.emit("PreToolUse", tool_name="Bash", kind="plain", desc="прогон тестов моста", tool_use_id="retry")
        await self.tick(2)
        self.assert_draft("· 4 мин  ❯ прогон тестов моста")
        self.now = start + 420
        await self.tick()
        self.assert_draft("💤 7 мин  ❯ прогон тестов моста")

    async def test_pulse_only_advances_for_events_and_wakes_after_quiet(self):
        row = self.emit("UserPromptSubmit")
        start = row["_created_at"]
        await self.tick(5)
        self.assert_draft("✢")
        await self.tick(19)
        self.assertEqual(self.send.await_count, 2)
        self.assert_draft("✢")
        self.now = start + 59
        await self.tick()
        self.assert_draft("✢")
        await self.tick(2)
        self.assert_draft("✢ 1 мин")
        self.now = start + 118
        await self.tick()
        self.assert_draft("✢ 1 мин")
        await self.tick(2)
        self.assert_draft("💤 2 мин")

        self.frame("answer ")
        self.frame("preview", index=1)
        await self.tick(2)
        self.assert_draft("answer preview")
        self.frame("preview", index=1)
        self.frame("", index=2, final=True)
        await self.tick(2)
        self.assert_draft("✻ 2 мин")

    async def test_result_error_survives_background_activity_until_next_step(self):
        self.emit("PreToolUse", tool_name="Bash", kind="plain", desc="Run checks", tool_use_id="cmd")
        self.emit("PostToolUse", tool_name="Bash", tool_use_id="cmd", result="err")
        await self.tick(5)
        self.assert_draft("✷ ✗ Run checks")

        self.emit("SubagentStart", agent_id="agent")
        self.emit("PreToolUse", tool_name="Read", agent_id="agent", kind="read", desc="worker.py")
        await self.tick(2)
        self.assert_draft("✻ ✗ Run checks  🤖 1")

        self.emit("PreToolUse", tool_name="Read", kind="read", desc="state.py", tool_use_id="file")
        await self.tick(2)
        self.assert_draft("✽ ≡ state.py  🤖 1")

    async def test_bash_description_takes_priority_over_active_task_and_action(self):
        self.emit("PostToolUse", tool_name="TaskUpdate", task_id="1", task_status="in_progress",
                  task_subject="Run checks", task_active_form="Running checks")
        self.emit("PreToolUse", tool_name="Bash", kind="command", desc="Inspect working tree",
                  tool_action="git status", tool_use_id="status")
        await self.tick(6)
        self.assert_draft("✷ ❯ Inspect working tree")

        self.emit("PostToolUse", tool_name="Bash", tool_use_id="status")
        self.emit("PreToolUse", tool_name="Bash", tool_action="npm run", tool_use_id="tests")
        await self.tick(2)
        self.assert_draft("✻ ❯ Running checks")
        await self.tick(20)
        self.assert_draft("✻ ❯ Running checks")

        self.emit("PostToolUse", tool_name="TaskUpdate", task_id="1", task_status="completed")
        await self.tick(2)
        self.assert_draft("✽ ❯ npm run")

    async def test_post_tool_uses_duration_when_start_is_missing(self):
        self.emit("PostToolUse", tool_name="Bash", tool_action="git status", duration_ms=5000)
        await self.tick(5)
        self.assert_draft("✢")
        self.emit("PostToolUseFailure", tool_name="Bash", tool_action="git status", duration_ms=5001)
        await self.tick(2)
        self.assert_draft("✷ ✗ git status")

    async def test_description_in_post_tool_replaces_task_fallback(self):
        self.emit("PostToolUse", tool_name="TaskUpdate", task_id="1", task_status="in_progress",
                  task_subject="Run checks")
        self.emit("PreToolUse", tool_name="Bash", tool_use_id="check")
        await self.tick(6)
        self.assert_draft("✷ ❯ Run checks")
        self.emit("PostToolUse", tool_name="Bash", tool_use_id="check", kind="command", desc="Inspect metrics")
        await self.tick(2)
        self.assert_draft("✶ ❯ Inspect metrics")

    async def test_action_appears_only_after_five_seconds_of_that_step(self):
        self.emit("PreToolUse", tool_name="Read", kind="read", desc="state.py")
        await self.tick(6)
        self.assert_draft("✢ ≡ state.py")

        self.emit("PreToolUse", tool_name="Bash", tool_action="git status", tool_use_id="short")
        self.emit("PostToolUse", tool_name="Bash", tool_action="git status", tool_use_id="short", duration_ms=200)
        await self.tick(6)
        self.assert_draft("✶ ≡ state.py")

        row = self.emit("PreToolUse", tool_name="Bash", tool_action="npm run", tool_use_id="long",
                        target="RAW COMMAND /private/path")
        await self.tick(5)
        self.assertEqual(self.now, row["_created_at"] + 5)
        self.assert_draft("✻ ≡ state.py")
        await self.tick(1.51)
        self.assert_draft("✻ ❯ npm run")

    async def test_invalid_action_has_no_label_and_failed_unlabelled_step_shows_cross(self):
        self.emit("PreToolUse", tool_name="Bash", tool_action="git /private/path", tool_use_id="cmd")
        await self.tick(61)
        self.assert_draft("✢ 1 мин")
        self.emit("PostToolUseFailure", tool_name="Bash", tool_use_id="cmd")
        await self.tick(2)
        self.assert_draft("✷ 1 мин  ✗")

    async def test_english_status_truncates_only_the_single_line(self):
        with patch.dict("os.environ", {"BOT_LANG": "en"}):
            self.emit("PreToolUse", tool_name="Bash", kind="command", desc="-")
            await self.tick(61)
            self.assert_draft("✢ 1 min")

            self.emit("PreToolUse", tool_name="Grep", kind="grep", desc="a" * 100)
            self.emit("SubagentStart", agent_id="agent")
            await self.tick(2)
            expected = "✶ 1 min  ⌕ " + "a" * 43 + "…  🤖 1"
            self.assertEqual(len(expected), 60)
            self.assert_draft(expected)

    async def test_draft_error_disables_whole_turn_and_never_delays_reply(self):
        limiter = self.bridge.outbound
        limiter._clock = lambda: self.now
        limiter._sleep = AsyncMock(side_effect=AssertionError("reply waited for draft cooldown"))
        self.send.side_effect = RetryAfter(30)
        self.frame("first")
        await self.tick(5)
        self.send.assert_awaited_once()
        reply = AsyncMock()
        await limiter.call(reply)
        reply.assert_awaited_once()
        self.frame("next", message="block2")
        self.send.side_effect = None
        await self.tick(40)
        self.send.assert_awaited_once()
        self.frame("new turn", turn="next")
        await self.tick(5)
        self.assertEqual(self.send.await_args.kwargs["text"], "new turn")

    async def test_spare_budget_and_global_setting(self):
        self.bridge.state.set_work_view(False)
        self.frame("first")
        await self.tick(5)
        self.send.assert_not_awaited()
        self.bridge.state.set_work_view(True)
        limiter = self.bridge.outbound
        limiter._clock = lambda: self.now
        for _ in range(19):
            await limiter.call(AsyncMock())
        await self.tick()
        self.send.assert_not_awaited()
        await self.tick(2)
        self.send.assert_awaited_once()

    async def test_raw_endpoint_on_ptb_without_typed_method(self):
        del self.bot.send_message_draft
        self.bot._post = AsyncMock(return_value=True)
        self.frame("hello")
        await self.tick(5)
        self.assertEqual(self.bot._post.await_args.args, ("sendMessageDraft",))
        data = self.bot._post.await_args.kwargs["data"]
        self.assertEqual(set(data), {"chat_id", "draft_id", "text"})
        self.assertEqual(data["text"], "hello")

    async def test_chat_wide_interval_and_fair_turn_selection(self):
        self.bridge.live_owners["two"] = {**self.info, "id": "two"}
        self.bridge.work_cards.record_bot_message("two")
        self.emit("PreToolUse", tool_name="Read")
        self.emit("PreToolUse", tool_name="Edit", sid="two")
        await self.tick(5)
        self.assertEqual(self.send.await_count, 1)
        self.assertEqual(set(self.bridge.work_cards.turns), {"one", "two"})
        await self.tick(1.49)
        self.assertEqual(self.send.await_count, 1)
        await self.tick(.02)
        self.emit("PostToolUse", tool_name="Read")
        await self.tick(1.51)
        self.assertEqual([call.kwargs["text"].split()[-1] for call in self.send.await_args_list],
                         ["Read", "Edit", "Read"])

    async def test_tool_arriving_during_legacy_card_cleanup_is_seen(self):
        self.bridge.work_cards.cleanup["old"] = [self.config.allowed_user_id, 12]

        async def release(**kwargs):
            self.emit("PreToolUse", tool_name="Read")

        self.bot.delete_message.side_effect = release
        await self.tick()
        await self.tick(5)
        self.assert_draft("✢ ◇ Read")

    async def test_draft_replaces_only_its_own_topic_typing_in_observer_pass(self):
        second = {"id": "two", "active": True, "claude": {"status": "busy"}}
        self.bridge._set_live_owners([self.info, second])
        self.bridge.topics.enabled = True
        for sid, thread in [("one", 11), ("two", 22)]:
            attempt = self.bridge.state.begin_topic(self.config.allowed_user_id, sid, sid, 1)
            self.bridge.state.finish_topic(attempt, thread)
        self.bridge.work_cards.record_bot_message("one", thread_id=11)
        self.frame("Ответ в первой ветке")
        self.now += 5
        self.bot.send_chat_action = AsyncMock()
        with patch("starling.bot.asyncio.sleep", side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.bridge._watch_drafts(SimpleNamespace(bot=self.bot))
        self.send.assert_awaited_once()
        self.assertEqual(self.send.await_args.kwargs["message_thread_id"], 11)
        self.bot.send_chat_action.assert_awaited_once_with(
            chat_id=self.config.allowed_user_id, action="typing", message_thread_id=22)
