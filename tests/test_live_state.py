"""Cards, menus, stop, limits and asides follow what Claude Code reports, not the screen."""

from __future__ import annotations

import os
import sys
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import test_attachment_queue as fixtures  # noqa: E402
from test_session_link import FakeMod  # noqa: E402
from starling import live_state  # noqa: E402
from starling.i18n import tr  # noqa: E402

EVENT = "11111111-1111-4111-8111-111111111111"
SID = "s-one"


class LiveStateTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await fixtures.AttachmentQueueTests.asyncSetUp(self)
        self.state = self.bridge.state
        self.state.set_setting("owner_chat_id", "1")
        root = self.bridge.config.data_dir / "starling-state"
        self.bridge.starling_state_root = root
        self.mod = FakeMod(root, SID)
        self.bridge._send_background_message = AsyncMock(side_effect=lambda bot, **kw: SimpleNamespace(
            message_id=900 + self.bridge._send_background_message.await_count))
        self.bridge._retire_messages = self.retired = Mock()
        self.bridge._wake_composer = Mock()
        self.bot = SimpleNamespace(edit_message_text=AsyncMock())
        self.app = SimpleNamespace(bot=self.bot)

    def report(self, **fields):
        self.mod.state.update(fields)
        self.mod.beat()

    def menu(self, asked=5, opener="person"):
        self.report(status="waiting", waitingFor="dialog open", opener=opener, askedAt=asked)

    async def watch_menu(self):
        return await self.bridge._watch_own_menu(self.app, SID, self.bridge.session_link(SID), "title")

    def sent(self):
        return self.bridge._send_background_message.await_args_list

    # menus

    async def test_own_menu_says_nothing(self):
        self.menu()
        self.assertTrue(await self.watch_menu())
        self.assertEqual(self.sent(), [])
        self.assertFalse(self.bridge._waiting_for_owner(SID, {"status": "waiting"}))

    async def test_dialog_claude_opened_is_not_an_own_menu(self):
        self.menu(opener="claude")
        self.assertFalse(await self.watch_menu())
        self.assertTrue(self.bridge._waiting_for_owner(SID, {"status": "waiting"}))

    async def test_held_message_asks_once_and_leaves_with_the_menu(self):
        self.menu()
        self.state.enqueue_attachment_text(SID, "hello", now=time.time() - 10)
        await self.watch_menu()
        await self.watch_menu()
        self.assertEqual(len(self.sent()), 1)
        self.assertEqual(self.sent()[0].kwargs["text"], tr("tui.menu.card", title="title"))
        self.report(status="idle", waitingFor=None)
        self.assertFalse(await self.watch_menu())
        self.assertEqual(self.retired.call_count, 1)
        self.bridge._wake_composer.assert_called_once()

    async def test_one_press_of_the_button_is_one_escape(self):
        self.menu()
        presses = []
        self.bridge._reply_ephemeral = AsyncMock()

        async def key(session_id, value):
            presses.append(value)
            if len(presses) == 2:
                self.report(status="idle", waitingFor=None)
        self.bridge.starling.key = key
        update = SimpleNamespace(get_bot=lambda: self.bot)
        with patch.object(self.bridge, "_until", AsyncMock(return_value=False)):
            await self.bridge._close_menu(update, {"session_id": SID, "asked_at": 5})
        self.assertEqual(presses, ["Escape"])
        self.assertTrue(await self.bridge._close_menu(update, {"session_id": SID, "asked_at": 5}))
        self.assertEqual(presses, ["Escape", "Escape"])
        self.menu(asked=6)
        await self.bridge._close_menu(update, {"session_id": SID, "asked_at": 5})
        self.assertEqual(len(presses), 2)
        self.assertEqual(self.bridge._reply_ephemeral.await_args.args[1], tr("tui.waiting.stale"))

    # cards

    async def test_card_of_an_ended_session_goes(self):
        for sid in (SID, "s-ended"):
            self.state.set_setting(f"waiting_card_message:{sid}", "1:7")
        self.bridge.registry_available, self.bridge.registry_suspended = False, False
        self.bridge._clear_cards_of_ended_sessions([])
        self.retired.assert_not_called()
        self.bridge.registry_available = True
        self.bridge._clear_cards_of_ended_sessions([{"id": SID}])
        self.assertEqual(self.retired.call_count, 1)
        self.assertTrue(self.state.get_setting(f"waiting_card_message:{SID}"))

    def card(self, name="PermissionRequest", **event):
        pid = os.getpid()
        self.bridge._card_opened({"_kzc_id": SID, "hook_event_name": name, "_created_at": time.time() - 10,
                                  "_hook_pid": pid, "_hook_start": live_state.process_start(pid), **event},
                                 EVENT, 1, 77, time.time() + 290)

    async def test_open_request_keeps_its_card(self):
        self.report(status="waiting", waitingFor="permission prompt", opener="claude")
        self.card()
        await self.bridge._settle_cards(self.bot)
        self.retired.assert_not_called()

    async def test_answer_in_the_terminal_retires_the_card(self):
        self.card()
        self.report(status="busy", settled={"permission prompt": int((time.time() - 5) * 1000)})
        await self.bridge._settle_cards(self.bot)
        self.retired.assert_called_once_with(1, 77)
        await self.bridge._settle_cards(self.bot)
        self.assertEqual(self.retired.call_count, 1)

    async def test_an_earlier_answer_or_a_blink_does_not_retire_it(self):
        self.card()
        for age in (60, 0.5):
            self.report(status="busy", settled={"permission prompt": int((time.time() - age) * 1000)})
            await self.bridge._settle_cards(self.bot)
        self.retired.assert_not_called()

    async def test_a_closed_menu_does_not_settle_a_permission(self):
        self.card()
        self.report(status="busy", settled={"dialog open": int((time.time() - 5) * 1000)})
        await self.bridge._settle_cards(self.bot)
        self.retired.assert_not_called()

    async def test_question_outlives_status_but_not_its_hook(self):
        self.card("PreToolUse")
        self.report(status="busy", settled={"permission prompt": int((time.time() - 5) * 1000)})
        await self.bridge._settle_cards(self.bot)
        self.retired.assert_not_called()
        self.bridge._card_moved(EVENT, 78)
        with patch.object(live_state, "process_start", return_value=""):
            await self.bridge._settle_cards(self.bot)
        self.retired.assert_called_once_with(1, 77, 78)

    async def test_timed_out_request_says_so(self):
        self.card()
        self.bridge.config.decisions_dir.mkdir(parents=True, exist_ok=True)
        (self.bridge.config.decisions_dir / f"{EVENT}.json").write_text('{"decision":"deny","status":"timed_out"}')
        await self.bridge._settle_cards(self.bot)
        self.assertIsNone(self.bot.edit_message_text.await_args.kwargs["reply_markup"])
        self.assertEqual(self.bot.edit_message_text.await_args.kwargs["message_id"], 77)

    # stop

    async def test_stop_presses_nothing_at_rest(self):
        press = AsyncMock()
        self.assertEqual(await self.bridge._stop_turn(SID, press), tr("bridge.control.interrupt_idle"))
        press.assert_not_awaited()

    async def test_stop_reports_only_an_ended_turn(self):
        self.report(status="busy", running=True)

        async def press():
            self.report(status="idle", running=False)
        self.assertEqual(await self.bridge._stop_turn(SID, press), tr("bridge.control.interrupted"))
        self.report(status="busy", running=True)
        with patch.object(live_state, "STOP_SECONDS", 0.2):
            self.assertEqual(await self.bridge._stop_turn(SID, AsyncMock()), tr("bridge.control.interrupt_unproven"))

    # aside

    async def test_aside_answers_while_claude_waits(self):
        self.mod.script = lambda request: ["started", ("done", {"text": "a refactor"})]
        self.bridge._reply_session = AsyncMock()
        await self.bridge._ask_aside(None, SID, "an earlier mod would compact here")
        self.assertEqual(self.bridge._reply_session.await_args.args[2], tr("aside.no_link"))
        self.report(status="busy", running=True, can=["aside"])
        self.mod.start()
        self.addCleanup(self.mod.stop.set)
        self.bridge._session_reply = AsyncMock(return_value=SimpleNamespace(message_id=5))
        self.bridge._reply_long = AsyncMock()
        await self.bridge._ask_aside(SimpleNamespace(effective_chat=SimpleNamespace(id=1)), SID, "what now?")
        self.assertEqual(self.mod.requests[0]["op"], "aside")
        self.assertIn("what now?", self.mod.requests[0]["text"])
        self.assertEqual(self.bridge._reply_long.await_args.args[2], tr(
            "aside.answer", text="a refactor", now=tr("aside.now_busy")))

    async def test_failed_aside_is_told_and_logged(self):
        self.report(can=["aside"])
        self.mod.script = lambda request: ["started", ("refused", {"reason": "empty"})]
        self.mod.start()
        self.addCleanup(self.mod.stop.set)
        self.bridge._session_reply = AsyncMock(return_value=None)
        self.bridge._reply_session = AsyncMock()
        with self.assertLogs(live_state.logger, "WARNING"):
            await self.bridge._ask_aside(None, SID, "what now?")
        self.assertEqual(self.bridge._reply_session.await_args.args[2], tr("aside.empty"))

    # limits

    async def test_limit_warns_once_per_band_and_window(self):
        def limits(percent, hours=3):
            at = time.strftime("%Y-%m-%dT%H:00:00.000Z", time.gmtime(time.time() + hours * 3600))
            self.report(limits=[{"kind": "five_hour", "percentUsed": percent, "resetsAt": at}])
        for percent, hours, total in ((50, 3, 0), (81, 3, 1), (90, 3, 1), (96, 3, 2), (99, 3, 2), (85, 8, 3)):
            limits(percent, hours)
            await self.bridge._watch_limits(self.app, [{"id": SID}])
            self.assertEqual(len(self.sent()), total, (percent, hours))

    # another conversation

    async def test_message_waits_for_its_own_conversation(self):
        self.state.enqueue_attachment_text(SID, "for the first", now=time.time() - 10)
        self.assertIsNone(self.bridge._held_for_conversation(SID))
        self.report(conversation="claude-2")
        self.bridge.starling.send = AsyncMock()
        self.assertFalse(await self.bridge._deliver_attachments(SID, now=time.time(), force=True, bot=self.bot))
        await self.bridge._deliver_attachments(SID, now=time.time(), force=True, bot=self.bot)
        self.bridge.starling.send.assert_not_awaited()
        self.assertEqual(len(self.sent()), 1)
        self.report(conversation="claude-1")
        self.assertIsNone(self.bridge._held_for_conversation(SID))
        await self.bridge._ask_conversation(self.bot, SID)
        self.assertEqual(self.retired.call_count, 1)

    async def test_buttons_act_on_the_shown_messages_and_conversation(self):
        self.bridge._schedule_attachment_queue = Mock()
        update = SimpleNamespace(get_bot=lambda: self.bot)
        for text in ("one", "two"):
            self.state.enqueue_attachment_text(SID, text, now=time.time() - 10)
        first, second = [item["id"] for item in self.state.conversation_items(SID, "claude-1")]
        self.report(conversation="claude-2")
        await self.bridge._ask_conversation(self.bot, SID)
        self.assertIn("two", self.sent()[0].kwargs["text"])
        action = {"session_id": SID, "current": "claude-2"}
        await self.bridge._conversation_action(update, "conversation_drop", {**action, "items": [first]})
        self.assertEqual([i["id"] for i in self.state.conversation_items(SID, "claude-1")], [second])
        await self.bridge._conversation_action(update, "conversation_send", {**action, "items": [second]})
        self.assertIsNone(self.bridge._held_for_conversation(SID))
        self.report(conversation="claude-3")
        self.assertIsNotNone(self.bridge._held_for_conversation(SID))

    async def test_a_switch_after_the_check_is_caught_by_the_sender(self):
        self.state.enqueue_attachment_text(SID, "for the first", now=time.time() - 10)
        self.bridge.starling.send = AsyncMock()
        await self.bridge._deliver_attachments(SID, now=time.time(), force=True)
        self.assertEqual(self.bridge.starling.send.await_args.kwargs["conversation"], "claude-1")

    async def test_a_command_waits_for_its_conversation_too(self):
        self.state.claim_attachment(None, SID, "", "/compact", '{"kind":"compact","value":""}', file_id=None, kind="control")
        self.report(conversation="claude-2")
        self.assertEqual(self.bridge._held_for_conversation(SID)["kind"], "control")

    async def test_messages_of_two_conversations_do_not_share_a_paste(self):
        self.state.enqueue_attachment_text(SID, "one")
        self.report(conversation="claude-2")
        self.state.enqueue_attachment_text(SID, "two")
        self.assertEqual(self.state.prepare_attachment_delivery(SID, force=True)["prompt"], "one")


if __name__ == "__main__":
    unittest.main()
