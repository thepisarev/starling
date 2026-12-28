"""Messages and commands through the mod inside Claude Code: every outcome is a fact."""

from __future__ import annotations

import asyncio
import json
import os
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

import test_attachment_queue as fixtures  # noqa: E402
from bridge_paths import bridge_script  # noqa: E402
from starling import fast_send, link as link_module  # noqa: E402
from starling.i18n import tr  # noqa: E402

SESSION = "s-20261226-000000-abcd"
DELIVERY = "a" * 64


class FakeMod(threading.Thread):
    """Plays register.ts: claims a request and answers with the scripted phases."""

    def __init__(self, root: Path, session: str = SESSION, *, status: str = "idle",
                 conversation: str = "claude-1", script=None):
        super().__init__(daemon=True)
        self.directory = root / "link" / session
        for name in ("in", "out", "claimed"):
            (self.directory / name).mkdir(parents=True, exist_ok=True)
        self.script = script or (lambda request: ["filled"])
        self.requests: list[dict] = []
        self.stop = threading.Event()
        self.state = {"v": 1, "pid": os.getpid(), "conversation": conversation, "status": status, "turn": ""}
        self.beat()

    def beat(self, age: float = 0) -> None:
        (self.directory / "state.json").write_text(
            json.dumps({**self.state, "at": int((time.time() - age) * 1000)}))

    def answer(self, request_id: str, phase: str, **extra) -> None:
        temporary = self.directory / f".{request_id}.tmp"
        temporary.write_text(json.dumps({"id": request_id, "phase": phase, **extra}))
        os.replace(temporary, self.directory / "out" / f"{request_id}.json")

    def run(self) -> None:
        while not self.stop.wait(0.01):
            for path in list((self.directory / "in").glob("*.json")):
                claimed = self.directory / "claimed" / path.name
                try:
                    os.rename(path, claimed)
                except FileNotFoundError:
                    continue
                request = json.loads(claimed.read_text())
                claimed.unlink()
                self.requests.append(request)
                for step in self.script(request):
                    phase, extra = step if isinstance(step, tuple) else (step, {})
                    self.answer(request["id"], phase, **extra)


class LinkedSendTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.state = Path(temporary.name).resolve() / "kzc"
        (self.state / "sessions").mkdir(parents=True, mode=0o700)
        (self.state / "tmux").mkdir(mode=0o700)
        (self.state / "sessions" / f"{SESSION}.json").write_text("{}")
        self.sender = fast_send.FastSender(self.state, bridge_script("libexec/kzc-hook"))
        self.keys: list[tuple[str, ...]] = []
        self.on_key = lambda: None
        self.pane_pid = os.getpid()
        self.sender._tmux = self.tmux
        for target in (patch.object(fast_send.stat, "S_ISSOCK", return_value=True),
                       patch.object(fast_send.os, "lstat", side_effect=self.lstat),
                       patch.dict("os.environ", {"KZC_STATE_DIR": str(self.state)})):
            target.start()
            self.addCleanup(target.stop)
        self.mod = None

    real_lstat = staticmethod(os.lstat)

    def lstat(self, path, *args, **kwargs):
        if str(path).endswith(".sock"):
            return self.real_lstat(self.state)
        return self.real_lstat(path, *args, **kwargs)

    def tmux(self, socket, *args):
        if args[0] == "list-panes":
            return f"%9 {2 ** 22 + 2} 0\n%7 {self.pane_pid} 0\n"
        if args[0] == "display-message":
            return "%9 @3 0 \n"
        if args[0] == "send-keys":
            self.assertEqual(args[2], "%7")
            self.keys.append(args[3:])
            self.on_key()
            return ""
        raise AssertionError(f"a linked send must not touch the screen: {args}")

    def start(self, **kwargs):
        self.mod = FakeMod(self.state, **kwargs)
        self.mod.start()
        self.addCleanup(self.mod.join, 2)
        self.addCleanup(self.mod.stop.set)
        return self.mod

    def submitted(self, text, conversation="claude-1"):
        hook = self.sender.hook()
        hook.HOOK_INVOKED_MONOTONIC_NS, hook.HOOK_INVOKED_WALL = time.monotonic_ns(), time.time()
        hook.acknowledge_delivery({"prompt": text, "session_id": conversation}, SESSION)

    def receipt(self):
        return self.sender._receipt(SESSION, DELIVERY)

    def test_text_for_another_conversation_is_not_handed_over(self):
        self.start(conversation="claude-2")
        with self.assertRaises(fast_send.NotSent):
            self.sender.send(SESSION, "hello", DELIVERY, conversation="claude-1")
        self.assertEqual((self.mod.requests, self.keys), ([], []))

    def test_text_is_accepted_with_one_key_that_is_not_enter(self):
        self.start()
        self.on_key = lambda: self.submitted("привет\nмир")
        receipt, timing = self.sender.send(SESSION, "привет\nмир", DELIVERY)
        self.assertTrue(receipt["accepted"])
        self.assertTrue(timing)
        self.assertEqual(self.keys, [link_module.SUBMIT_KEYS])
        self.assertNotIn("Enter", self.keys[0])
        self.assertEqual(self.mod.requests[0]["text"], "привет\nмир")
        self.assertEqual(list((self.mod.directory / "out").iterdir()), [], "no message text or result stays behind")

    def test_refusal_presses_nothing_and_the_same_delivery_can_go_later(self):
        for reason, expected in (("draft", "transport.input_not_empty"), ("dialog", "transport.input_unavailable")):
            with self.subTest(reason=reason):
                self.start(script=lambda request, reason=reason: [("refused", {"reason": reason})])
                with self.assertRaises(fast_send.NotSent) as caught:
                    self.sender.send(SESSION, "текст", DELIVERY)
                self.mod.stop.set()
                self.mod.join(2)
                self.assertEqual(str(caught.exception), tr(expected))
        self.assertEqual(self.keys, [])
        self.assertEqual(self.receipt(), {})
        self.start()
        self.on_key = lambda: self.submitted("текст")
        self.assertTrue(self.sender.send(SESSION, "текст", DELIVERY)[0]["accepted"])

    def test_lost_key_is_a_proven_unsent_text(self):
        mod = self.start()
        self.on_key = lambda: mod.answer(DELIVERY, "withdrawn")
        with self.assertRaises(fast_send.NotSent):
            self.sender.send(SESSION, "текст", DELIVERY)
        self.assertEqual(len(self.keys), 1, "never a second key")
        self.assertEqual(self.receipt(), {})

    def test_same_words_in_another_conversation_are_not_a_receipt(self):
        mod = self.start()

        def pressed():
            self.submitted("да", conversation="claude-2")
            mod.answer(DELIVERY, "withdrawn")

        self.on_key = pressed
        with self.assertRaises(fast_send.NotSent):
            self.sender.send(SESSION, "да", DELIVERY)

    def test_prompt_queued_by_claude_is_not_reported_as_lost(self):
        mod = self.start()
        self.on_key = lambda: mod.answer(DELIVERY, "submitted", turn="t")
        with self.assertRaises(fast_send.Unproven) as caught:
            self.sender.send(SESSION, "в очередь", DELIVERY)
        self.assertTrue(str(caught.exception).startswith(fast_send.QUEUED_REASON))

    def queued(self, text="второе фото"):
        """27.12: the second photo of an album came while the first was entering."""
        mod = self.start()
        self.on_key = lambda: mod.answer(DELIVERY, "queued", at=time.time() * 1000)
        started = time.monotonic()
        with self.assertRaises(fast_send.Unproven) as caught:
            self.sender.send(SESSION, text, DELIVERY)
        self.assertLess(time.monotonic() - started, 2)
        self.assertTrue(str(caught.exception).startswith(fast_send.QUEUED_REASON))
        return mod, text

    def outcome(self, text, hours=0.0):
        return self.sender.outcome(SESSION, DELIVERY, text, time.time() - hours * 3600)

    def test_text_in_claudes_own_queue_waits_however_long_the_turn_is(self):
        # A host that started minutes ago has no clock value from five hours before.
        clock = time.monotonic_ns
        up = patch.object(time, "monotonic_ns", lambda: clock() + 10 * 3600 * 10 ** 9)
        up.start()
        self.addCleanup(up.stop)
        mod, text = self.queued()
        self.assertEqual(self.outcome(text, hours=5), "waiting")
        path = self.state / "sessions" / "deliveries" / SESSION / f"{DELIVERY}.json"
        receipt = json.loads(path.read_text())
        for name, value in receipt["prompt_window"].items():
            if name.endswith(("_wall", "_mono")):
                receipt["prompt_window"][name] = value - 5 * 3600 * (10 ** 9 if name.endswith("_mono") else 1)
        path.write_text(json.dumps(receipt))
        # The mod reports the entry before the hook of the prompt has run.
        mod.answer(DELIVERY, "submitted", at=time.time() * 1000)
        self.assertEqual(self.outcome(text, hours=5), "waiting")
        self.submitted(text)
        self.assertEqual(self.outcome(text, hours=5), "delivered")

    def test_entry_seen_by_the_mod_is_proof_without_the_journal(self):
        mod, text = self.queued()
        mod.answer(DELIVERY, "submitted", at=(time.time() - 61) * 1000, conversation="claude-1")
        self.assertEqual(self.outcome(text), "delivered")
        mod.answer(DELIVERY, "submitted", at=(time.time() - 61) * 1000, conversation="claude-2")
        self.assertEqual(self.outcome(text), "lost")

    def test_only_a_text_proven_unsent_goes_again(self):
        mod, text = self.queued()
        for phase, expected in (("refused", "unsent"), ("withdrawn", "unsent"), ("lost", "unsent"),
                                ("mixed", "lost"), ("unknown", "lost")):
            mod.answer(DELIVERY, phase)
            self.assertEqual(self.outcome(text), expected, phase)
        mod.answer(DELIVERY, "lost")
        self.submitted(text)
        self.assertEqual(self.outcome(text), "delivered", "the journal is asked first")

    def test_queue_dies_with_its_process(self):
        mod, text = self.queued()
        mod.state["pid"] = 2 ** 22 + 1
        mod.beat()
        self.assertEqual(self.outcome(text), "unsent")

    def test_persons_enter_before_our_key_is_a_delivery(self):
        def entered(request):
            self.submitted("текст")
            return ["submitted"]
        self.start(script=entered)
        self.assertTrue(self.sender.send(SESSION, "текст", DELIVERY)[0]["accepted"])
        self.assertEqual(self.keys, [])

    def test_no_key_when_the_conversation_changed_under_the_text(self):
        self.start(script=lambda request: [("filled", {"conversation": "claude-2"})])
        with self.assertRaises(fast_send.Unproven):
            self.sender.send(SESSION, "текст", DELIVERY)
        self.assertEqual(self.keys, [])

    def test_pane_of_another_program_gets_no_key(self):
        self.start()
        self.pane_pid = 2 ** 22 + 1
        with self.assertRaises(fast_send.NotSent):
            self.sender.send(SESSION, "текст", DELIVERY)
        self.assertEqual((self.keys, self.mod.requests), ([], []))

    def test_typing_between_the_fill_and_the_key_is_not_a_delivery(self):
        mod = self.start()
        self.on_key = lambda: mod.answer(DELIVERY, "mixed")
        with self.assertRaises(fast_send.Unproven):
            self.sender.send(SESSION, "текст", DELIVERY)

    def test_persons_same_words_do_not_confirm_a_text_that_was_taken_back(self):
        self.start()

        class Died(BaseException):
            pass

        def die():
            raise Died

        self.on_key = die
        with self.assertRaises(Died):
            self.sender.send(SESSION, "да", DELIVERY)
        self.mod.answer(DELIVERY, "withdrawn")
        self.submitted("да")
        self.assertIsNone(self.sender.adopt_late(SESSION, DELIVERY, "да", time.time()))
        self.assertTrue(self.sender.withdrawn(SESSION, DELIVERY))

    def test_text_mixed_with_a_persons_typing_is_never_submitted(self):
        self.start(script=lambda request: ["mixed"])
        with self.assertRaises(fast_send.Unproven):
            self.sender.send(SESSION, "текст", DELIVERY)
        self.assertEqual(self.keys, [])

    def test_silent_mod_loses_the_request_before_anything_happens(self):
        mod = FakeMod(self.state)  # alive by its state, but it never looks
        with patch.object(link_module, "ANSWER_SECONDS", 0.2), \
                patch.object(link_module.Link.request, "__kwdefaults__", {"patience": 0.2}):
            with self.assertRaises(fast_send.NotSent):
                self.sender.send(SESSION, "текст", DELIVERY)
        self.assertEqual(list((mod.directory / "in").iterdir()), [])
        self.assertEqual(self.keys, [])

    def test_dead_stale_or_foreign_state_means_no_link(self):
        mod = FakeMod(self.state)
        self.assertIsNotNone(self.sender.link(SESSION))
        mod.beat(age=link_module.STALE_SECONDS + 1)
        self.assertIsNone(self.sender.link(SESSION))
        mod.state["pid"] = 2 ** 22 + 1
        mod.beat()
        self.assertIsNone(self.sender.link(SESSION))
        mod.state.update(pid=os.getpid(), v=2)
        mod.beat()
        self.assertIsNone(self.sender.link(SESSION))
        self.assertIsNone(self.sender.link("../" + SESSION))

    def test_text_taken_back_after_the_bridge_died_is_found(self):
        mod = FakeMod(self.state)
        self.assertFalse(self.sender.withdrawn(SESSION, DELIVERY))
        mod.answer(DELIVERY, "filled")
        self.assertFalse(self.sender.withdrawn(SESSION, DELIVERY))
        mod.answer(DELIVERY, "withdrawn")
        self.assertTrue(self.sender.withdrawn(SESSION, DELIVERY))


class LinkedControlTests(unittest.IsolatedAsyncioTestCase):
    update = fixtures.AttachmentQueueTests.update
    items = fixtures.AttachmentQueueTests.items

    async def asyncSetUp(self):
        await fixtures.AttachmentQueueTests.asyncSetUp(self)
        self.bridge.state.set_owner_chat(100)
        self.bridge._schedule_attachment_queue = lambda *args, **kwargs: None
        self.answers = {"model": ["started", ("done", {"text": "claude-opus-5-6"})]}
        self.mod = FakeMod(Path(self.temp.name) / "kzc", "s-one", script=lambda request: self.answers[request["op"]])
        self.mod.start()
        self.starling.fast = fast_send.FastSender(Path(self.temp.name) / "kzc", bridge_script("libexec/kzc-hook"))

    async def asyncTearDown(self):
        self.mod.stop.set()
        self.mod.join(2)
        await self.bridge._stop_attachment_tasks()

    def queue(self, kind, value=""):
        payload = json.dumps({"kind": kind, "value": value, "command": f"/{kind}"})
        self.bridge.state.claim_attachment(
            900, "s-one", "", kind, payload, 900, None, file_id=None, kind="control")

    async def drain(self):
        await self.bridge._process_attachment_queue(self.application, session_id="s-one", force=True)
        await asyncio.gather(*self.bridge.receipt_tasks)

    async def text(self, number, text):
        update = self.update(number)
        update.effective_message.text = text
        await self.bridge.text(update, self.application)

    async def test_model_runs_inside_claude_and_reports_the_real_model(self):
        self.queue("model", "opus")
        await self.drain()
        self.assertEqual([request["value"] for request in self.mod.requests], ["opus"])
        self.assertEqual([item["status"] for item in self.items()], ["delivered"])
        self.assertTrue(any("claude-opus-5-6" in message.text for message in self.bot.messages))

    async def test_refused_model_is_told_once_and_does_not_hold_the_queue(self):
        self.answers["model"] = ["started", ("refused", {"reason": "unknown model"})]
        self.queue("model", "nonsense")
        await self.drain()
        self.assertEqual([item["status"] for item in self.items()], ["delivered"])
        self.assertTrue(any("unknown model" in message.text for message in self.bot.messages))

    async def test_saved_result_settles_a_command_whose_bridge_died(self):
        self.queue("model", "opus")
        delivery = self.bridge.state.prepare_attachment_delivery("s-one", force=True)
        self.bridge.state.start_attachment_delivery(delivery["id"])
        self.bridge.state.recover_attachment_insertions()
        self.assertEqual([item["status"] for item in self.items()], ["uncertain"])
        self.mod.answer(delivery["id"], "done", text="claude-opus-5-6")
        await self.bridge._adopt_late_acknowledgments(None, "s-one")
        self.assertEqual([item["status"] for item in self.items()], ["uncertain"], "nobody to tell yet")
        await self.bridge._adopt_late_acknowledgments(self.bot, "s-one")
        self.assertEqual([item["status"] for item in self.items()], ["delivered"])
        self.assertTrue(any("claude-opus-5-6" in message.text for message in self.bot.messages))
        self.assertEqual(self.starling.fast.link_result("s-one", delivery["id"]), {})

    async def test_text_taken_out_of_claudes_queue_goes_again_by_itself(self):
        await self.text(1, "привет")
        delivery = self.bridge.state.prepare_attachment_delivery("s-one", force=True)
        self.bridge.state.start_attachment_delivery(delivery["id"])
        self.bridge.state.finish_attachment_delivery(
            delivery["id"], fast_send.QUEUED_REASON, session_id="s-one", uncertain=True)
        self.assertIsNone(self.bridge.state.resolve_uncertain_attachment(delivery["id"], "resend"))
        with patch.object(self.starling.fast, "outcome", return_value="unsent"):
            await self.bridge._adopt_late_acknowledgments(self.bot, "s-one")
        self.assertEqual([item["status"] for item in self.items()], ["pending"])

    async def test_compact_waiting_for_the_turn_lets_messages_through(self):
        # 25.12: a queued /compact held "pause" and "I am going to sleep".
        self.mod.state["status"] = "busy"
        self.mod.beat()
        self.queue("compact")
        await self.text(1, "Пауза")
        await self.drain()
        await self.drain()
        by_kind = {item["kind"]: item["status"] for item in self.items()}
        self.assertEqual(by_kind["text"], "delivered")
        self.assertIn(by_kind["control"], {"pending", "blocked"})
        self.assertEqual(self.mod.requests, [], "compaction waits for the end of the turn")

    async def test_compact_does_not_wait_for_background_helpers(self):
        # 27.12: twelve helpers kept the status "busy" after the turn had ended.
        self.mod.state.update(status="busy", running=False)
        self.mod.beat()
        self.answers["compact"] = ["started", "done"]
        self.queue("compact")
        await self.drain()
        self.assertEqual([request["op"] for request in self.mod.requests], ["compact"])
        self.assertEqual([item["status"] for item in self.items()], ["delivered"])

    async def test_compact_refused_by_an_earlier_mod_runs_once_the_helpers_are_done(self):
        # That mod still calls helpers "busy"; its first refusal must not answer the next request.
        self.mod.state.update(status="busy", running=False)
        self.mod.beat()
        self.answers["compact"] = [("refused", {"reason": "busy"})]
        self.queue("compact")
        await self.drain()
        self.assertEqual([item["status"] for item in self.items()], ["pending"])
        refused = len(self.mod.requests)
        self.answers["compact"] = ["started", "done"]
        await self.drain()
        self.assertEqual(len(self.mod.requests), refused + 1)
        self.assertEqual([item["status"] for item in self.items()], ["delivered"])

    async def test_compact_waiting_for_a_long_turn_keeps_asking_every_two_seconds(self):
        self.mod.state.update(status="busy", running=True)
        self.mod.beat()
        self.queue("compact")
        for _ in range(12):
            await self.drain()
        self.assertEqual(self.mod.requests, [])
        self.assertEqual([item["status"] for item in self.items()], ["pending"], "a turn is not a failure")
        due, asked = self.bridge.state._db.execute(
            "SELECT next_attempt_at,attempts FROM attachment_deliveries").fetchone()
        self.assertGreaterEqual(asked, 9, "past the eight attempts that make a failure visible")
        self.assertLess(due - time.time(), 2.1)
        told = [message for message in self.bot.messages if message.text == tr("bridge.control.waits_for_idle")]
        self.assertEqual(len(told), 1, "the wait is told once")

    async def test_owner_text_that_looks_like_a_command_is_not_settled_as_one(self):
        await self.text(1, '{"kind": "model"}')
        delivery = self.bridge.state.prepare_attachment_delivery("s-one", force=True)
        self.assertTrue(self.bridge.state.start_attachment_delivery(delivery["id"]))
        self.bridge.state.finish_attachment_delivery(delivery["id"], "unknown", session_id="s-one", uncertain=True)
        with patch.object(self.bridge, "_control_left_composer_ready", AsyncMock(return_value=True)):
            await self.bridge._settle_repeatable_controls(None, "s-one")
        self.assertEqual([item["status"] for item in self.items()], ["uncertain"])


if __name__ == "__main__":
    unittest.main()
