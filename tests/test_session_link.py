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
        self.assertTrue(self.receipt()["queue_hint"])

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
