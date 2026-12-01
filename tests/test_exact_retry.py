"""Кнопка «Повторить точное действие»: ключ по команде, долгий срок, явное указание Claude.

Дефект до 12.09.2026: ключ одноразового разрешения считался по всему вводу
инструмента (включая description), срок был 60 с, а Claude получал лишь
«можешь повторить» — повторял своими словами, ключ не совпадал, классификатор
блокировал снова. Кнопка не работала.
"""
from __future__ import annotations

import asyncio
import importlib.machinery
import importlib.util
import json
import tempfile
import time
import unittest
from pathlib import Path
from bridge_paths import bridge_script
from types import SimpleNamespace

from starling import events
from starling.bot import Bridge
from starling.config import Config

ROOT = Path(__file__).resolve().parents[1]


def load_hook():
    # У файла нет расширения .py — задаём загрузчик явно.
    loader = importlib.machinery.SourceFileLoader("starling_hook", str(bridge_script("libexec/starling-hook")))
    spec = importlib.util.spec_from_loader("starling_hook", loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


def denial_event(command: str = "ssh host 'systemctl restart x'", description: str = "Restart x") -> dict:
    return {
        "hook_event_name": "PermissionDenied",
        "session_id": "uuid-one",
        "tool_name": "Bash",
        "tool_input": {"command": command, "description": description, "timeout": 120000},
        "reason": "Blocked by classifier",
        "_bridge_event_id": "11111111-1111-4111-8111-111111111111",
        "_starling_id": "s-one",
        "_created_at": time.time(),
    }


class ApprovalKeyTests(unittest.TestCase):
    def test_bash_key_ignores_description_and_timeout(self):
        a = denial_event(description="первая формулировка")
        b = denial_event(description="вторая формулировка")
        b["tool_input"]["timeout"] = 5
        self.assertEqual(events.approval_key(a), events.approval_key(b))

    def test_bash_key_changes_with_command(self):
        self.assertNotEqual(
            events.approval_key(denial_event(command="ls")),
            events.approval_key(denial_event(command="ls -a")),
        )

    def test_non_bash_key_uses_full_input(self):
        a = denial_event()
        a["tool_name"] = "Write"
        a["tool_input"] = {"file_path": "/x", "content": "1"}
        b = json.loads(json.dumps(a))
        b["tool_input"]["content"] = "2"
        self.assertNotEqual(events.approval_key(a), events.approval_key(b))

    def test_hook_and_bridge_keys_match(self):
        """Паритет: хук и мост считают один и тот же ключ (иначе разрешение не найдётся)."""
        hook = load_hook()
        for event in (denial_event(), denial_event(command="echo 'a; b' | wc")):
            self.assertEqual(hook.approval_key(event), events.approval_key(event))
        self.assertEqual(hook.APPROVAL_TTL_SECONDS, events.APPROVAL_TTL_SECONDS)
        self.assertGreaterEqual(events.APPROVAL_TTL_SECONDS, 15 * 60)

    def test_summary_shows_the_same_key(self):
        event = denial_event()
        self.assertIn(events.approval_key(event), events.permission_summary(event))

    def test_bridge_approval_is_consumed_by_hook(self):
        """Разрешение, выписанное мостом после позднего нажатия, хук принимает как своё."""
        hook = load_hook()
        with tempfile.TemporaryDirectory() as directory:
            approvals = Path(directory) / "approvals"
            event = denial_event()
            events.write_approval(approvals, events.approval_key(event))
            retried = {
                "session_id": "uuid-one",
                "tool_name": "Bash",
                "tool_input": {"command": event["tool_input"]["command"], "description": "иначе описано"},
            }
            self.assertTrue(hook.consume_approval(approvals, retried))
            self.assertFalse(hook.consume_approval(approvals, retried), "одноразовое")

    def test_instruction_is_short_and_identifies_original_action(self):
        event = denial_event(command="ssh h 'x'")
        text = events.retry_instruction(event)
        self.assertIn("Bash", text)
        self.assertIn("ssh h", text)
        self.assertIn(events.approval_key(event), text)
        huge = denial_event(command="x" * 10000)
        hint = events.retry_instruction(huge)
        self.assertLess(len(hint), 900)
        self.assertNotIn("x" * 1000, hint)
        self.assertNotEqual(hint, text)
        huge["tool_name"] = "Write"
        self.assertIn("Write", events.retry_instruction(huge))


class FakeStarling:
    def __init__(self):
        self.sent: list[tuple[str, str]] = []

    async def list_sessions(self, active_only=False):
        return [{"id": "s-one", "active": True}]

    async def send(self, session_id: str, text: str, *, delivery_id=None):
        self.sent.append((session_id, text))


class FakeMessage:
    def __init__(self):
        self.replies: list[str] = []

    async def reply_text(self, text, **kwargs):
        self.replies.append(text)


class LateRetryTests(unittest.TestCase):
    def config(self, root: Path) -> Config:
        return Config(
            telegram_bot_token="test",
            allowed_user_id=1,
            starling_bin=Path("/bin/false"),
            data_dir=root / "data",
            groq_api_key="test",
            groq_base_url="https://example.invalid",
            groq_model="test",
            max_voice_seconds=1200,
            max_voice_bytes=20 * 1024 * 1024,
            poll_seconds=1,
            claude_projects_dir=root,
            status_dir=root / "status",
        )

    def make(self, root: Path):
        bridge = Bridge(self.config(root))
        bridge.starling = FakeStarling()
        bridge.state.set_owner_chat(100)
        return bridge

    def keyboard_payloads(self, bridge, event, expires_at):
        """Кнопки одной карточки — одна группа: снятие одной гасит вторую, поэтому
        для каждого решения строим карточку заново."""
        out = {}
        for index in (0, 1):
            keyboard = bridge._permission_keyboard(
                event["_bridge_event_id"], "PermissionDenied", expires_at, event
            )
            button = keyboard.inline_keyboard[0][index]
            token = button.callback_data.removeprefix("action:")
            consumed = bridge.state.consume_action(token)
            self.assertIsNotNone(consumed, "кнопка должна быть живой")
            action, payload = consumed
            self.assertEqual(action, "permission")
            out[payload["decision"]] = payload
        return out

    def test_card_payload_carries_retry_data(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = self.make(Path(directory))
            event = denial_event()
            payloads = self.keyboard_payloads(bridge, event, time.time() + 300)
            allow = payloads["allow"]
            self.assertEqual(allow["starling_id"], "s-one")
            self.assertEqual(allow["approval_key"], events.approval_key(event))
            self.assertIn("теми же аргументами", allow["instruction"])

    def test_allow_publication_without_hook_ack_retains_retry(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = self.make(Path(directory))
            event = denial_event()
            allow = self.keyboard_payloads(bridge, event, time.time() + 300)["allow"]
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)
            result = asyncio.run(bridge._run_action(update, "permission", allow))
            self.assertFalse(result)
            decision = json.loads(
                (bridge.config.decisions_dir / f"{event['_bridge_event_id']}.json").read_text()
            )
            self.assertEqual(decision.get("decision"), "allow")
            self.assertEqual(bridge.starling.sent, [])
            self.assertIn("не подтверждена", message.replies[-1])

    def test_allow_after_hook_window_still_grants(self):
        """Хук уже вернул отказ, но нажатие в течение 25 минут выписывает разрешение и указание."""
        hook = load_hook()
        with tempfile.TemporaryDirectory() as directory:
            bridge = self.make(Path(directory))
            event = denial_event()
            allow = self.keyboard_payloads(bridge, event, time.time() - 10)["allow"]
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)
            result = asyncio.run(bridge._run_action(update, "permission", allow))
            self.assertTrue(result)
            receipt = json.loads((bridge.config.decisions_dir / f"{event['_bridge_event_id']}.json").read_text())
            self.assertTrue(receipt["granted"])
            self.assertEqual(receipt["status"], "retry_granted")
            approvals = bridge.config.data_dir / "approvals"
            self.assertTrue(hook.consume_approval(approvals, {
                "session_id": "uuid-one", "tool_name": "Bash",
                "tool_input": {"command": event["tool_input"]["command"]},
            }))
            self.assertEqual(bridge.starling.sent, [])
            queued = bridge.state.attachment_items(session_id="s-one")
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["caption"], allow["instruction"])
            self.assertEqual(queued[0]["status"], "pending")
            self.assertTrue(any("Окно хука уже прошло" in reply for reply in message.replies))

    def test_deny_after_window_and_far_too_late_allow_are_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = self.make(Path(directory))
            event = denial_event()
            payloads = self.keyboard_payloads(bridge, event, time.time() - 10)
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)
            self.assertFalse(asyncio.run(bridge._run_action(update, "permission", payloads["deny"])))
            late = dict(payloads["allow"])
            late["expires_at"] = time.time() - Bridge.LATE_RETRY_SECONDS - 5
            self.assertFalse(asyncio.run(bridge._run_action(update, "permission", late)))
            self.assertEqual(bridge.starling.sent, [])

    def test_permission_request_card_unchanged(self):
        """Для обычного PermissionRequest ничего нового в payload не кладётся."""
        with tempfile.TemporaryDirectory() as directory:
            bridge = self.make(Path(directory))
            keyboard = bridge._permission_keyboard("22222222-2222-4222-8222-222222222222", "PermissionRequest", time.time() + 300)
            token = keyboard.inline_keyboard[0][0].callback_data.removeprefix("action:")
            _, payload = bridge.state.consume_action(token)
            self.assertNotIn("approval_key", payload)


if __name__ == "__main__":
    unittest.main()
