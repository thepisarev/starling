"""Permission identity, mandatory shell guards and boundary decision regressions."""
from __future__ import annotations

import contextlib
import importlib.machinery
import importlib.util
import io
import json
import os
import tempfile
import unittest
from pathlib import Path
from bridge_paths import bridge_script
from unittest.mock import patch

# Import the module so historical regression runs can collect tests even when
# an older revision lacks one of the newer presentation helpers.
from starling import events

ROOT = Path(__file__).resolve().parents[1]
EVENT = "123e4567-e89b-42d3-a456-426614174101"


def load_hook():
    loader = importlib.machinery.SourceFileLoader("permission_regression_hook", str(bridge_script("libexec/starling-hook")))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


class PermissionRegressionTests(unittest.TestCase):
    def setUp(self):
        self.hook = load_hook()

    def payload(self, command="rm -rf build", cwd="/project/a"):
        return {"session_id": "same-session", "tool_name": "Bash", "cwd": cwd,
                "tool_input": {"command": command}}

    def test_cwd_binds_both_key_implementations_and_owner_card(self):
        first, second = self.payload(), self.payload(cwd="/project/b")
        self.assertNotEqual(events.approval_key(first), events.approval_key(second))
        for payload in (first, second, {"tool_name": "Bash"}):
            self.assertEqual(events.approval_key(payload), self.hook.approval_key(payload))
        self.assertIn("Каталог: /project/a", events.permission_summary(first))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            self.hook.grant_approval(root, first)
            self.assertFalse(self.hook.consume_approval(root, second))
            self.assertTrue(self.hook.consume_approval(root, first))

    def test_retry_hint_identifies_masked_truncated_action(self):
        first = self.payload("TOKEN=secret-value rm -rf build " + "x" * 1000)
        second = self.payload("rm -rf target")
        cue = events.retry_instruction(first)
        self.assertNotEqual(cue, events.retry_instruction(second))
        self.assertIn("Bash", cue)
        self.assertIn("/project/a", cue)
        self.assertIn("rm -rf build", cue)
        self.assertIn(events.approval_key(first), cue)
        self.assertNotIn("secret-value", cue)
        self.assertLess(len(cue), 900)

    def test_timeout_configuration_is_shared_and_capped(self):
        for value, expected in (("1", 1), ("12", 12), ("600", 300), ("-1", 1), ("broken", 300)):
            with patch.dict(os.environ, {"STARLING_PERMISSION_TIMEOUT": value}):
                self.assertEqual(events.permission_timeout(), expected)
                self.assertEqual(self.hook.permission_timeout(), expected)
                self.assertEqual(events.permission_deadline({"_created_at": 100}), 100 + expected)
                self.assertEqual(events.permission_deadline({"_created_at": 100, "_permission_deadline": 107}), 107)

    def wait(self, root, clock, sleep, payload=None, kind="PermissionDenied"):
        output = io.StringIO()
        with patch.dict(os.environ, {"STARLING_PERMISSION_TIMEOUT": "1"}), \
             patch.object(self.hook.time, "monotonic", side_effect=lambda: clock[0]), \
             patch.object(self.hook.time, "sleep", side_effect=sleep), contextlib.redirect_stdout(output):
            self.hook.wait_for_decision(kind, EVENT, root, root / "approvals", payload or self.payload())
        return json.loads(output.getvalue())["hookSpecificOutput"]

    def test_final_poll_consumes_decision_published_during_last_sleep(self):
        with tempfile.TemporaryDirectory() as directory:
            root, clock = Path(directory), [0.0]
            def sleep(seconds):
                clock[0] += seconds
                if clock[0] >= 1:
                    self.assertTrue(events.write_decision(root, EVENT, "allow"))
            self.assertTrue(self.wait(root, clock, sleep)["retry"])
            decision = json.loads((root / f"{EVENT}.json").read_text())
            self.assertEqual(decision["status"], "handled")
            self.assertTrue(decision["granted"])
            self.assertTrue(self.hook.consume_approval(root / "approvals", self.payload()))
            self.assertFalse(self.hook.consume_approval(root / "approvals", self.payload()))

    def test_timeout_tombstone_prevents_racing_publication(self):
        with tempfile.TemporaryDirectory() as directory:
            root, clock = Path(directory), [0.0]
            self.assertFalse(self.wait(root, clock, lambda seconds: clock.__setitem__(0, clock[0] + seconds))["retry"])
            self.assertFalse(events.write_decision(root, EVENT, "allow"))
            decision = json.loads((root / f"{EVENT}.json").read_text())
            self.assertFalse(decision["granted"])
            self.assertEqual(decision["status"], "timed_out")

    def test_failed_approval_write_is_not_granted(self):
        with tempfile.TemporaryDirectory() as directory:
            root, clock = Path(directory), [0.0]
            events.write_decision(root, EVENT, "allow")
            with patch.object(self.hook, "grant_approval", side_effect=OSError("disk full")):
                self.assertFalse(self.wait(root, clock, lambda _: None)["retry"])
            self.assertFalse(self.hook.has_approval(root / "approvals", self.payload()))
            # A repeated hook after the failed issuance must not reuse the
            # original allow. This checks an actual permission effect, not a
            # receipt field which did not exist before the fix.
            self.assertFalse(self.wait(root, clock, lambda _: None)["retry"])
            self.assertFalse(self.hook.consume_approval(root / "approvals", self.payload()))

    def test_late_grant_is_not_reissued_by_final_hook_poll(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / f"{EVENT}.json").write_text(json.dumps({"decision": "allow", "status": "retry_granted", "granted": True}))
            with patch.object(self.hook, "grant_approval") as grant:
                self.assertFalse(self.wait(root, [0.0], lambda _: None)["retry"])
                grant.assert_not_called()

    def test_receipt_failure_leaves_reservation_and_single_response(self):
        with tempfile.TemporaryDirectory() as directory:
            root, clock = Path(directory), [0.0]
            events.write_decision(root, EVENT, "allow")
            save = self.hook.save_decision_state
            def fail_ack(path, decision):
                if decision.get("status") == "handled":
                    raise OSError("disk full")
                save(path, decision)
            with patch.object(self.hook, "save_decision_state", side_effect=fail_ack):
                self.assertTrue(self.wait(root, clock, lambda _: None)["retry"])
            decision = json.loads((root / f"{EVENT}.json").read_text())
            self.assertEqual(decision["status"], "grant_reserved")
            with patch.object(self.hook, "grant_approval") as grant:
                self.assertFalse(self.wait(root, clock, lambda _: None)["retry"])
                grant.assert_not_called()

    def test_event_write_failure_denies_interactive_hooks_without_wait(self):
        for kind, tool in (("PermissionRequest", "Bash"), ("PermissionDenied", "Bash"),
                           ("PreToolUse", "AskUserQuestion"), ("Elicitation", "Bash")):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "enabled").touch()
                (root / "events").write_text("blocks event directory")
                payload = dict(self.payload(), hook_event_name=kind, tool_name=tool)
                output = io.StringIO()
                with patch.dict(os.environ, {"STARLING_HOOK_TESTING": "1", "STARLING_TELEGRAM_DATA_DIR": str(root)}), \
                     patch.object(self.hook.sys, "stdin", io.StringIO(json.dumps(payload))), \
                     patch.object(self.hook, "wait_for_decision") as wait, contextlib.redirect_stdout(output):
                    self.assertEqual(self.hook.main(), 0)
                wait.assert_not_called()
                self.assertNotIn('"allow"', output.getvalue())
                self.assertEqual(json.loads(output.getvalue())["hookSpecificOutput"]["hookEventName"], kind)


if __name__ == "__main__":
    unittest.main()
