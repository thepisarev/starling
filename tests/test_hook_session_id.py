"""The hook finds its session when tmux moves a pane out of the session unit."""
from __future__ import annotations

import importlib.machinery
import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from bridge_paths import bridge_script
from unittest.mock import patch

ROOT = Path(__file__).resolve().parents[1]
SLICE = "/user.slice/user-2001.slice/user@2001.service/starling.slice"
PANE = f"0::{SLICE}/tmux-spawn-f7067b66-a5b2-4bab-ab44-2e18294e2b05.scope\n"
LOGIN = "0::/user.slice/user-2001.slice/session-496.scope\n"
SESSION = "s-20261104-091306-4d86"


def load_hook():
    loader = importlib.machinery.SourceFileLoader("starling_hook_session_id", str(bridge_script("libexec/starling-hook")))
    spec = importlib.util.spec_from_loader(loader.name, loader)
    module = importlib.util.module_from_spec(spec)
    loader.exec_module(module)
    return module


class SessionIdTests(unittest.TestCase):
    def setUp(self):
        self.hook = load_hook()
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.cgroup = self.root / "cgroup"
        self.units = self.root / "fs"
        (self.units / SLICE.lstrip("/") / f"starling-{SESSION}.service").mkdir(parents=True)

    def resolve(self, cgroup, session=SESSION):
        self.cgroup.write_text(cgroup)
        env = {key: value for key, value in os.environ.items() if key != "STARLING_SESSION_ID"}
        if session is not None:
            env["STARLING_SESSION_ID"] = session
        with patch.object(self.hook, "CGROUP_FILE", self.cgroup), \
             patch.object(self.hook, "CGROUP_ROOT", self.units), \
             patch.dict(os.environ, env, clear=True):
            return self.hook.current_starling_id()

    def test_tmux_pane_of_a_live_session_uses_its_variable(self):
        self.assertEqual(self.resolve(PANE), SESSION)

    def test_session_unit_cgroup_still_wins_over_the_variable(self):
        self.assertEqual(self.resolve(f"0::{SLICE}/starling-s-unit.service\n"), "s-unit")

    def test_variable_inherited_outside_starling_is_ignored(self):
        self.assertIsNone(self.resolve(LOGIN))

    def test_variable_naming_a_session_without_a_live_unit_is_ignored(self):
        self.assertIsNone(self.resolve(PANE, "s-gone"))

    def test_missing_or_malformed_variable_is_ignored(self):
        for session in (None, "", "s-../../etc", "other"):
            with self.subTest(session=session):
                self.assertIsNone(self.resolve(PANE, session))

    def test_unreadable_cgroup_is_no_session(self):
        with patch.object(self.hook, "CGROUP_FILE", self.root / "absent"):
            self.assertIsNone(self.hook.current_starling_id())


if __name__ == "__main__":
    unittest.main()
