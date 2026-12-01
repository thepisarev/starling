import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from bridge_paths import bridge_script


class TelegramSenderTests(unittest.TestCase):
    def sender(self) -> Path:
        return bridge_script("bin/starling-telegram-send")

    def fixture(self, root: Path) -> tuple[dict[str, str], Path, Path]:
        workspace = root / "workspace"
        workspace.mkdir()
        metadata = root / ".local/state/starling/sessions"
        metadata.mkdir(parents=True)
        (metadata / "s-test.json").write_text(
            json.dumps({"workdir": str(workspace)}), encoding="utf-8"
        )
        data = root / "bridge-data"
        env = os.environ.copy()
        env.update(
            HOME=str(root),
            STARLING_SESSION_ID="s-test",
            STARLING_TELEGRAM_DATA_DIR=str(data),
        )
        return env, workspace, data

    def test_stages_workspace_file_atomically(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            env, workspace, data = self.fixture(root)
            source = workspace / "report.txt"
            source.write_text("ready", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(self.sender()), "report.txt", "--caption", "Report"],
                cwd=workspace,
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            events = list((data / "outbox/pending").glob("*.json"))
            self.assertEqual(len(events), 1)
            payload = json.loads(events[0].read_text(encoding="utf-8"))
            staged = Path(payload["path"])
            self.assertEqual(payload["session_id"], "s-test")
            self.assertEqual(payload["caption"], "Report")
            self.assertEqual(staged.read_text(encoding="utf-8"), "ready")
            self.assertEqual(staged.stat().st_mode & 0o777, 0o600)

    def test_rejects_file_outside_session_workspace(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            env, workspace, data = self.fixture(root)
            outside = root / "secret.txt"
            outside.write_text("no", encoding="utf-8")
            result = subprocess.run(
                [sys.executable, str(self.sender()), str(outside)],
                cwd=workspace,
                env=env,
                text=True,
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertIn("must be inside", result.stderr)
            self.assertFalse((data / "outbox/pending").exists())


if __name__ == "__main__":
    unittest.main()
