"""Exercise the launcher and session runner with a simulated service manager."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest


from bridge_paths import bridge_script
import runpy
from unittest import mock


STARLING = bridge_script("bin/starling")
RUNNER = bridge_script("libexec/kzc-session-run")


@unittest.skipUnless(shutil.which("jq"), "jq required")
class PromptStateEnvironmentTests(unittest.TestCase):
    def test_custom_state_reaches_claude_via_service_runner_and_tmux(self):
        with tempfile.TemporaryDirectory(prefix="prompt-state-env-") as directory:
            home = Path(directory).resolve()
            binaries = home / ".local/bin"
            binaries.mkdir(parents=True)
            libexec = home / ".local/libexec"
            libexec.mkdir(parents=True)
            shutil.copy2(RUNNER, libexec / "kzc-session-run")
            legacy_bridge = ".local/share/kzc-telegram"
            (libexec / "kzc-host.sh").write_text(
                f'KZC_TELEGRAM_DATA_DIR="$HOME/{legacy_bridge}"\nhost_session_args=(--permission-mode auto)\n'
            )
            config = home / ".config/kzc/tmux.conf"
            config.parent.mkdir(parents=True)
            config.write_text("")
            project = home / "project"
            project.mkdir()
            state = home / "custom state"
            observed = home / "claude-environment.json"
            service_args = home / "systemd-run.json"
            tmux_args = home / "tmux.json"

            def executable(name, body):
                path = binaries / name
                path.write_text(f"#!{sys.executable}\n" + body)
                path.chmod(0o700)

            # A service manager does not inherit arbitrary client variables.
            # Only explicit --setenv values enter the unchanged runner.
            executable("systemd-run", f"""import json, os, subprocess, sys
from pathlib import Path
args = sys.argv[1:]
Path({str(service_args)!r}).write_text(json.dumps(args))
env = {{key: os.environ[key] for key in ('HOME', 'PATH')}}
while args and args[0].startswith('--'):
    option = args.pop(0)
    if option.startswith('--setenv='):
        key, value = option[len('--setenv='):].split('=', 1)
        env[key] = value
sys.exit(subprocess.run(args, env=env).returncode)
""")
            # Launch the runner's actual Claude shell command with inherited
            # environment, like a fresh tmux server; no real session is opened.
            executable("tmux", f"""import json, os, subprocess, sys
from pathlib import Path
if 'new-session' in sys.argv:
    Path({str(tmux_args)!r}).write_text(json.dumps(sys.argv[1:]))
    sys.exit(subprocess.run(['bash', '-c', sys.argv[-1]]).returncode)
sys.exit(int('has-session' in sys.argv and 'KZC_CLAUDE_BIN' in os.environ))
""")
            executable("claude", f"""import json, os
from pathlib import Path
Path({str(observed)!r}).write_text(json.dumps({{
    key: os.environ.get(key) for key in (
        'KZC_STATE_DIR', 'KZC_SESSION_ID', 'KZC_WORKDIR', 'KZC_TELEGRAM_DATA_DIR'
    )
}}))
""")
            executable("flock", "pass")
            executable("date", """import os, sys
if sys.argv[1:] == ['-Is']:
    print('2026-11-17T00:00:00Z')
else:
    os.execv('/bin/date', ['/bin/date', *sys.argv[1:]])
""")
            env = dict(os.environ, HOME=str(home), KZC_STATE_DIR=str(state),
                       PATH=str(binaries) + os.pathsep + os.environ["PATH"])
            env.pop("KZC_CLAUDE_BIN", None)
            # Optional override permits a red run against an extracted base
            # script without changing the checked-out branch or production.
            target = os.environ.get("STARLING_ENV_TEST_SCRIPT", str(STARLING))
            result = subprocess.run(["bash", target, "new", "--detach", "--same-dir", str(project), "--", "--model", "test-model"],
                                    env=env, text=True, capture_output=True, timeout=15)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            values = json.loads(observed.read_text())
            self.assertEqual(values["KZC_STATE_DIR"], str(state))
            sid = values["KZC_SESSION_ID"]
            self.assertRegex(sid, r"^s-[0-9-]+-[0-9a-f]{4}$")
            self.assertEqual(values["KZC_WORKDIR"], str(project))
            # The hooks, not the runner, map a previous host default to the bridge directory.
            directory = runpy.run_path(str(bridge_script("libexec/kzc-hook")))["bridge_directory"]
            with mock.patch.dict(os.environ, HOME=str(home), KZC_TELEGRAM_DATA_DIR=values["KZC_TELEGRAM_DATA_DIR"]):
                self.assertEqual(Path(directory()), home / ".local/share/starling-telegram")
            args = json.loads(service_args.read_text())
            self.assertIn(f"--unit=kzc-{sid}", args)
            self.assertIn("--slice=kzc.slice", args)
            metadata = json.loads((state / "sessions" / f"{sid}.json").read_text())
            self.assertEqual(metadata["id"], sid)
            args = json.loads(tmux_args.read_text())
            self.assertEqual(args[args.index("-S") + 1], str(state / "tmux" / f"{sid}.sock"))
