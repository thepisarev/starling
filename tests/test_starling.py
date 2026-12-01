import asyncio
import json
import signal
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch

from starling.starling import StarlingClient, StarlingError


class StarlingClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.stdin_capture = self.root / "stdin"
        self.args_capture = self.root / "args"
        executable = self.root / "fake-starling"
        executable.write_text(
            textwrap.dedent(
                f"""\
                #!/usr/bin/env python3
                import json, pathlib, sys
                if sys.argv[1:3] == ["list", "--json"]:
                    print(json.dumps([{{"id":"s-one","active":True}}]))
                elif sys.argv[1:3] == ["inspect", "--json"]:
                    print(json.dumps({{"id":sys.argv[3],"active":True}}))
                elif sys.argv[1] in ("send", "control-send"):
                    pathlib.Path({str(self.stdin_capture)!r}).write_bytes(sys.stdin.buffer.read())
                    pathlib.Path({str(self.args_capture)!r}).write_text(json.dumps(sys.argv[1:]))
                elif sys.argv[1] == "new":
                    print(json.dumps({{"id":"s-new","active":True,"argv":sys.argv[2:]}}))
                elif sys.argv[1] == "question-popup":
                    print("SHOWN")
                elif sys.argv[1] in (
                    "interrupt", "capture", "stop", "rename", "key",
                    "resume-choice", "model-switch-choice", "control-recover",
                ):
                    pathlib.Path({str(self.args_capture)!r}).write_text(json.dumps(sys.argv[1:]))
                    if sys.argv[1] != "control-recover":
                        print("captured")
                else:
                    print("bad", file=sys.stderr); raise SystemExit(2)
                """
            ),
            encoding="utf-8",
        )
        executable.chmod(0o700)
        self.client = StarlingClient(executable)

    async def asyncTearDown(self) -> None:
        self.temp.cleanup()

    async def test_list_inspect_and_literal_multiline_send(self) -> None:
        self.assertEqual((await self.client.list_sessions())[0]["id"], "s-one")
        self.assertEqual((await self.client.inspect("s-one"))["id"], "s-one")
        prompt = "line one\n`$()` line two"
        delivery_id = "a" * 64
        await self.client.send("s-one", prompt, delivery_id=delivery_id)
        self.assertEqual(self.stdin_capture.read_text(), prompt)
        self.assertEqual(
            json.loads(self.args_capture.read_text()),
            ["send", "--delivery-id", delivery_id, "s-one"],
        )
        await self.client.send_control("s-one", "/model fable")
        self.assertEqual(self.stdin_capture.read_text(), "/model fable")
        self.assertTrue(
            await self.client.show_question(
                "s-one", "123e4567-e89b-42d3-a456-426614174000"
            )
        )

    async def test_empty_prompt_is_rejected(self) -> None:
        with self.assertRaises(StarlingError):
            await self.client.send("s-one", "  ")
        with self.assertRaises(StarlingError):
            await self.client.send_control("s-one", "  ")

    async def test_cancellation_during_spawn_kills_and_reaps_child(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        spawn = asyncio.create_subprocess_exec
        process = None

        async def delayed_spawn(*args, **kwargs):
            nonlocal process
            process = await spawn(*args, **kwargs)
            started.set()
            # Hold the process handle inside startup until cancellation arrives.
            await release.wait()
            return process

        client = StarlingClient(Path(sys.executable))
        with patch("asyncio.create_subprocess_exec", side_effect=delayed_spawn):
            task = asyncio.create_task(client._run("-c", "import time; time.sleep(60)"))
            try:
                await asyncio.wait_for(started.wait(), timeout=5)
                task.cancel()
                await asyncio.sleep(0)
                task.cancel()
                await asyncio.sleep(0)
                release.set()
                done, _ = await asyncio.wait({task}, timeout=5)
                self.assertIn(task, done)
                with self.assertRaises(asyncio.CancelledError):
                    task.result()
                self.assertEqual(process.returncode, -signal.SIGKILL)
            finally:
                release.set()
                if process is not None and process.returncode is None:
                    process.kill()
                    await process.communicate()
                if not task.done():
                    task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_control_startup_recovery_and_targeted_recovery(self) -> None:
        await self.client.recover_control_sends()
        self.assertEqual(json.loads(self.args_capture.read_text()), ["control-recover"])
        await self.client.recover_control_sends("s-one")
        self.assertEqual(json.loads(self.args_capture.read_text()), ["control-recover", "s-one"])

    async def test_control_failure_recovers_outside_killed_process_group(self) -> None:
        for failure in (StarlingError("timed out"), asyncio.CancelledError()):
            with self.subTest(failure=type(failure).__name__):
                run = AsyncMock(side_effect=[failure, b""])
                with patch.object(StarlingClient, "_run", run):
                    with self.assertRaises(type(failure)):
                        await self.client.send_control("s-one", "/model opus")
                self.assertEqual(run.await_args_list[0].args, ("control-send", "s-one"))
                self.assertEqual(run.await_args_list[1].args, ("control-recover", "s-one"))

    async def test_start_resume_stop_and_rename(self) -> None:
        created = await self.client.new_session(
            "/work/project", "Project title", resume_uuid="uuid-old"
        )
        self.assertEqual(created["id"], "s-new")
        self.assertEqual(
            created["argv"],
            [
                "--detach",
                "--json",
                "--same-dir",
                "/work/project",
                "Project title",
                "--",
                "--resume",
                "uuid-old",
            ],
        )
        await self.client.stop("s-new")
        await self.client.rename("s-new", "Renamed")
        for key in ("Escape", "Enter", "Up", "Down", "Tab", "1", "9"):
            await self.client.key("s-new", key)
        await self.client.resume_choice("s-new", "full")
        await self.client.model_switch_choice("s-new", "yes", "Opus 5")
        self.assertEqual(
            json.loads(self.args_capture.read_text()),
            [
                "model-switch-choice", "s-new", "yes",
                "--expected-target", "Opus 5",
            ],
        )
        with self.assertRaises(StarlingError):
            await self.client.key("s-new", "C-c")
        with self.assertRaises(StarlingError):
            await self.client.resume_choice("s-new", "forever")
        with self.assertRaises(StarlingError):
            await self.client.model_switch_choice("s-new", "maybe", "Opus 5")


    async def test_deferred_recovery_blocks_terminal_input_until_success(self):
        for method, args in (
            ("send", ("s-one", "prompt")),
            ("send_control", ("s-one", "/model opus")),
            ("interrupt", ("s-one",)), ("key", ("s-one", "Enter")),
            ("resume_choice", ("s-one", "full")),
            ("model_switch_choice", ("s-one", "yes", "opus")),
            ("show_question", ("s-one", "event")),
        ):
            with self.subTest(method=method):
                with patch.object(StarlingClient, "_run", AsyncMock(return_value=b"DEFERRED s-one\n")):
                    await self.client.recover_control_sends()
                with patch("asyncio.create_subprocess_exec", AsyncMock()) as launch:
                    # send_control's cleanup may retry recovery, but never the
                    # rejected command itself. Other commands launch nothing.
                    if method == "send_control":
                        with patch.object(StarlingClient, "recover_control_sends", AsyncMock(return_value={"s-one"})):
                            with self.assertRaises(StarlingError):
                                await getattr(self.client, method)(*args)
                    else:
                        with self.assertRaises(StarlingError):
                            await getattr(self.client, method)(*args)
                    launch.assert_not_called()
        await self.client.recover_control_sends("s-one")
        await self.client.key("s-one", "Enter")
        self.assertEqual(json.loads(self.args_capture.read_text()), ["key", "s-one", "Enter"])

    async def test_stop_is_available_during_targeted_or_unknown_recovery(self):
        for pending in ({"s-one"}, {"*"}):
            with self.subTest(pending=pending):
                self.client._recovery_pending.clear()
                self.client._recovery_pending.update(pending)
                await self.client.stop("s-one")
                self.assertEqual(json.loads(self.args_capture.read_text()), ["stop", "s-one"])
                # Stop does not claim that the composer was recovered.
                self.assertEqual(self.client._recovery_pending, pending)
                with self.assertRaises(StarlingError):
                    await self.client.key("s-one", "Enter")

    async def test_failed_recovery_keeps_unknown_sessions_blocked_until_full_retry(self):
        for failure in (StarlingError("timeout"), OSError("cannot start helper")):
            with self.subTest(failure=type(failure).__name__):
                with patch.object(StarlingClient, "_run", AsyncMock(side_effect=failure)):
                    with self.assertRaises(type(failure)):
                        await self.client.recover_control_sends()
                with patch("asyncio.create_subprocess_exec", AsyncMock()) as launch:
                    with self.assertRaises(StarlingError):
                        await self.client.interrupt("s-other")
                    launch.assert_not_called()
                await self.client.recover_control_sends("s-one")
                with self.assertRaises(StarlingError):
                    await self.client.interrupt("s-other")
                await self.client.recover_control_sends()
                await self.client.interrupt("s-other")


if __name__ == "__main__":
    unittest.main()
