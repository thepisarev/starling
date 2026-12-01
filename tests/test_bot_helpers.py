import asyncio
import json
import os
import shlex
import subprocess
import sys
import unittest
import tempfile
from pathlib import Path

from bridge_paths import bridge_script
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch
from telegram.error import BadRequest, Conflict, NetworkError, TelegramError
from telegram.ext import ApplicationHandlerStop

from starling.bot import Bridge, split_text
from starling.config import Config
from starling.starling import StarlingClient, StarlingError
from starling.voice import GroqWhisper, TranscriptionError
import httpx


class FakeControlStarling:
    def __init__(self, panes: list[str]):
        self.panes = panes
        self.keys: list[tuple[str, str]] = []

    async def capture(self, session_id: str, lines: int = 80) -> str:
        del session_id, lines
        return self.panes.pop(0) if len(self.panes) > 1 else self.panes[0]

    async def key(self, session_id: str, key: str) -> None:
        self.keys.append((session_id, key))


class FakeIdleStarling:
    def __init__(self, statuses: list[str], pane: str = ""):
        self.statuses = statuses
        self.pane = pane

    async def inspect(self, session_id: str):
        status = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
        return {
            "id": session_id,
            "active": True,
            "claude": {
                "pid": 123,
                "sessionId": "uuid-one",
                "transcript": "/tmp/session.jsonl",
                "status": status,
            },
        }

    async def capture(self, session_id: str, lines: int = 80) -> str:
        del session_id, lines
        return self.pane


class BotHelperTests(unittest.TestCase):
    @staticmethod
    def config() -> Config:
        return Config(
            telegram_bot_token="test",
            allowed_user_id=42,
            starling_bin=Path("/bin/false"),
            data_dir=Path("/tmp/starling-bridge-test-unused"),
            groq_api_key="test",
            groq_base_url="https://example.invalid",
            groq_model="test",
            max_voice_seconds=1200,
            max_voice_bytes=20 * 1024 * 1024,
            poll_seconds=1,
        )

    def test_split_text_preserves_content(self) -> None:
        source = "alpha beta gamma\ndelta epsilon zeta"
        chunks = split_text(source, limit=18)
        self.assertGreater(len(chunks), 1)
        self.assertEqual(" ".join(" ".join(chunks).split()), " ".join(source.split()))
        self.assertTrue(all(len(chunk) <= 18 for chunk in chunks))

    def test_control_audit_reads_only_appended_command(self) -> None:
        with tempfile.TemporaryDirectory() as raw_root:
            transcript = Path(raw_root) / "session.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/compact</command-name>'
                '<command-args></command-args>"}}\n',
                encoding="utf-8",
            )
            offset = transcript.stat().st_size
            with transcript.open("a", encoding="utf-8") as stream:
                stream.write(
                    '{"type":"user","message":{"content":"'
                    '<command-name>/model</command-name>'
                    '<command-args>fable</command-args>"}}\n'
                )
            self.assertEqual(
                Bridge._control_from_transcript(transcript, offset),
                ("model", "fable"),
            )

    def test_control_audit_exposes_wrong_command(self) -> None:
        with tempfile.TemporaryDirectory() as raw_root:
            transcript = Path(raw_root) / "session.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/compact</command-name>'
                '<command-args></command-args>"}}\n',
                encoding="utf-8",
            )
            self.assertEqual(
                Bridge._control_from_transcript(transcript, 0),
                ("compact", ""),
            )

    def test_control_audit_detects_any_unknown_slash_command(self) -> None:
        with tempfile.TemporaryDirectory() as raw_root:
            transcript = Path(raw_root) / "session.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/doctor</command-name>'
                '<command-args>now</command-args>"}}\n',
                encoding="utf-8",
            )
            self.assertEqual(
                Bridge._control_from_transcript(transcript, 0),
                ("doctor", "now"),
            )

    def test_model_result_audit_reads_structural_stdout_and_strips_ansi(self) -> None:
        with tempfile.TemporaryDirectory() as raw_root:
            transcript = Path(raw_root) / "session.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<local-command-stdout>Set model to Fable 5</local-command-stdout>'
                '"}}\n',
                encoding="utf-8",
            )
            offset = transcript.stat().st_size
            with transcript.open("a", encoding="utf-8") as stream:
                stream.write(
                    '{"type":"user","message":{"content":"'
                    '<local-command-stdout>Set model to \\u001b[1mOpus 5'
                    '\\u001b[22m and saved as your default for new sessions'
                    '</local-command-stdout>"}}\n'
                )
            self.assertEqual(
                Bridge._model_result_from_transcript(transcript, offset),
                "Set model to Opus 5 and saved as your default for new sessions",
            )

    def test_model_result_audit_uses_latest_result_after_card_boundary(self) -> None:
        with tempfile.TemporaryDirectory() as raw_root:
            transcript = Path(raw_root) / "session.jsonl"
            transcript.write_text("", encoding="utf-8")
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<local-command-stdout>Set model to Opus 5</local-command-stdout>'
                '"}}\n'
                '{"type":"user","message":{"content":"'
                '<local-command-stdout>Set model to Sonnet 5</local-command-stdout>'
                '"}}\n',
                encoding="utf-8",
            )
            self.assertEqual(
                Bridge._model_result_from_transcript(transcript, 0),
                "Set model to Sonnet 5",
            )

    def test_control_audit_rejects_name_and_args_from_different_records(self) -> None:
        with tempfile.TemporaryDirectory() as raw_root:
            transcript = Path(raw_root) / "session.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/model</command-name>"}}\n'
                '{"type":"user","message":{"content":"'
                '<command-args>fable</command-args>"}}\n',
                encoding="utf-8",
            )
            self.assertEqual(
                Bridge._control_from_transcript(transcript, 0),
                ("model", ""),
            )

    def test_allowed_requires_owner_and_private_chat(self) -> None:
        bridge = object.__new__(Bridge)
        bridge.config = self.config()
        private = SimpleNamespace(
            effective_user=SimpleNamespace(id=42),
            effective_chat=SimpleNamespace(type="private"),
        )
        group = SimpleNamespace(
            effective_user=SimpleNamespace(id=42),
            effective_chat=SimpleNamespace(type="group"),
        )
        stranger = SimpleNamespace(
            effective_user=SimpleNamespace(id=7),
            effective_chat=SimpleNamespace(type="private"),
        )
        self.assertTrue(bridge.allowed(private))
        self.assertFalse(bridge.allowed(group))
        self.assertFalse(bridge.allowed(stranger))


class CallbackHelperTests(unittest.IsolatedAsyncioTestCase):
    async def test_identical_edit_is_a_successful_noop(self) -> None:
        query = SimpleNamespace(
            edit_message_text=AsyncMock(
                side_effect=BadRequest("Message is not modified: identical")
            )
        )
        changed = await Bridge._edit_callback(query, "same", SimpleNamespace())
        self.assertFalse(changed)


class GuardTests(unittest.IsolatedAsyncioTestCase):
    async def test_guard_atomically_rejects_duplicate_update(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        executable = Path(directory.name) / "starling"
        executable.write_text("#!/bin/sh\nexit 1\n", encoding="utf-8")
        executable.chmod(0o700)
        config = Config(
            telegram_bot_token="test",
            allowed_user_id=42,
            starling_bin=executable,
            data_dir=Path(directory.name) / "data",
            groq_api_key="test",
            groq_base_url="https://example.invalid",
            groq_model="test",
            max_voice_seconds=1200,
            max_voice_bytes=20 * 1024 * 1024,
            poll_seconds=1,
        )
        bridge = Bridge(config)
        self.addCleanup(bridge.state.close)
        self.addAsyncCleanup(bridge.message_ledger.run, bridge.message_ledger.close)
        self.addAsyncCleanup(bridge.stop_background)
        update = SimpleNamespace(
            update_id=123,
            effective_user=SimpleNamespace(id=42),
            effective_chat=SimpleNamespace(type="private"),
        )
        await bridge.guard(update, None)
        self.assertTrue(bridge.state.update_processed(123))
        with self.assertRaises(ApplicationHandlerStop):
            await bridge.guard(update, None)


class ControlResultTests(unittest.IsolatedAsyncioTestCase):
    def bridge(self, root: Path, panes: list[str]) -> tuple[Bridge, FakeControlStarling]:
        config = Config(
            telegram_bot_token="test",
            allowed_user_id=42,
            starling_bin=Path("/bin/false"),
            data_dir=root / "data",
            groq_api_key="test",
            groq_base_url="https://example.invalid",
            groq_model="test",
            max_voice_seconds=1200,
            max_voice_bytes=20 * 1024 * 1024,
            poll_seconds=1,
        )
        bridge = Bridge(config)
        fake = FakeControlStarling(panes)
        bridge.starling = fake
        return bridge, fake

    async def test_polling_conflict_does_not_page_the_owner(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, _ = self.bridge(Path(directory), [""])
            bridge.state.set_owner_chat(42)
            context = SimpleNamespace(
                error=Conflict("terminated by other getUpdates request"),
                bot=SimpleNamespace(send_message=AsyncMock()),
            )
            await bridge.error_handler(None, context)
            context.bot.send_message.assert_not_called()
            context.error = NetworkError("read reset")
            await bridge.error_handler(None, context)
            context.bot.send_message.assert_not_called()
            context.error = TelegramError("unexpected")
            await bridge.error_handler(None, context)
            context.bot.send_message.assert_awaited()
            bridge.state.close()

    async def test_unavailable_fable_is_cancelled(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, fake = self.bridge(
                Path(directory),
                [
                    "/model fable\nSwitch to Fable 5?\n"
                    "You don't have usage credits\nEnter to confirm"
                ],
            )
            success, message = await bridge._wait_control_result(
                "s-one", "model", "fable"
            )
            self.assertFalse(success)
            self.assertIn("usage credits", message)
            self.assertEqual(fake.keys, [("s-one", "Escape")])
            bridge.state.close()

    async def test_control_audit_fails_closed_without_transcript(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, _ = self.bridge(Path(directory), [""])
            with self.assertRaises(StarlingError):
                await bridge._verify_submitted_control(
                    None, 0, "model", "fable", "s-one"
                )
            bridge.state.close()

    async def test_model_modal_is_a_pending_choice_before_transcript_audit(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge, fake = self.bridge(root, [""])

            async def inspect(session_id: str) -> dict:
                return {
                    "id": session_id,
                    "title": "nlpmil",
                    "tui": {
                        "class": "model-switch-choice",
                        "hint": "history-reread",
                        "target": "Opus 5",
                        "selected": 1,
                    },
                }

            fake.inspect = inspect
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")

            class Message:
                def __init__(self) -> None:
                    self.replies: list[tuple[str, object]] = []

                async def reply_text(self, text: str, **kwargs) -> None:
                    self.replies.append((text, kwargs.get("reply_markup")))

            message = Message()
            waiting = await bridge._verify_model_submission_or_confirmation(
                SimpleNamespace(effective_message=message),
                {"id": "s-one", "title": "nlpmil"},
                transcript,
                0,
                "opus",
                123.0,
            )
            self.assertTrue(waiting)
            self.assertEqual(len(message.replies), 1)
            self.assertIn("Opus 5", message.replies[0][0])
            labels = [
                row[0].text
                for row in message.replies[0][1].inline_keyboard
            ]
            self.assertEqual(
                labels,
                ["Да, переключить на Opus 5", "Нет, оставить прежнюю"],
            )
            await bridge._reply_model_switch_choice(
                SimpleNamespace(effective_message=message),
                await fake.inspect("s-one"),
                "opus",
                transcript=transcript,
                transcript_offset=0,
                previous_capture=123.0,
            )
            self.assertEqual(len(message.replies), 1, "same modal must have one card")
            self.assertEqual(fake.keys, [])
            bridge.state.close()

    async def test_wrong_compact_audit_sets_pending_guard(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge, _ = self.bridge(root, [""])
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/compact</command-name>'
                '<command-args></command-args>"}}\n',
                encoding="utf-8",
            )
            with self.assertRaises(StarlingError):
                await bridge._verify_submitted_control(
                    transcript, 0, "model", "fable", "s-one"
                )
            self.assertTrue(bridge._compact_in_progress("s-one"))
            bridge.state.close()

    async def test_model_success_reports_default_side_effect(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, fake = self.bridge(
                Path(directory),
                [
                    "/model sonnet\n"
                    "Set model to Sonnet 5 and saved as your default for new sessions"
                ],
            )
            success, message = await bridge._wait_control_result(
                "s-one", "model", "sonnet"
            )
            self.assertTrue(success)
            self.assertIn("по умолчанию", message)
            self.assertEqual(fake.keys, [])
            bridge.state.close()

    async def test_model_transcript_result_requires_exact_display_target(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge, _ = self.bridge(root, [""])
            transcript = root / "session.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<local-command-stdout>Set model to Opus 5.1</local-command-stdout>'
                '"}}\n',
                encoding="utf-8",
            )
            success, message = await bridge._wait_model_transcript_result(
                transcript, 0, "Opus 5"
            )
            self.assertFalse(success)
            self.assertIn("другую модель", message)
            self.assertEqual(
                Bridge._model_target_from_result(
                    "Set model to Opus 5 and saved as your default for new sessions"
                ),
                "Opus 5",
            )
            bridge.state.close()

    async def test_model_result_for_wrong_alias_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, fake = self.bridge(
                Path(directory), ["/model fable\nSet model to Opus 5"]
            )
            success, message = await bridge._wait_control_result(
                "s-one", "model", "fable"
            )
            self.assertFalse(success)
            self.assertIn("другую модель", message)
            self.assertEqual(fake.keys, [])
            bridge.state.close()

    async def test_timeout_without_recognized_modal_sends_no_keys(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, fake = self.bridge(
                Path(directory), ["/model fable\nUnknown future UI"]
            )
            ticks = iter((0.0, 16.0, 16.0))
            with patch("starling.bot.time.monotonic", side_effect=lambda: next(ticks)):
                success, message = await bridge._wait_control_result(
                    "s-one", "model", "fable"
                )
            self.assertFalse(success)
            self.assertIn("неизвестно", message)
            self.assertEqual(fake.keys, [])
            bridge.state.close()

    async def test_model_confirmation_never_auto_presses_enter(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            section = (
                "/model opus\nSwitch to Opus 5?\n"
                "  1. Switch to Opus 5\n❯ 2. Keep Sonnet 5\nEnter to confirm"
            )
            verified = (
                "/model opus\nSwitch to Opus 5?\n"
                "❯ 1. Switch to Opus 5\n  2. Keep Sonnet 5\nEnter to confirm"
            )
            bridge, fake = self.bridge(Path(directory), [section, verified, "/model opus\nSet model to Opus 5"])
            with patch("starling.bot.asyncio.sleep", new=AsyncMock()):
                success, message = await bridge._wait_control_result(
                    "s-one", "model", "opus"
                )
            self.assertFalse(success)
            self.assertIn("явного подтверждения", message)
            self.assertEqual(fake.keys, [])
            bridge.state.close()

    async def test_model_history_reread_confirmation_is_offered_not_confirmed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            section = (
                "/model fable\nSwitch to Fable 5?\n"
                "The next response must re-read the entire conversation without cache.\n"
                "  1. Yes, switch to Fable 5\n❯ 2. No, keep Opus 5"
            )
            verified = (
                "/model fable\nSwitch to Fable 5?\n"
                "The next response must re-read the entire conversation without cache.\n"
                "❯ 1. Yes, switch to Fable 5\n  2. No, keep Opus 5"
            )
            bridge, fake = self.bridge(
                Path(directory),
                [section, verified, "/model fable\nSet model to Fable 5"],
            )
            notice = AsyncMock()
            with patch("starling.bot.asyncio.sleep", new=AsyncMock()):
                success, result = await bridge._wait_control_result(
                    "s-one", "model", "fable", on_confirmation=notice
                )
            self.assertFalse(success)
            self.assertEqual(result, "__model_confirmation_pending__")
            notice.assert_awaited_once()
            self.assertIn("re-read the entire conversation", notice.await_args.args[0])
            self.assertEqual(fake.keys, [])
            bridge.state.close()

    def test_history_confirmation_need_not_repeat_model_name(self) -> None:
        section = (
            "/model fable\n"
            "The next response must re-read the entire conversation without cache.\n"
            "❯ 1. Yes, continue\n  2. No, cancel"
        )
        self.assertTrue(Bridge._is_model_confirmation(section, "fable"))

    def test_unrelated_yes_no_dialog_is_not_a_model_confirmation(self) -> None:
        section = (
            "/model fable\nDelete local settings?\n"
            "❯ 1. Yes, continue\n  2. No, cancel"
        )
        self.assertFalse(Bridge._is_model_confirmation(section, "fable"))

    async def test_control_rechecks_registry_before_send(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, _ = self.bridge(Path(directory), [""])
            bridge.starling = FakeIdleStarling(["idle", "busy"])
            with patch("starling.bot.asyncio.sleep", new=AsyncMock()):
                with self.assertRaises(StarlingError):
                    await bridge._inspect_idle_stable("s-one")
            bridge.state.close()

    async def test_control_rejects_busy_tui_even_with_stale_registry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, _ = self.bridge(Path(directory), [""])
            bridge.starling = FakeIdleStarling(
                ["idle", "idle"], "✢ Crystallizing… (31s · ↓ 1.5k tokens)"
            )
            with patch("starling.bot.asyncio.sleep", new=AsyncMock()):
                with self.assertRaises(StarlingError):
                    await bridge._inspect_idle_stable("s-one")
            bridge.state.close()

    async def test_new_session_is_ready_before_first_transcript_exists(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge, _ = self.bridge(Path(directory), [""])
            bridge.starling = FakeIdleStarling(["idle"])
            bridge.starling.statuses = ["idle"]
            # Claude has published its UUID but has not created JSONL yet.
            bridge.starling.inspect = AsyncMock(return_value={
                "id": "s-one", "active": True, "workdir": "/tmp/project",
                "claude": {"sessionId": "123e4567-e89b-42d3-a456-426614174000", "cwd": "/tmp/project", "status": "idle"},
            })
            info = await bridge._inspect_ready("s-one")
            self.assertTrue(str(info["claude"]["transcript"]).endswith("123e4567-e89b-42d3-a456-426614174000.jsonl"))
            bridge.state.close()


class UtilityRegressionTests(unittest.IsolatedAsyncioTestCase):
    async def test_timeout_and_cancellation_reap_child_with_full_pipes(self) -> None:
        for cancel in (False, True):
            with self.subTest(cancel=cancel), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                pid_file = root / "pid"
                script = root / "noisy-starling"
                script.write_text(
                    "#!/bin/sh\n"
                    f'echo "$$" > {shlex.quote(str(pid_file))}\n'
                    f"chunk={'x' * 4096}\n"
                    'while :; do printf "%s" "$chunk"; printf "%s" "$chunk" >&2; done\n'
                )
                script.chmod(0o700)
                client = StarlingClient(script, timeout=0.3 if not cancel else 20)
                task = asyncio.create_task(client._run("noisy"))
                if cancel:
                    for _ in range(100):
                        if pid_file.exists():
                            break
                        await asyncio.sleep(0.01)
                    self.assertTrue(pid_file.exists())
                    task.cancel()
                with self.assertRaises(asyncio.CancelledError if cancel else StarlingError):
                    await asyncio.wait_for(task, 6.0)
                with self.assertRaises(ProcessLookupError):
                    os.kill(int(pid_file.read_text()), 0)

    async def test_transcription_total_deadline_and_sanitized_error(self) -> None:
        async def hanging(_request):
            await asyncio.sleep(20)
            return httpx.Response(200, json={"text": "late"})

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "voice.ogg"
            path.write_bytes(b"OggS")
            whisper = GroqWhisper("key", "https://example.invalid", "test",
                                  transport=httpx.MockTransport(hanging), total_timeout=0.02)
            with self.assertRaises(TranscriptionError) as raised:
                await asyncio.wait_for(whisper.transcribe(path), 0.5)
            self.assertTrue(raised.exception.__suppress_context__)
            self.assertIsNone(raised.exception.__cause__)


class ConnectScriptRegressionTests(unittest.TestCase):
    def run_connect(self, mode, local_api=False):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            commands = root / "commands"
            invocation = root / "invocation"
            script = bridge_script("bin/starling-bot-connect")
            for name, body in {
                "curl": (
                    "import json, sys; sys.stdin.read(); "
                    "print(json.dumps({'ok': True, 'result': {'username': 'examplebot', 'id': 123, 'is_bot': True}}))"
                ),
                "sleep": "pass",
                "systemctl": (
                    "import pathlib, sys\n"
                    f"commands = pathlib.Path({str(commands)!r})\n"
                    f"state = pathlib.Path({str(invocation)!r})\n"
                    "with commands.open('a') as stream: stream.write(' '.join(sys.argv[1:]) + '\\n')\n"
                    "if 'restart' in sys.argv: state.write_text('new')\n"
                    "if 'show' in sys.argv:\n"
                    f"    print('old' if {mode!r} == 'unchanged' else (state.read_text() if state.exists() else 'old'))\n"
                    f"if 'is-active' in sys.argv and {mode!r} == 'dead': sys.exit(1)\n"
                ),
            }.items():
                executable = root / name
                executable.write_text(f"#!{sys.executable}\n{body}\n")
                executable.chmod(0o700)
            environment = dict(os.environ, HOME=str(root), PATH=str(root) + os.pathsep + os.environ["PATH"])
            environment["TELEGRAM_API_BASE"] = "http://localhost:8081" if local_api else ""
            result = subprocess.run(["bash", str(script)], input="123:" + "a" * 35 + "\n321\n",
                                    text=True, capture_output=True, env=environment, timeout=10)
            saved = (root / ".config/starling-telegram/env").read_text().splitlines()
            self.assertEqual([v for v in saved if v.startswith("TELEGRAM_API_BASE=")],
                             ["TELEGRAM_API_BASE=http://localhost:8081"] if local_api else [])
            self.assertIn("ALLOWED_USER_ID=321", saved)
            self.assertIn("TELEGRAM_BOT_ID=123", saved)
            self.assertIn("TELEGRAM_BOT_USERNAME=examplebot", saved)
            return result, commands.read_text().splitlines()

    def test_reconnect_restarts_and_verifies_new_invocation(self) -> None:
        result, commands = self.run_connect("success", local_api=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("--user restart starling-telegram.service", commands)
        self.assertIn("--user is-active --quiet starling-telegram.service", commands)
        self.assertNotIn("--user enable --now starling-telegram.service", commands)
        self.assertNotIn("123:" + "a" * 35, result.stdout + result.stderr)

    def test_failed_or_unchanged_process_never_reports_success(self) -> None:
        for mode in ("unchanged", "dead"):
            with self.subTest(mode=mode):
                result, _ = self.run_connect(mode)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("Готово.", result.stdout)


if __name__ == "__main__":
    unittest.main()
