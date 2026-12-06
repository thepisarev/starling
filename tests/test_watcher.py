import asyncio
import json
import os
import subprocess
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path

from bridge_paths import bridge_script
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from telegram.error import BadRequest, InvalidToken, TimedOut

from starling.bot import Bridge
from starling.config import Config
from starling.events import write_decision
from starling.starling import StarlingError
from starling.transcript import AssistantFile, read_assistant_records


class FakeStarling:
    def __init__(self, sessions):
        self.sessions = sessions

    async def list_sessions(self, active_only=False):
        del active_only
        return self.sessions


class FakeBot:
    def __init__(self, fail: bool = False):
        self.messages = []
        self.rich_messages = []
        self.reply_markups = []
        self.edits = []
        self.fail = fail

    async def _post(self, endpoint, data):
        if self.fail:
            raise RuntimeError("telegram unavailable")
        self.assert_endpoint = endpoint
        markdown = data["rich_message"]["markdown"]
        self.rich_messages.append(markdown)
        self.messages.append((data["chat_id"], markdown.removeprefix("### ")))
        return {"message_id": len(self.messages)}

    async def send_message(self, *, chat_id, text, **kwargs):
        if self.fail:
            raise RuntimeError("telegram unavailable")
        self.messages.append((chat_id, text))
        self.reply_markups.append(kwargs.get("reply_markup"))
        return SimpleNamespace(message_id=len(self.messages))

    async def edit_message_text(self, *, chat_id, message_id, text, **kwargs):
        self.edits.append((message_id, text))
        self.messages[message_id - 1] = (chat_id, text)
        return SimpleNamespace(message_id=message_id)

    async def send_chat_action(self, *, chat_id, action):
        self.messages.append((chat_id, f"action:{action}"))

    async def send_photo(self, *, chat_id, photo, caption):
        self.messages.append((chat_id, f"photo:{Path(photo).name}:{caption}"))
        return SimpleNamespace(message_id=len(self.messages))

    async def send_document(self, *, chat_id, document, filename, caption):
        self.messages.append((chat_id, f"document:{filename}:{caption}"))
        return SimpleNamespace(message_id=len(self.messages))


class WatcherTests(unittest.IsolatedAsyncioTestCase):
    async def test_native_scratchpad_is_bound_to_current_transcript(self) -> None:
        temporary_root = Path("/tmp").resolve() / f"claude-{os.getuid()}"
        temporary_root.mkdir(exist_ok=True)
        with tempfile.TemporaryDirectory(dir=temporary_root) as scratch, tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sid = "123e4567-e89b-42d3-a456-426614174000"
            other = "123e4567-e89b-42d3-a456-426614174001"
            transcript = root / "transcripts" / Path(scratch).name / f"{sid}.jsonl"
            transcript.parent.mkdir(parents=True)
            transcript.write_text("")
            pad = Path(scratch) / sid / "scratchpad"
            pad.mkdir(parents=True)
            report = pad / "report.txt"
            report.write_text("scratchpad report")
            foreign = Path(scratch) / other / "scratchpad/report.txt"
            foreign.parent.mkdir(parents=True)
            foreign.write_text("foreign")
            outside = root / "private.txt"
            outside.write_text("private")
            (pad / "escape.txt").symlink_to(outside)
            config = replace(self.config(root), claude_projects_dir=root / "transcripts", workspaces_dir=root / "workspaces")
            bridge = Bridge(config)
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-one")
            def queue(path, bound=sid):
                return bridge._queue_native_file(
                    "s-one", "123e4567-e89b-42d3-a456-426614174002",
                    AssistantFile(str(path), "report", str(root), "tool-file", 0),
                    transcript=transcript, claude_session_id=bound,
                )
            self.assertFalse(queue(foreign))
            self.assertFalse(queue(report, other))
            self.assertFalse(queue(pad / "escape.txt"))
            self.assertFalse(queue(pad / "missing.txt"))
            self.assertTrue(queue(report))
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            await bridge._process_outbox(app, [{"id": "s-one", "active": True}])
            self.assertEqual(bot.messages, [(100, "document:report.txt:report")])
            await bridge._process_outbox(app, [{"id": "s-one", "active": True}])
            self.assertEqual(len(bot.messages), 1)
            moved = pad.with_name("saved")
            pad.rename(moved)
            pad.symlink_to(moved, target_is_directory=True)
            self.assertFalse(queue(report))

    async def observe_before_output(self, bridge, transcript, session_id="s", claude_id="c", *, offset=0):
        """Observe the live file first, then let this fixture append its output."""
        content = transcript.read_bytes()
        # Observing unchanged EOF must not simulate a file replacement.
        if offset != len(content):
            transcript.write_bytes(content[:offset])
        info = {"id": session_id, "active": True, "claude": {
            "sessionId": claude_id, "transcript": str(transcript), "status": "busy",
        }}
        bridge.starling = FakeStarling([info])
        bridge._set_live_owners([info])
        await bridge._baseline_session(info)
        if offset != len(content):
            transcript.write_bytes(content)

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

    def write_status(self, root: Path, percentage: int) -> None:
        status = root / "status"
        status.mkdir(parents=True, exist_ok=True)
        (status / "uuid-one.json").write_text(
            json.dumps(
                {
                    "session_id": "uuid-one",
                    "model": {"display_name": "Opus 5"},
                    "context_window": {"context_window_size": 200000},
                    "_starling_snapshot": {
                        "captured_at": 1785740000,
                        "context_used_percentage": percentage,
                        "effort": "high",
                    },
                }
            ),
            encoding="utf-8",
        )

    async def test_model_choice_callback_removes_consumed_keyboard(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            token = bridge.state.create_action(
                "model_switch_choice",
                {
                    "session_id": "s-one",
                    "choice": "yes",
                    "expected_target": "Opus 5",
                },
                ttl=60,
                group_id="model-switch:s-one:test",
            )
            bridge._run_action = AsyncMock()
            query = SimpleNamespace(
                data=f"action:{token}",
                answer=AsyncMock(),
                edit_message_reply_markup=AsyncMock(),
            )
            update = SimpleNamespace(
                callback_query=query,
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=SimpleNamespace(),
            )
            await bridge.callback(update, None)
            bridge._run_action.assert_awaited_once()
            query.edit_message_reply_markup.assert_awaited_once_with(
                reply_markup=None
            )
            bridge.state.close()

    async def test_permission_callback_removes_consumed_keyboard(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            token = bridge.state.create_action(
                "permission",
                {
                    "event_id": "123e4567-e89b-42d3-a456-426614174090",
                    "event_name": "PermissionRequest",
                    "decision": "allow",
                    "expires_at": time.time() + 60,
                },
                ttl=60,
                group_id="permission:event",
            )
            bridge._run_action = AsyncMock(return_value=True)
            query = SimpleNamespace(
                data=f"action:{token}",
                answer=AsyncMock(),
                edit_message_reply_markup=AsyncMock(),
            )
            update = SimpleNamespace(
                callback_query=query,
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=SimpleNamespace(),
            )
            await bridge.callback(update, None)
            bridge._run_action.assert_awaited_once()
            query.edit_message_reply_markup.assert_awaited_once_with(
                reply_markup=None
            )
            bridge.state.close()

    async def test_permission_callback_refreshes_keyboard_when_decision_failed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            token = bridge.state.create_action(
                "permission",
                {
                    "event_id": "123e4567-e89b-42d3-a456-426614174090",
                    "event_name": "PermissionRequest",
                    "decision": "allow",
                    "expires_at": time.time() + 60,
                },
                ttl=60,
                group_id="permission:event",
            )
            bridge._run_action = AsyncMock(return_value=False)
            query = SimpleNamespace(
                data=f"action:{token}",
                answer=AsyncMock(),
                edit_message_reply_markup=AsyncMock(),
            )
            update = SimpleNamespace(
                callback_query=query,
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=SimpleNamespace(),
            )
            await bridge.callback(update, None)
            query.edit_message_reply_markup.assert_awaited_once()
            refreshed = query.edit_message_reply_markup.await_args.kwargs[
                "reply_markup"
            ]
            self.assertIsNotNone(refreshed)
            refreshed_buttons = refreshed.inline_keyboard[0]
            self.assertEqual(
                [button.text for button in refreshed_buttons],
                ["Разрешить один раз", "Отклонить"],
            )
            self.assertNotEqual(refreshed_buttons[0].callback_data, query.data)
            bridge.state.close()

    async def test_live_permission_card_allows_waiting_hook_end_to_end(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.activate_hooks()
            hook = bridge_script("libexec/starling-hook")
            env = os.environ.copy()
            env["STARLING_TELEGRAM_DATA_DIR"] = str(bridge.config.data_dir)
            # Test mode only supplies the synthetic starling session id. It does
            # not bypass the heartbeat, event publication, or decision wait.
            env["STARLING_HOOK_TESTING"] = "1"
            proc = subprocess.Popen(
                [str(hook)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
            )

            def cleanup_process() -> None:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=3)
                for stream in (proc.stdin, proc.stdout, proc.stderr):
                    if stream is not None and not stream.closed:
                        stream.close()

            self.addCleanup(cleanup_process)
            self.addCleanup(bridge.state.close)
            assert proc.stdin is not None
            proc.stdin.write(
                json.dumps(
                    {
                        "hook_event_name": "PermissionRequest",
                        "session_id": "uuid-one",
                        "tool_name": "Bash",
                        "tool_input": {"command": "ssh host true"},
                    }
                )
            )
            proc.stdin.close()
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                if list(bridge.config.events_dir.glob("*.json")):
                    break
                await asyncio.sleep(0.02)
            self.assertEqual(len(list(bridge.config.events_dir.glob("*.json"))), 1)
            await asyncio.sleep(0.1)
            self.assertIsNone(proc.poll(), "hook must still wait before the click")
            bot = FakeBot()
            await bridge._process_events(
                SimpleNamespace(bot=bot),
                sessions=[{"id": "s-test", "title": "Scratch"}],
            )
            button = bot.reply_markups[0].inline_keyboard[0][0]
            replies: list[str] = []

            async def reply_text(text: str, **kwargs):
                del kwargs
                replies.append(text)

            query = SimpleNamespace(
                data=button.callback_data,
                answer=AsyncMock(),
                edit_message_reply_markup=AsyncMock(),
            )
            update = SimpleNamespace(
                callback_query=query,
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=SimpleNamespace(reply_text=reply_text),
            )
            await bridge.callback(update, None)
            await asyncio.to_thread(proc.wait, 3)
            assert proc.stdout is not None
            assert proc.stderr is not None
            stdout = proc.stdout.read()
            stderr = proc.stderr.read()
            self.assertEqual(proc.returncode, 0, stderr)
            result = json.loads(stdout)["hookSpecificOutput"]
            self.assertEqual(result["hookEventName"], "PermissionRequest")
            self.assertEqual(result["decision"]["behavior"], "allow")
            self.assertEqual(replies[-1], "Действие разрешено один раз.")
            query.edit_message_reply_markup.assert_awaited_once_with(
                reply_markup=None
            )

    async def test_live_permission_card_deny_unblocks_with_exact_deny(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.activate_hooks()
            hook = bridge_script("libexec/starling-hook")
            env = os.environ.copy()
            env["STARLING_TELEGRAM_DATA_DIR"] = str(bridge.config.data_dir)
            env["STARLING_HOOK_TESTING"] = "1"
            proc = subprocess.Popen(
                [str(hook)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
            )
            try:
                assert proc.stdin is not None
                proc.stdin.write(
                    json.dumps(
                        {
                            "hook_event_name": "PermissionRequest",
                            "session_id": "uuid-one",
                            "tool_name": "Bash",
                            "tool_input": {"command": "ssh host true"},
                        }
                    )
                )
                proc.stdin.close()
                deadline = time.monotonic() + 3
                while time.monotonic() < deadline:
                    if list(bridge.config.events_dir.glob("*.json")):
                        break
                    await asyncio.sleep(0.02)
                self.assertEqual(
                    len(list(bridge.config.events_dir.glob("*.json"))), 1
                )
                await asyncio.sleep(0.1)
                self.assertIsNone(proc.poll(), "hook must still wait before deny")
                bot = FakeBot()
                await bridge._process_events(
                    SimpleNamespace(bot=bot),
                    sessions=[{"id": "s-test", "title": "Scratch"}],
                )
                button = bot.reply_markups[0].inline_keyboard[0][1]
                query = SimpleNamespace(
                    data=button.callback_data,
                    answer=AsyncMock(),
                    edit_message_reply_markup=AsyncMock(),
                )
                update = SimpleNamespace(
                    callback_query=query,
                    effective_user=SimpleNamespace(id=1),
                    effective_chat=SimpleNamespace(id=100, type="private"),
                    effective_message=SimpleNamespace(reply_text=AsyncMock(
                        return_value=SimpleNamespace(message_id=999))),
                )
                await bridge.callback(update, None)
                await asyncio.to_thread(proc.wait, 3)
                assert proc.stdout is not None
                assert proc.stderr is not None
                result = json.loads(proc.stdout.read())["hookSpecificOutput"]
                self.assertEqual(proc.returncode, 0, proc.stderr.read())
                self.assertEqual(result["decision"]["behavior"], "deny")
                query.edit_message_reply_markup.assert_awaited_once_with(
                    reply_markup=None
                )
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=3)
                for stream in (proc.stdin, proc.stdout, proc.stderr):
                    if stream is not None and not stream.closed:
                        stream.close()
                bridge.state.close()

    async def test_live_permission_card_without_click_stays_blocked_then_denies(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.activate_hooks()
            hook = bridge_script("libexec/starling-hook")
            env = os.environ.copy()
            env["STARLING_TELEGRAM_DATA_DIR"] = str(bridge.config.data_dir)
            env["STARLING_HOOK_TESTING"] = "1"
            env["STARLING_PERMISSION_TIMEOUT"] = "1"
            proc = subprocess.Popen(
                [str(hook)],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                env=env,
            )
            try:
                assert proc.stdin is not None
                proc.stdin.write(
                    json.dumps(
                        {
                            "hook_event_name": "PermissionRequest",
                            "session_id": "uuid-one",
                            "tool_name": "Bash",
                            "tool_input": {"command": "ssh host true"},
                        }
                    )
                )
                proc.stdin.close()
                deadline = time.monotonic() + 0.5
                while time.monotonic() < deadline:
                    if list(bridge.config.events_dir.glob("*.json")):
                        break
                    await asyncio.sleep(0.02)
                self.assertEqual(
                    len(list(bridge.config.events_dir.glob("*.json"))), 1
                )
                await asyncio.sleep(0.1)
                self.assertIsNone(proc.poll(), "hook must not fail open without a click")
                await asyncio.to_thread(proc.wait, 3)
                assert proc.stdout is not None
                assert proc.stderr is not None
                result = json.loads(proc.stdout.read())["hookSpecificOutput"]
                self.assertEqual(proc.returncode, 0, proc.stderr.read())
                self.assertEqual(result["decision"]["behavior"], "deny")
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=3)
                for stream in (proc.stdin, proc.stdout, proc.stderr):
                    if stream is not None and not stream.closed:
                        stream.close()
                bridge.state.close()

    async def test_idle_session_sends_only_new_assistant_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text(
                json.dumps({"type": "user", "message": {"content": "hello"}})
                + "\n",
                encoding="utf-8",
            )
            baseline = transcript.stat().st_size
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "idle",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([session])
            await bridge._baseline_session(session)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=baseline,
                last_status="busy",
                pending=True,
            )
            with transcript.open("a", encoding="utf-8") as stream:
                stream.write(
                    json.dumps(
                        {
                            "type": "assistant",
                            "message": {
                                "content": [{"type": "text", "text": "Done"}]
                            },
                        }
                    )
                    + "\n"
                )
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [(100, "Scratch · Claude\n\nDone")])
            self.assertFalse(bridge.state.cursor("s-one")["pending"])
            bridge.state.close()

    async def test_selected_session_streams_each_assistant_record_while_busy(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")
            session = {
                "id": "s-one", "title": "Webshop", "active": True,
                "serviceState": "active",
                "claude": {"sessionId": "uuid-one", "status": "busy", "transcript": str(transcript)},
            }
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-one")
            bridge._set_live_owners([session])
            await bridge._baseline_session(session)
            bridge.state.save_live_cursor(
                "s-one", claude_session_id="uuid-one",
                transcript_path=str(transcript), byte_offset=0,
            )
            rows = [
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Сначала проверю файлы."}, {"type": "tool_use", "name": "Read"}]}},
                {"type": "user", "message": {"content": [{"type": "tool_result", "content": "noise"}]}},
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Нашёл материалы."}]}},
            ]
            transcript.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot), [session])
            self.assertEqual(bot.messages, [
                (100, "Сначала проверю файлы."),
                (100, "Нашёл материалы."),
            ])
            self.assertEqual(bridge.state.live_cursor("s-one")["byte_offset"], transcript.stat().st_size)
            self.assertNotIn("Webshop · Claude", bot.rich_messages[0])
            bridge.state.close()

    async def test_native_send_user_file_uses_existing_outbox_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspaces/project"
            workspace.mkdir(parents=True)
            report = workspace / "report.md"
            report.write_text("result", encoding="utf-8")
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            rows = [
                {
                    "type": "assistant", "cwd": str(workspace),
                    "message": {"content": [{
                        "type": "tool_use", "name": "SendUserFile", "id": "toolu_file",
                        "input": {"files": [str(report)], "caption": "Готовый отчёт"},
                    }]},
                },
                {
                    "type": "user",
                    "message": {"content": [{"type": "tool_result", "tool_use_id": "toolu_file"}]},
                    "toolUseResult": {"attachments": [{"path": str(report), "pathValidated": True}]},
                },
            ]
            transcript.write_text(
                "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
            )
            session = {
                "id": "s-one", "title": "Project", "active": True,
                "serviceState": "active",
                "claude": {"sessionId": "uuid-one", "status": "busy", "transcript": str(transcript)},
            }
            config = self.config(root)
            config = replace(config, workspaces_dir=root / "workspaces")
            bridge = Bridge(config)
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-one")
            bridge.state.save_live_cursor(
                "s-one", claude_session_id="uuid-one",
                transcript_path=str(transcript), byte_offset=0,
            )
            await self.observe_before_output(bridge, transcript, "s-one", "uuid-one")
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            original_send_document = bot.send_document

            async def check_document(**kwargs):
                self.assertEqual(Path(kwargs["document"]).read_bytes(), b"\xef\xbb\xbfresult")
                return await original_send_document(**kwargs)

            bot.send_document = check_document
            await bridge._watch_once(app, [session])
            # Native files enter the durable delivery queue and are drained by
            # the watcher immediately; acknowledged staging files are removed.
            self.assertEqual(bot.messages, [(100, "document:report.md:Готовый отчёт")])
            self.assertEqual(list((config.outbox_dir / "pending").glob("*.json")), [])
            self.assertEqual(list((config.outbox_dir / "files").iterdir()), [])
            deliveries = bridge.state.deliveries("s-one", pending_only=False)
            self.assertEqual(len(deliveries), 1)
            self.assertEqual(deliveries[0]["status"], "sent")
            self.assertEqual(bridge.state.route_for_message(1), "s-one")
            await bridge._watch_once(app, [session])
            await bridge._process_outbox(app, [session])
            self.assertEqual(len(bot.messages), 1)

            bridge.state.close()

    async def test_nonselected_busy_session_streams_current_turn_with_source(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            rows = [
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Old answer"}]}},
                {"type": "user", "message": {"content": "Audit this implementation"}},
                {"type": "assistant", "message": {"content": [{"type": "text", "text": "Checking the live service."}]}},
            ]
            transcript.write_text(
                "".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8"
            )
            session = {
                "id": "s-webshop", "title": "webshop · 03.08 13:20", "active": True,
                "serviceState": "active",
                "claude": {"sessionId": "uuid-webshop", "status": "busy", "transcript": str(transcript)},
            }
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-workspaces")
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot), [session])
            self.assertEqual(bot.messages, [])
            with transcript.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps(rows[-1]) + "\n")
            await bridge._watch_once(SimpleNamespace(bot=bot), [session])
            self.assertEqual(len(bot.rich_messages), 1)
            self.assertIn("### webshop · 03.08 13:20 · Claude", bot.rich_messages[0])
            self.assertIn("Checking the live service.", bot.rich_messages[0])
            self.assertNotIn("Old answer", bot.rich_messages[0])
            self.assertEqual(
                bridge.state.live_cursor("s-webshop")["byte_offset"],
                transcript.stat().st_size,
            )
            bridge.state.close()

    async def test_rich_markdown_preserves_native_table_syntax(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bot = FakeBot()
            ids = await bridge._send_rich_markdown(
                bot, 100, "## Report\n\n| Metric | Value |\n|---|---:|\n| CPU | **5%** |"
            )
            self.assertEqual(ids, [1])
            self.assertEqual(bot.assert_endpoint, "sendRichMessage")
            self.assertIn("| Metric | Value |", bot.rich_messages[0])
            bridge.state.close()

    async def test_rich_markdown_definitive_rejection_falls_back_to_plain_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bot = FakeBot()

            async def reject_rich(endpoint, data):
                del endpoint, data
                raise BadRequest("rich markup was rejected")

            bot._post = reject_rich
            ids = await bridge._send_rich_markdown(bot, 100, "## Report\n\nBody")
            self.assertEqual(ids, [1])
            self.assertEqual(bot.messages, [(100, "## Report\n\nBody")])
            bridge.state.close()

    async def test_rich_markdown_timeout_after_accept_never_sends_plain_duplicate(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bot = FakeBot()

            async def accept_then_timeout(endpoint, data):
                self.assertEqual(endpoint, "sendRichMessage")
                markdown = data["rich_message"]["markdown"]
                bot.rich_messages.append(markdown)
                bot.messages.append((data["chat_id"], "rich message accepted"))
                raise TimedOut("response timed out after acceptance")

            bot._post = accept_then_timeout
            ids = await bridge._send_rich_markdown(bot, 100, "**Body**")
            self.assertEqual(ids, [])
            self.assertEqual(bot.rich_messages, ["**Body**"])
            self.assertEqual(bot.messages, [(100, "rich message accepted")])
            bridge.state.close()

    async def test_rich_markdown_missing_endpoint_falls_back_before_dispatch(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bot = FakeBot()
            bot._post = None
            ids = await bridge._send_rich_markdown(bot, 100, "**Body**")
            self.assertEqual(ids, [1])
            self.assertEqual(bot.messages, [(100, "**Body**")])
            bridge.state.close()

    async def test_local_bot_api_sends_rich_markdown_via_cloud(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(
                Config(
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
                    telegram_api_base="http://127.0.0.1:8081",
                )
            )
            bot = FakeBot()

            async def unexpected_local_rich(endpoint, data):
                del data
                raise AssertionError(f"must not call local {endpoint}")

            bot._post = unexpected_local_rich
            posted: list[str] = []

            class FakeResponse:
                status_code = 200

                def json(self):
                    return {"ok": True, "result": {"message_id": 77}}

            class FakeClient:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    del args
                    return False

                async def post(self, url, json=None):
                    posted.append(url)
                    self.payload = json
                    return FakeResponse()

            with patch("httpx.AsyncClient", return_value=FakeClient()):
                ids = await bridge._send_rich_markdown(bot, 100, "**Body**")
            self.assertEqual(ids, [77])
            self.assertEqual(bot.messages, [])
            self.assertTrue(posted)
            self.assertTrue(posted[0].startswith("https://api.telegram.org/bot"))
            self.assertIn("sendRichMessage", posted[0])
            self.assertNotIn("127.0.0.1", posted[0])
            bridge.state.close()

    async def test_cloud_rich_connect_failure_falls_back_to_plain(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(
                Config(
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
                    telegram_api_base="http://127.0.0.1:8081",
                )
            )
            bot = FakeBot()
            import httpx

            class FakeClient:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    del args
                    return False

                async def post(self, url, json=None):
                    del url, json
                    raise httpx.ConnectError("offline")

            with patch("httpx.AsyncClient", return_value=FakeClient()):
                ids = await bridge._send_rich_markdown(bot, 100, "**Body**")
            self.assertEqual(ids, [1])
            self.assertEqual(bot.messages, [(100, "**Body**")])
            bridge.state.close()

    async def test_cloud_rich_ok_without_message_id_does_not_duplicate(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(
                Config(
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
                    telegram_api_base="http://127.0.0.1:8081",
                )
            )
            bot = FakeBot()

            class FakeResponse:
                status_code = 200

                def json(self):
                    return {"ok": True, "result": {}}

            class FakeClient:
                async def __aenter__(self):
                    return self

                async def __aexit__(self, *args):
                    del args
                    return False

                async def post(self, url, json=None):
                    del url, json
                    return FakeResponse()

            with patch("httpx.AsyncClient", return_value=FakeClient()):
                ids = await bridge._send_rich_markdown(bot, 100, "**Body**")
            self.assertEqual(ids, [])
            self.assertEqual(bot.messages, [])
            bridge.state.close()

    async def test_rich_markdown_unknown_method_falls_back_to_plain_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bot = FakeBot()

            async def reject_rich(endpoint, data):
                del endpoint, data
                raise InvalidToken("Not Found: method not found")

            bot._post = reject_rich
            ids = await bridge._send_rich_markdown(bot, 100, "## Report\n\nBody")
            self.assertEqual(ids, [1])
            self.assertEqual(bot.messages, [(100, "## Report\n\nBody")])
            bridge.state.close()

    async def test_outbox_sends_selected_image_and_commits_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-webshop")
            event_id = "123e4567-e89b-42d3-a456-426614174099"
            staged = bridge.config.outbox_dir / "files" / f"{event_id}-result.png"
            staged.write_bytes(b"png")
            event = bridge.config.outbox_dir / "pending" / f"{event_id}.json"
            event.write_text(
                json.dumps(
                    {
                        "id": event_id,
                        "session_id": "s-webshop",
                        "path": str(staged),
                        "filename": "result.png",
                        "caption": "Готовый макет",
                        "created_at": bridge.started_at + 1,
                    }
                ),
                encoding="utf-8",
            )
            bot = FakeBot()
            await bridge._process_outbox(
                SimpleNamespace(bot=bot),
                [{"id": "s-webshop", "title": "webshop"}],
            )
            self.assertEqual(bot.messages, [(100, "photo:123e4567-e89b-42d3-a456-426614174099-result.png:Готовый макет")])
            self.assertFalse(event.exists())
            self.assertFalse(staged.exists())
            self.assertTrue(bridge.state.event_delivered(event_id))
            bridge.state.close()

    async def test_transcript_scan_runs_off_loop_and_idle_pending_suffix_is_not_reparsed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            pending = {"type": "assistant", "message": {"content": [
                {"type": "tool_use", "name": "SendUserFile", "id": "tool", "input": {"files": ["x"]}},
            ]}}
            path.write_text(json.dumps(pending) + "\n" + '{"type":"user"', encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.save_live_cursor("s", claude_session_id="c", transcript_path=str(path), byte_offset=0)
            app = SimpleNamespace(bot=FakeBot())
            await self.observe_before_output(bridge, path)
            loop_thread = threading.get_ident()
            scan_threads = []

            def checked_read(*args, **kwargs):
                scan_threads.append(threading.get_ident())
                return read_assistant_records(*args, **kwargs)

            with patch("starling.bot.read_assistant_records", side_effect=checked_read):
                await bridge._flush_live(app, session_id="s", title="s", claude_session_id="c",
                                         transcript=str(path), status="busy")
            self.assertTrue(scan_threads)
            self.assertTrue(all(thread != loop_thread for thread in scan_threads))
            self.assertEqual(bridge.state.live_cursor("s")["byte_offset"], 0)
            with patch("starling.bot.read_assistant_records", side_effect=AssertionError("idle rescan")):
                for _ in range(3):
                    await bridge._flush_live(app, session_id="s", title="s", claude_session_id="c",
                                             transcript=str(path), status="busy")
            bridge.state.close()

    async def test_duplicate_occurrences_survive_restart_and_rewrite_then_idle_is_cheap(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            row = (json.dumps({"type": "assistant", "message": {"content": "repeat"}}) + "\n").encode()
            path.write_bytes(row)
            config = self.config(root)
            bridge = Bridge(config)
            bridge.state.set_owner_chat(100)
            bridge.state.save_live_cursor("s", claude_session_id="c", transcript_path=str(path), byte_offset=0)
            app = SimpleNamespace(bot=FakeBot())
            await self.observe_before_output(bridge, path)

            async def flush():
                await bridge._flush_live(app, session_id="s", title="s", claude_session_id="c",
                                         transcript=str(path), status="busy")

            await flush()
            bridge.state.close()
            bridge = Bridge(config)
            await self.observe_before_output(bridge, path, offset=path.stat().st_size)
            with path.open("ab") as stream:
                stream.write(row)
            await flush()
            delivered = len(app.bot.messages)
            self.assertEqual(delivered, 2)
            replacement = path.with_suffix(".new")
            replacement.write_bytes(row + row)
            replacement.replace(path)
            with patch("starling.bot.read_assistant_records", wraps=read_assistant_records) as reads:
                await flush()
                self.assertEqual(reads.call_count, 0, "replacement baselines EOF without replay scanning")
            self.assertEqual(len(app.bot.messages), delivered)
            with patch("starling.bot.read_assistant_records", side_effect=AssertionError("rescan repeated")):
                await flush()
            with path.open("ab") as stream:
                stream.write(row)
            await flush()
            self.assertEqual(len(app.bot.messages), delivered + 1)
            bridge.state.close()

    async def test_rewrite_preserves_withheld_output_and_clears_unconfirmed_tools(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            rows = [
                {"type": "assistant", "message": {"id": "m", "content": [
                    {"type": "tool_use", "name": "SendUserFile", "id": "old-tool", "input": {"files": ["x"]}},
                ]}},
                {"type": "assistant", "message": {"id": "m", "content": "old withheld"}},
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            config = self.config(root)
            bridge = Bridge(config)
            bridge.state.set_owner_chat(100)
            bridge.state.save_live_cursor("s", claude_session_id="c", transcript_path=str(path), byte_offset=0)
            app = SimpleNamespace(bot=FakeBot())
            await self.observe_before_output(bridge, path)

            async def flush():
                await bridge._flush_live(app, session_id="s", title="s", claude_session_id="c",
                                         transcript=str(path), status="busy")

            await flush()
            self.assertEqual(app.bot.messages, [])
            self.assertGreater(bridge.state.transcript_generation("s", str(path), "c")["scan_offset"], 0)
            replacement = path.with_suffix(".new")
            replacement.write_text(json.dumps({"type": "assistant", "message": {"content": "fresh"}}) + "\n")
            replacement.replace(path)
            await flush()
            self.assertEqual(len(app.bot.messages), 1)
            self.assertIn("old withheld", app.bot.messages[0][1])
            self.assertNotIn("fresh", app.bot.messages[0][1])
            self.assertEqual(bridge.state.transcript_pending_tools("s", str(path), "c").values, {})
            with path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "old-tool", "is_error": True},
                ]}}) + "\n")
            await flush()
            self.assertEqual(len(app.bot.messages), 1)
            with path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({"type": "assistant", "message": {"content": "fresh append"}}) + "\n")
            await flush()
            self.assertEqual(len(app.bot.messages), 2)
            self.assertIn("fresh append", app.bot.messages[-1][1])
            bridge.state.close()

    async def test_missing_transcript_releases_previously_parsed_withheld_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            rows = [
                {"type": "assistant", "message": {"id": "m", "content": [
                    {"type": "tool_use", "name": "SendUserFile", "id": "tool", "input": {"files": ["x"]}},
                ]}},
                {"type": "assistant", "message": {"id": "m", "content": "withheld"}},
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.save_live_cursor("s", claude_session_id="c", transcript_path=str(path), byte_offset=0)
            app = SimpleNamespace(bot=FakeBot())
            await self.observe_before_output(bridge, path)
            async def flush():
                await bridge._flush_live(app, session_id="s", title="s", claude_session_id="c",
                                         transcript=str(path), status="busy")
            await flush()
            self.assertEqual(app.bot.messages, [])
            path.unlink()
            await flush()
            self.assertEqual(len(app.bot.messages), 1)
            self.assertIn("withheld", app.bot.messages[0][1])
            await flush()
            self.assertEqual(len(app.bot.messages), 1)
            bridge.state.close()

    async def test_rewrite_during_enqueue_keeps_newly_parsed_deferred_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            rows = [
                {"type": "assistant", "message": {"id": "m", "content": "ready"}},
                {"type": "assistant", "message": {"id": "m", "content": [
                    {"type": "tool_use", "name": "SendUserFile", "id": "tool", "input": {"files": ["x"]}},
                ]}},
                {"type": "assistant", "message": {"id": "m", "content": "withheld"}},
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.save_live_cursor("s", claude_session_id="c", transcript_path=str(path), byte_offset=0)
            app = SimpleNamespace(bot=FakeBot())
            await self.observe_before_output(bridge, path)
            async def flush():
                await bridge._flush_live(app, session_id="s", title="s", claude_session_id="c",
                                         transcript=str(path), status="busy")
            enqueue = bridge._enqueue_text
            def rewriting_enqueue(*args, **kwargs):
                if args[2] == "ready":
                    path.write_text(json.dumps({"type": "assistant", "message": {"content": "fresh"}}) + "\n")
                return enqueue(*args, **kwargs)
            with patch.object(bridge, "_enqueue_text", side_effect=rewriting_enqueue):
                await flush()
            await flush()
            self.assertEqual(len(app.bot.messages), 2)
            for message, expected in zip(app.bot.messages, ("ready", "withheld")):
                self.assertIn(expected, message[1])
            await flush()
            self.assertEqual(len(app.bot.messages), 2)
            with path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({"type": "assistant", "message": {"content": "fresh append"}}) + "\n")
            await flush()
            self.assertEqual(len(app.bot.messages), 3)
            self.assertIn("fresh append", app.bot.messages[-1][1])
            bridge.state.close()

    async def test_uuid_rotation_retires_unchanged_old_pending_generation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            old_path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            new_path = root / "123e4567-e89b-42d3-a456-426614174001.jsonl"
            old_rows = [
                {"type": "assistant", "message": {"id": "m", "content": [
                    {"type": "tool_use", "name": "SendUserFile", "id": "tool", "input": {"files": ["x"]}},
                ]}},
                {"type": "assistant", "message": {"id": "m", "content": "old withheld"}},
            ]
            old_path.write_text("".join(json.dumps(row) + "\n" for row in old_rows), encoding="utf-8")
            new_path.write_text(json.dumps({"type": "assistant", "message": {"content": "new generation"}}) + "\n")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.save_live_cursor("s", claude_session_id="old", transcript_path=str(old_path), byte_offset=0)
            app = SimpleNamespace(bot=FakeBot())
            await self.observe_before_output(bridge, old_path, "s", "old")
            await bridge._flush_live(app, session_id="s", title="s", claude_session_id="old",
                                     transcript=str(old_path), status="busy")
            self.assertEqual(app.bot.messages, [])
            old_stat = old_path.stat()
            bridge._set_live_owners([{"id": "s", "active": True, "claude": {
                "sessionId": "new", "transcript": str(new_path), "status": "busy",
            }}])
            await bridge._flush_live(app, session_id="s", title="s", claude_session_id="new",
                                     transcript=str(new_path), status="busy")
            self.assertEqual(app.bot.messages, [])
            self.assertEqual(old_path.stat().st_mtime_ns, old_stat.st_mtime_ns)
            retired = bridge.state.transcript_generation("s", str(old_path), "old")
            self.assertEqual(retired["byte_offset"], old_stat.st_size)
            self.assertEqual(bridge.state.transcript_pending_tools("s", str(old_path), "old").values, {})
            await bridge._flush_live(app, session_id="s", title="s", claude_session_id="new",
                                     transcript=str(new_path), status="busy")
            self.assertEqual(app.bot.messages, [])
            with new_path.open("a") as stream:
                stream.write(json.dumps({"type": "assistant", "message": {"content": "fresh generation"}}) + "\n")
            await bridge._flush_live(app, session_id="s", title="s", claude_session_id="new",
                                     transcript=str(new_path), status="busy")
            self.assertEqual(len(app.bot.messages), 1)
            self.assertIn("fresh generation", app.bot.messages[0][1])
            bridge.state.close()

    async def test_rebase_skips_unresolved_muted_file_and_following_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            rows = [
                {"type": "assistant", "message": {"id": "m", "content": [
                    {"type": "tool_use", "name": "SendUserFile", "id": "tool", "input": {"files": ["x"]}},
                ]}},
                {"type": "assistant", "message": {"id": "m", "content": "muted backlog"}},
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            info = {"id": "s", "active": True, "claude": {
                "sessionId": "c", "transcript": str(path), "status": "busy",
            }}
            bridge._set_live_owners([info])
            await bridge._baseline_session(info)
            await bridge._rebase_delivery_cursors([info])
            self.assertEqual(bridge.state.live_cursor("s")["byte_offset"], path.stat().st_size)
            with path.open("a", encoding="utf-8") as stream:
                stream.write(json.dumps({"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "tool", "is_error": True},
                ]}}) + "\n")
                stream.write(json.dumps({"type": "assistant", "message": {"content": "fresh"}}) + "\n")
            bot = FakeBot()
            await bridge._flush_live(SimpleNamespace(bot=bot), session_id="s", title="s",
                                     claude_session_id="c", transcript=str(path), status="busy")
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("fresh", bot.messages[0][1])
            self.assertNotIn("muted backlog", bot.messages[0][1])
            bridge.state.close()

    async def test_rebase_delivery_cursors_skips_muted_backlog(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("old\nnew\n", encoding="utf-8")
            bridge = Bridge(self.config(root))
            session = {
                "id": "s-one",
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "busy",
                    "transcript": str(transcript),
                },
            }
            await bridge._rebase_delivery_cursors([session])
            self.assertEqual(
                bridge.state.live_cursor("s-one")["byte_offset"],
                transcript.stat().st_size,
            )
            self.assertFalse(bridge.state.cursor("s-one")["pending"])
            bridge.state.close()

    async def test_off_and_on_toggle_hooks_without_stopping_service(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("existing history\n", encoding="utf-8")
            session = {
                "id": "s-one",
                "active": True,
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "idle",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.allowed = lambda update: True
            bridge._show_history = AsyncMock()
            replies = []

            async def reply_text(text, **kwargs):
                del kwargs
                replies.append(text)
                return SimpleNamespace(message_id=len(replies))

            bot = FakeBot()
            update = SimpleNamespace(
                effective_message=SimpleNamespace(reply_text=reply_text, get_bot=lambda: bot),
                effective_chat=SimpleNamespace(id=100),
            )
            bridge.activate_hooks()
            queued_hook = bridge.config.events_dir / "queued.json"
            queued_hook.write_text("{}", encoding="utf-8")
            queued_event = bridge.config.outbox_dir / "pending" / "queued.json"
            queued_event.write_text("{}", encoding="utf-8")
            queued_file = bridge.config.outbox_dir / "files" / "queued.bin"
            queued_file.write_bytes(b"staged only")
            await bridge.off(update, SimpleNamespace())
            self.assertTrue(bridge.muted())
            self.assertTrue((bridge.config.data_dir / "enabled").exists())
            self.assertTrue((bridge.config.data_dir / "tmux-only").exists())
            self.assertFalse(queued_hook.exists())
            self.assertFalse(queued_event.exists())
            self.assertFalse(queued_file.exists())
            self.assertIn("выключен", replies[-1])

            # A last event can race with /off; /on drains it too rather than
            # replaying old desktop-time notifications to the phone.
            raced_hook = bridge.config.events_dir / "raced.json"
            raced_hook.write_text("{}", encoding="utf-8")

            await bridge.on(update, SimpleNamespace())
            self.assertFalse(bridge.muted())
            self.assertTrue((bridge.config.data_dir / "enabled").exists())
            self.assertFalse((bridge.config.data_dir / "tmux-only").exists())
            self.assertFalse(raced_hook.exists())
            self.assertIn("включён", replies[-1])
            bridge.state.close()

    async def test_muted_permission_is_denied_without_telegram_or_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            event_id = "123e4567-e89b-42d3-a456-426614174099"
            event_path = bridge.config.events_dir / f"{event_id}.json"
            event_path.write_text(
                json.dumps(
                    {
                        "_bridge_event_id": event_id,
                        "_starling_id": "s-one",
                        "hook_event_name": "PermissionRequest",
                    }
                ),
                encoding="utf-8",
            )
            await bridge._process_muted_question_events()
            decision = json.loads(
                (bridge.config.decisions_dir / f"{event_id}.json").read_text(
                    encoding="utf-8"
                )
            )
            self.assertEqual(decision["decision"], "deny")
            self.assertFalse(event_path.exists())
            bridge.state.close()

    async def test_permission_cards_distinguish_retry_from_live_decision(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            common = {
                "_starling_id": "s-one",
                "_created_at": time.time(),
                "tool_name": "Bash",
                "tool_input": {"command": "ssh host true"},
            }
            await bridge._handle_event(
                app,
                "123e4567-e89b-42d3-a456-426614174091",
                {
                    **common,
                    "hook_event_name": "PermissionDenied",
                    "reason": "Blocked by classifier",
                },
                titles={"s-one": "Scratch"},
            )
            await bridge._handle_event(
                app,
                "123e4567-e89b-42d3-a456-426614174092",
                {**common, "hook_event_name": "PermissionRequest"},
                titles={"s-one": "Scratch"},
            )
            self.assertIn("действие отклонено; доступен точный повтор", bot.messages[0][1])
            self.assertIn("требуется решение", bot.messages[1][1])
            retry_buttons = bot.reply_markups[0].inline_keyboard[0]
            decision_buttons = bot.reply_markups[1].inline_keyboard[0]
            self.assertEqual(
                [button.text for button in retry_buttons],
                ["Повторить точное действие", "Не повторять"],
            )
            self.assertEqual(
                [button.text for button in decision_buttons],
                ["Разрешить один раз", "Отклонить"],
            )
            retry_action = bridge.state.consume_action(
                retry_buttons[0].callback_data.removeprefix("action:")
            )
            decision_action = bridge.state.consume_action(
                decision_buttons[0].callback_data.removeprefix("action:")
            )
            self.assertEqual(retry_action[1]["event_name"], "PermissionDenied")
            self.assertEqual(decision_action[1]["event_name"], "PermissionRequest")
            bridge.state.close()

    async def test_permission_callback_reports_retry_truthfully(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            replies: list[str] = []

            async def reply_text(text: str, **kwargs):
                del kwargs
                replies.append(text)

            update = SimpleNamespace(
                effective_message=SimpleNamespace(reply_text=reply_text)
            )
            await bridge._run_action(
                update,
                "permission",
                {
                    "event_id": "123e4567-e89b-42d3-a456-426614174093",
                    "event_name": "PermissionDenied",
                    "decision": "allow",
                    "expires_at": time.time() + 60,
                },
            )
            self.assertIn("Решение опубликовано", replies[-1])
            self.assertIn("не подтверждена", replies[-1])
            self.assertNotIn("разрешено", replies[-1])
            bridge.state.close()

    async def test_legacy_permission_payload_uses_conservative_retry_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            update = SimpleNamespace(
                effective_message=SimpleNamespace(reply_text=AsyncMock())
            )
            result = await bridge._run_action(
                update,
                "permission",
                {
                    "event_id": "123e4567-e89b-42d3-a456-426614174095",
                    "decision": "allow",
                    "expires_at": time.time() + 60,
                },
            )
            self.assertFalse(result)
            text = update.effective_message.reply_text.await_args.args[0]
            self.assertIn("не подтверждена", text)
            bridge.state.close()

    async def test_live_permission_callback_reports_exact_allow(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            replies: list[str] = []

            async def reply_text(text: str, **kwargs):
                del kwargs
                replies.append(text)

            update = SimpleNamespace(
                effective_message=SimpleNamespace(reply_text=reply_text)
            )
            await bridge._run_action(
                update,
                "permission",
                {
                    "event_id": "123e4567-e89b-42d3-a456-426614174094",
                    "event_name": "PermissionRequest",
                    "decision": "allow",
                    "expires_at": time.time() + 60,
                },
            )
            self.assertIn("не подтверждена", replies[-1])
            bridge.state.close()

    async def test_answered_tmux_question_is_not_resent_after_telegram_retry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            event_id = "123e4567-e89b-42d3-a456-426614174098"
            self.assertTrue(
                write_decision(bridge.config.decisions_dir, event_id, "deny")
            )
            bot = FakeBot()
            delivered = await bridge._handle_event(
                SimpleNamespace(bot=bot),
                event_id,
                {
                    "hook_event_name": "PreToolUse",
                    "tool_name": "AskUserQuestion",
                    "_starling_id": "s-one",
                    "_created_at": time.time(),
                    "tool_input": {"questions": [{"question": "Already answered?"}]},
                },
                titles={"s-one": "Scratch"},
            )
            self.assertTrue(delivered)
            self.assertEqual(bot.messages, [])
            bridge.state.close()

    async def test_model_verifier_accepts_matching_snapshot_in_same_second(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            status = bridge.config.status_dir
            status.mkdir(parents=True, exist_ok=True)
            stamp = int(time.time())
            (status / "uuid-one.json").write_text(
                json.dumps(
                    {
                        "session_id": "uuid-one",
                        "model": {"display_name": "Fable 5"},
                        "_starling_snapshot": {"captured_at": stamp},
                    }
                ),
                encoding="utf-8",
            )

            class InspectStarling:
                async def inspect(self, session_id):
                    self.session_id = session_id
                    return {"claude": {"sessionId": "uuid-one"}}

            bridge.starling = InspectStarling()
            self.assertTrue(
                await bridge._verify_model_snapshot(
                    "s-one", "fable", float(stamp)
                )
            )
            bridge.state.close()

    async def test_model_verifier_does_not_treat_old_snapshot_as_failure(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            status = bridge.config.status_dir
            status.mkdir(parents=True, exist_ok=True)
            stamp = int(time.time())
            (status / "uuid-one.json").write_text(
                json.dumps(
                    {
                        "session_id": "uuid-one",
                        "model": {"display_name": "Fable 5"},
                        "_starling_snapshot": {"captured_at": stamp},
                    }
                ),
                encoding="utf-8",
            )

            class InspectStarling:
                async def inspect(self, session_id):
                    del session_id
                    return {"claude": {"sessionId": "uuid-one"}}

            bridge.starling = InspectStarling()
            ticks = iter((0.0, 9.0))
            with patch(
                "starling.bot.time.monotonic", side_effect=lambda: next(ticks)
            ), patch("starling.bot.asyncio.sleep", new=AsyncMock()):
                verified = await bridge._verify_model_snapshot(
                    "s-one", "opus", float(stamp)
                )
            self.assertIsNone(verified)
            bridge.state.close()

    async def test_model_verifier_rejects_newer_different_exact_variant(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            status = bridge.config.status_dir
            status.mkdir(parents=True, exist_ok=True)
            stamp = int(time.time())
            (status / "uuid-one.json").write_text(
                json.dumps(
                    {
                        "session_id": "uuid-one",
                        "model": {"display_name": "Opus 5.1"},
                        "_starling_snapshot": {"captured_at": stamp + 1},
                    }
                ),
                encoding="utf-8",
            )

            class InspectStarling:
                async def inspect(self, session_id):
                    del session_id
                    return {"claude": {"sessionId": "uuid-one"}}

            bridge.starling = InspectStarling()
            ticks = iter((0.0, 9.0))
            with patch(
                "starling.bot.time.monotonic", side_effect=lambda: next(ticks)
            ), patch("starling.bot.asyncio.sleep", new=AsyncMock()):
                verified = await bridge._verify_model_snapshot(
                    "s-one",
                    "Opus 5",
                    float(stamp),
                    exact_display=True,
                )
            self.assertFalse(verified)
            bridge.state.close()

    async def test_stop_after_live_stream_does_not_duplicate_final_answer(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text(
                json.dumps({"type": "user", "message": {"content": "go"}}) + "\n",
                encoding="utf-8",
            )
            baseline = transcript.stat().st_size
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-one")
            await self.observe_before_output(bridge, transcript, "s-one", "uuid-one")
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=baseline,
                last_status="busy",
                pending=True,
            )
            bridge.state.save_live_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=baseline,
            )
            with transcript.open("a", encoding="utf-8") as stream:
                stream.write(
                    json.dumps(
                        {
                            "type": "assistant",
                            "message": {"content": [{"type": "text", "text": "Final"}]},
                        }
                    )
                    + "\n"
                )
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            await bridge._flush_live(
                app,
                session_id="s-one",
                title="Scratch",
                claude_session_id="uuid-one",
                transcript=str(transcript),
                status="busy",
            )
            delivered = await bridge._handle_event(
                app,
                "123e4567-e89b-42d3-a456-426614174010",
                {
                    "hook_event_name": "Stop",
                    "_starling_id": "s-one",
                    "session_id": "uuid-one",
                    "transcript_path": str(transcript),
                    "last_assistant_message": "Final",
                },
                titles={"s-one": "Scratch"},
            )
            self.assertTrue(delivered)
            self.assertEqual(bot.messages, [(100, "Final")])
            self.assertFalse(bridge.state.cursor("s-one")["pending"])
            bridge.state.close()

    async def test_typing_indicator_tracks_only_selected_busy_session(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bridge.state.set_owner_chat(100)
            bridge.state.set_active_session("s-selected")
            bot = FakeBot()
            sessions = [
                {"id": "s-other", "claude": {"status": "busy"}},
                {"id": "s-selected", "claude": {"status": "busy"}},
            ]
            bridge._set_live_owners(sessions)
            await bridge._send_typing_status(SimpleNamespace(bot=bot), sessions)
            self.assertEqual(bot.messages, [(100, "action:typing")])
            bridge.session_stopped_at["s-selected"] = 1.0
            bot.messages.clear()
            await bridge._send_typing_status(SimpleNamespace(bot=bot), sessions)
            self.assertEqual(bot.messages, [])
            bridge.state.close()

    async def test_idle_prompt_notification_is_suppressed(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bot = FakeBot()
            delivered = await bridge._handle_event(
                SimpleNamespace(bot=bot),
                "123e4567-e89b-42d3-a456-426614174010",
                {
                    "hook_event_name": "Notification",
                    "notification_type": "idle_prompt",
                    "message": "Claude is waiting for your input",
                    "_starling_id": "s-one",
                },
                titles={"s-one": "Scratch"},
            )
            self.assertTrue(delivered)
            self.assertEqual(bot.messages, [])
            bridge.state.close()

    async def test_compaction_events_report_before_and_after(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            bot = FakeBot()
            self.write_status(root, 86)
            common = {
                "_starling_id": "s-one",
                "session_id": "uuid-one",
                "trigger": "manual",
            }
            await bridge._handle_event(
                SimpleNamespace(bot=bot),
                "123e4567-e89b-42d3-a456-426614174011",
                {**common, "hook_event_name": "PreCompact"},
                titles={"s-one": "Scratch"},
            )
            self.assertTrue(bridge._compact_in_progress("s-one"))
            self.assertIn("⏳ Компакция… 86%", bot.messages[0][1])
            self.write_status(root, 21)
            await bridge._handle_event(
                SimpleNamespace(bot=bot),
                "123e4567-e89b-42d3-a456-426614174012",
                {**common, "hook_event_name": "PostCompact"},
                titles={"s-one": "Scratch"},
            )
            self.assertEqual(len(bot.messages), 1)
            self.assertEqual(len(bot.edits), 1)
            self.assertEqual(bot.edits[0][0], 1)
            self.assertIn("✅ Компакция: 86% → 21%", bot.messages[0][1])
            self.assertFalse(bridge._compact_in_progress("s-one"))
            bridge.state.close()

    async def test_hook_events_follow_creation_order_not_uuid_order(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge.config.events_dir.mkdir(parents=True, exist_ok=True)
            first = bridge.config.events_dir / "ffffffff-ffff-4fff-8fff-ffffffffffff.json"
            second = bridge.config.events_dir / "00000000-0000-4000-8000-000000000000.json"
            first.write_text(
                json.dumps(
                    {
                        "_bridge_event_id": first.stem,
                        "hook_event_name": "PreCompact",
                    }
                ),
                encoding="utf-8",
            )
            second.write_text(
                json.dumps(
                    {
                        "_bridge_event_id": second.stem,
                        "hook_event_name": "PostCompact",
                    }
                ),
                encoding="utf-8",
            )
            os.utime(first, (100, 100))
            os.utime(second, (101, 101))
            seen: list[str] = []

            async def record(application, event_id, event, *, titles):
                del application, event_id, titles
                seen.append(event["hook_event_name"])
                return True

            bridge._handle_event = record  # type: ignore[method-assign]
            await bridge._process_events(SimpleNamespace(bot=FakeBot()), [])
            self.assertEqual(seen, ["PreCompact", "PostCompact"])
            bridge.state.close()

    async def test_context_threshold_notifies_once_per_band(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            bot = FakeBot()
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "claude": {"sessionId": "uuid-one", "status": "idle"},
            }
            self.write_status(root, 72)
            await bridge._watch_context_thresholds(
                SimpleNamespace(bot=bot), [session]
            )
            await bridge._watch_context_thresholds(
                SimpleNamespace(bot=bot), [session]
            )
            self.assertEqual(len(bot.messages), 1)
            self.write_status(root, 87)
            await bridge._watch_context_thresholds(
                SimpleNamespace(bot=bot), [session]
            )
            self.assertEqual(len(bot.messages), 2)
            bridge.state.close()

    async def test_first_observation_does_not_replay_history(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "text", "text": "Old"}]},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "idle",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.state.set_owner_chat(100)
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [])
            self.assertEqual(
                bridge.state.cursor("s-one")["byte_offset"], transcript.stat().st_size
            )
            bridge.state.close()

    async def test_send_failure_preserves_durable_delivery_for_retry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "idle",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([session])
            await bridge._baseline_session(session)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            transcript.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "text", "text": "Keep me"}]},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            with self.assertLogs("starling.bot", level="ERROR"):
                await bridge._watch_once(SimpleNamespace(bot=FakeBot(fail=True)))
            cursor = bridge.state.cursor("s-one")
            self.assertEqual(cursor["byte_offset"], 0)
            self.assertTrue(cursor["pending"])
            # The scan may advance because the unread response is now durably
            # owned by the delivery queue, independently of the response cursor.
            self.assertEqual(bridge.state.live_cursor("s-one")["byte_offset"], transcript.stat().st_size)
            queued = bridge.state.deliveries("s-one")
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["payload"]["parts"][0]["status"], "pending")
            self.assertIn("Keep me", queued[0]["payload"]["parts"][0]["text"])
            bot = FakeBot()
            bridge.session_retry_after.clear()
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("Keep me", bot.messages[0][1])
            self.assertEqual(bridge.state.deliveries("s-one"), [])
            self.assertFalse(bridge.state.cursor("s-one")["pending"])
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(len(bot.messages), 1)
            bridge.state.close()

    async def test_pending_final_answer_is_not_replayed_for_disappeared_session(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "text", "text": "Final"}]},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([])
            bridge.state.set_owner_chat(100)
            bridge.state.save_cursor(
                "s-gone",
                claude_session_id="uuid-gone",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [])
            self.assertEqual(bridge.state.cursor("s-gone")["byte_offset"], 0)
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [])
            bridge.state.close()

    async def test_local_answer_is_discarded_when_no_telegram_prompt_pending(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "idle",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.state.set_owner_chat(100)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=False,
            )
            transcript.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "text", "text": "CLI only"}]},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [])
            self.assertEqual(
                bridge.state.cursor("s-one")["byte_offset"], transcript.stat().st_size
            )
            bridge.state.close()

    async def test_changed_claude_uuid_skips_history_and_delivers_fresh_output_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174111.jsonl"
            transcript.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "text", "text": "Unread new generation"}]},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {
                    "sessionId": "uuid-new",
                    "status": "idle",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.state.set_owner_chat(100)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-old",
                transcript_path="/old/123e4567-e89b-42d3-a456-426614174000.jsonl",
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [])
            cursor = bridge.state.cursor("s-one")
            self.assertEqual(cursor["byte_offset"], transcript.stat().st_size)
            self.assertFalse(cursor["pending"])
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [])
            with transcript.open("a") as stream:
                stream.write(json.dumps({"type": "assistant", "message": {"content": "Fresh new generation"}}) + "\n")
            await bridge._watch_once(SimpleNamespace(bot=bot))
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("Fresh new generation", bot.messages[0][1])
            bridge.state.close()

    async def test_busy_to_idle_without_text_clears_pending_with_notice(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "idle",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([session])
            await bridge._baseline_session(session)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            bot = FakeBot()
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("без текстового ответа", bot.messages[0][1])
            self.assertFalse(bridge.state.cursor("s-one")["pending"])
            bridge.state.close()

    async def test_truncated_transcript_rebases_cursor(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("short\n", encoding="utf-8")
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {
                    "sessionId": "uuid-one",
                    "status": "busy",
                    "transcript": str(transcript),
                },
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge._set_live_owners([session])
            await bridge._baseline_session(session)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=1000,
                last_status="busy",
                pending=True,
            )
            await bridge._watch_once(SimpleNamespace(bot=FakeBot()))
            self.assertEqual(
                bridge.state.cursor("s-one")["byte_offset"], transcript.stat().st_size
            )
            # The cursor points beyond a replacement file. Its EOF baseline
            # consciously skips that obsolete pending turn, preventing Stop fallback.
            self.assertFalse(bridge.state.cursor("s-one")["pending"])
            bridge.state.close()

    async def test_missing_claude_registry_defers_pending_until_live_identity_returns(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")
            session = {
                "id": "s-one",
                "title": "Scratch",
                "active": True,
                "serviceState": "active",
                "claude": {},
            }
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling([session])
            bridge.state.set_owner_chat(100)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            future = (bridge.state.cursor_updated_at("s-one") or 0) + 61
            bot = FakeBot()
            with patch("starling.bot.time.time", return_value=future):
                await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(bot.messages, [])
            self.assertTrue(bridge.state.cursor("s-one")["pending"])
            session["claude"] = {"sessionId": "uuid-one", "transcript": str(transcript), "status": "busy"}
            await bridge._watch_once(SimpleNamespace(bot=bot))
            with transcript.open("a") as stream:
                stream.write(json.dumps({"type": "assistant", "message": {"content": "Recovered live answer"}}) + "\n")
            await bridge._watch_once(SimpleNamespace(bot=bot))
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("Recovered live answer", bot.messages[0][1])
            bridge.state.close()

    async def test_stop_hook_fallback_waits_then_clears_pending(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("complete\n", encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            await self.observe_before_output(bridge, transcript, "s-one", "uuid-one")
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=transcript.stat().st_size,
                last_status="busy",
                pending=True,
            )
            bot = FakeBot()
            application = SimpleNamespace(bot=bot)
            event_id = "123e4567-e89b-42d3-a456-426614174000"
            event = {
                "hook_event_name": "Stop",
                "_starling_id": "s-one",
                "session_id": "uuid-one",
                "transcript_path": str(transcript),
                "last_assistant_message": "Hook answer",
            }
            delivered = await bridge._handle_event(application, event_id, event, titles={"s-one": "Scratch"})
            self.assertFalse(delivered)
            self.assertEqual(bot.messages, [])
            self.assertTrue(bridge.state.cursor("s-one")["pending"])
            with patch("starling.bot.time.time", return_value=time.time() + 6):
                delivered = await bridge._handle_event(application, event_id, event, titles={"s-one": "Scratch"})
            self.assertTrue(delivered)
            self.assertEqual(bot.messages, [(100, "Scratch · Claude\n\nHook answer")])
            cursor = bridge.state.cursor("s-one")
            self.assertFalse(cursor["pending"])
            self.assertEqual(cursor["byte_offset"], transcript.stat().st_size)
            bridge.state.close()

    async def test_empty_stop_message_falls_back_to_transcript(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            await self.observe_before_output(bridge, transcript, "s-one", "uuid-one")
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            transcript.write_text(
                json.dumps(
                    {
                        "type": "assistant",
                        "message": {"content": [{"type": "text", "text": "From log"}]},
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            bot = FakeBot()
            await bridge._handle_event(
                SimpleNamespace(bot=bot),
                "123e4567-e89b-42d3-a456-426614174001",
                {
                    "hook_event_name": "Stop",
                    "_starling_id": "s-one",
                    "session_id": "uuid-one",
                    "transcript_path": str(transcript),
                    "last_assistant_message": "",
                },
                titles={"s-one": "Scratch"},
            )
            self.assertEqual(bot.messages, [(100, "Scratch · Claude\n\nFrom log")])
            cursor = bridge.state.cursor("s-one")
            self.assertFalse(cursor["pending"])
            self.assertEqual(cursor["byte_offset"], transcript.stat().st_size)
            bridge.state.close()

    async def test_early_empty_stop_keeps_pending_for_transcript_watcher(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            await self.observe_before_output(bridge, transcript, "s-one", "uuid-one")
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid-one",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            bot = FakeBot()
            delivered = await bridge._handle_event(
                SimpleNamespace(bot=bot),
                "123e4567-e89b-42d3-a456-426614174002",
                {
                    "hook_event_name": "Stop",
                    "_starling_id": "s-one",
                    "session_id": "uuid-one",
                    "transcript_path": str(transcript),
                    "last_assistant_message": "",
                },
                titles={"s-one": "Scratch"},
            )
            self.assertFalse(delivered)
            self.assertEqual(bot.messages, [])
            self.assertTrue(bridge.state.cursor("s-one")["pending"])
            bridge.state.close()


class TuiGateWatcherTests(unittest.IsolatedAsyncioTestCase):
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

    async def test_unknown_modal_sends_one_card(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])

            class FakeInspect:
                async def inspect(self, session_id: str) -> dict:
                    return {
                        "id": session_id,
                        "title": "Scratch",
                        "tui": {"class": "unknown-modal", "hint": "numbered-choice"},
                    }

            bridge.starling = FakeInspect()
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            sessions = [{"id": "s-one", "title": "Scratch"}]
            await bridge._watch_tui_gates(app, sessions)
            await bridge._watch_tui_gates(app, sessions)
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("без хука", bot.messages[0][1])
            bridge.state.close()

    async def test_resume_modal_sends_single_use_semantic_buttons(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])

            class FakeResume:
                def __init__(self) -> None:
                    self.choices: list[tuple[str, str]] = []

                async def inspect(self, session_id: str) -> dict:
                    return {
                        "id": session_id,
                        "title": "family-tree",
                        "tui": {"class": "resume-choice", "hint": "long-session"},
                    }

                async def resume_choice(self, session_id: str, choice: str) -> None:
                    self.choices.append((session_id, choice))

            fake = FakeResume()
            bridge.starling = fake
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            sessions = [{"id": "s-one", "title": "family-tree"}]
            await bridge._watch_tui_gates(app, sessions)
            await bridge._watch_tui_gates(app, sessions)
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("старая большая сессия", bot.messages[0][1])
            keyboard = bot.reply_markups[0]
            labels = [row[0].text for row in keyboard.inline_keyboard]
            self.assertEqual(labels, ["Продолжить полностью", "Из summary", "Отмена"])

            callback = keyboard.inline_keyboard[0][0].callback_data
            action = bridge.state.consume_action(callback.removeprefix("action:"))
            self.assertIsNotNone(action)

            class Message:
                def __init__(self) -> None:
                    self.replies: list[str] = []

                async def reply_text(self, value: str, **kwargs) -> None:
                    del kwargs
                    self.replies.append(value)

            message = Message()
            await bridge._run_action(
                SimpleNamespace(effective_message=message), action[0], action[1]
            )
            self.assertEqual(fake.choices, [("s-one", "full")])
            self.assertEqual(message.replies, ["Продолжаю полную сессию как есть."])
            # The group was consumed atomically; a second button cannot issue
            # another key sequence for the same modal.
            second = keyboard.inline_keyboard[1][0].callback_data
            self.assertIsNone(
                bridge.state.consume_action(second.removeprefix("action:"))
            )
            bridge.state.close()

    async def test_idle_resume_modal_offers_resume_and_new_conversation(self) -> None:
        # Claude Code >= 2.1.330 asks "Resume this conversation?" on the first
        # input after the prompt cache expired; the bridge saw only "ready".
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            detail = ("This conversation has been inactive for 7h 12m and is 183.1k tokens long. "
                      "Resuming it will use about 34% of your 5-hour usage limit.")

            class FakeIdle:
                def __init__(self) -> None:
                    self.choices: list[tuple[str, str]] = []

                async def inspect(self, session_id: str) -> dict:
                    return {"id": session_id, "title": "sample-project",
                            "tui": {"class": "resume-choice", "hint": "idle",
                                    "options": ["resume", "new"], "detail": detail}}

                async def resume_choice(self, session_id: str, choice: str) -> None:
                    self.choices.append((session_id, choice))

            fake = FakeIdle()
            bridge.starling = fake
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            await bridge._watch_tui_gates(app, [{"id": "s-one", "title": "sample-project"}])
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("34%", bot.messages[0][1])
            keyboard = bot.reply_markups[0]
            labels = [row[0].text for row in keyboard.inline_keyboard]
            self.assertEqual(labels, ["Продолжить", "Новая беседа", "Отмена"])
            action = bridge.state.consume_action(
                keyboard.inline_keyboard[0][0].callback_data.removeprefix("action:"))

            class Message:
                def __init__(self) -> None:
                    self.replies: list[str] = []

                async def reply_text(self, value: str, **kwargs) -> None:
                    self.replies.append(value)

            message = Message()
            await bridge._run_action(SimpleNamespace(effective_message=message), action[0], action[1])
            self.assertEqual(fake.choices, [("s-one", "resume")])
            self.assertIn("отправлено", message.replies[0])
            bridge.state.close()

    async def test_footer_focus_card_returns_focus_only_on_the_owners_button(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])

            class FakeFocus:
                def __init__(self) -> None:
                    self.focused: list[str] = []

                async def inspect(self, session_id: str) -> dict:
                    return {"id": session_id, "title": "demo-project",
                            "tui": {"class": "tasks-focus", "hint": "list"}}

                async def focus_composer(self, session_id: str) -> None:
                    self.focused.append(session_id)

            fake = FakeFocus()
            bridge.starling = fake
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            # 27.11: the card is for a message that waits while someone keeps
            # pressing keys at the terminal; nothing waiting means no card.
            await bridge._watch_tui_gates(app, [{"id": "s-one", "title": "demo-project"}])
            self.assertEqual(bot.messages, [])
            bridge.state.enqueue_attachment_text("s-one", "ждёт", telegram_message_id=7)
            bridge.state._db.execute("UPDATE attachment_queue SET created_at=?", (time.time() - 400,))
            bridge._terminal_idle_seconds = AsyncMock(return_value=3.0)
            bridge._schedule_attachment_queue = Mock()
            bridge.tui_gate_requested.add("s-one")
            await bridge._watch_tui_gates(app, [{"id": "s-one", "title": "demo-project"}])
            await bridge._watch_tui_gates(app, [{"id": "s-one", "title": "demo-project"}])
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("списке фоновых задач", bot.messages[0][1])
            self.assertEqual(fake.focused, [])  # someone is at the terminal
            button = bot.reply_markups[0].inline_keyboard[0][0]
            self.assertEqual(button.text, "Вернуть курсор в поле ввода")
            action = bridge.state.consume_action(button.callback_data.removeprefix("action:"))

            class Message:
                def __init__(self) -> None:
                    self.replies: list[str] = []

                async def reply_text(self, value: str, **kwargs) -> None:
                    self.replies.append(value)

            message = Message()
            await bridge._run_action(SimpleNamespace(effective_message=message), action[0], action[1])
            self.assertEqual(fake.focused, ["s-one"])
            self.assertIn("Курсор в поле ввода", message.replies[0])
            bridge.state.close()

    async def test_model_switch_modal_sends_yes_first_and_executes_exact_target(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")

            class FakeModelSwitch:
                def __init__(self) -> None:
                    self.choices: list[tuple[str, str, str]] = []

                async def inspect(self, session_id: str) -> dict:
                    return {
                        "id": session_id,
                        "title": "nlpmil",
                        "claude": {
                            "sessionId": "123e4567-e89b-42d3-a456-426614174000",
                            "transcript": str(transcript),
                        },
                        "tui": {
                            "class": "model-switch-choice",
                            "hint": "history-reread",
                            "target": "Opus 5",
                            "selected": 1,
                        },
                    }

                async def model_switch_choice(
                    self, session_id: str, choice: str, target: str
                ) -> None:
                    self.choices.append((session_id, choice, target))

            fake = FakeModelSwitch()
            bridge.starling = fake
            bridge._verify_model_snapshot = AsyncMock(return_value=True)
            bot = FakeBot()
            app = SimpleNamespace(bot=bot)
            sessions = [{"id": "s-one", "title": "nlpmil"}]
            await bridge._watch_tui_gates(app, sessions)
            await bridge._watch_tui_gates(app, sessions)
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("Opus 5", bot.messages[0][1])
            old_callback = bot.reply_markups[0].inline_keyboard[0][0].callback_data
            later = time.time() + 301
            with patch("starling.bot.time.time", return_value=later):
                await bridge._watch_tui_gates(app, sessions)
            self.assertEqual(len(bot.messages), 2, "expired card must be refreshed")
            self.assertIsNone(
                bridge.state.consume_action(old_callback.removeprefix("action:")),
                "a refreshed card must invalidate the older keyboard",
            )
            keyboard = bot.reply_markups[-1]
            labels = [row[0].text for row in keyboard.inline_keyboard]
            self.assertEqual(
                labels,
                ["Да, переключить на Opus 5", "Нет, оставить прежнюю"],
            )

            callback = keyboard.inline_keyboard[0][0].callback_data
            action = bridge.state.consume_action(callback.removeprefix("action:"))
            self.assertIsNotNone(action)
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/model</command-name>'
                '<command-args>Opus 5</command-args>"}}\n'
                '{"type":"user","message":{"content":"'
                '<local-command-stdout>Set model to Opus 5</local-command-stdout>'
                '"}}\n',
                encoding="utf-8",
            )

            class Message:
                def __init__(self) -> None:
                    self.replies: list[str] = []

                async def reply_text(self, value: str, **kwargs) -> None:
                    del kwargs
                    self.replies.append(value)

            message = Message()
            await bridge._run_action(
                SimpleNamespace(effective_message=message), action[0], action[1]
            )
            self.assertEqual(fake.choices, [("s-one", "yes", "Opus 5")])
            self.assertEqual(message.replies, ["✅ Set model to Opus 5"])
            second = keyboard.inline_keyboard[1][0].callback_data
            self.assertIsNone(
                bridge.state.consume_action(second.removeprefix("action:"))
            )
            bridge.state.close()

    async def test_model_switch_stale_yes_reconciles_exact_completed_command(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text("", encoding="utf-8")

            class AlreadyCompleted:
                def __init__(self) -> None:
                    self.completed = False

                async def inspect(self, session_id: str) -> dict:
                    tui = (
                        {"class": "ready", "hint": "composer"}
                        if self.completed
                        else {
                            "class": "model-switch-choice",
                            "hint": "history-reread",
                            "target": "Opus 5",
                            "selected": 1,
                        }
                    )
                    return {
                        "id": session_id,
                        "title": "nlpmil",
                        "claude": {
                            "sessionId": "123e4567-e89b-42d3-a456-426614174000",
                            "transcript": str(transcript),
                        },
                        "tui": tui,
                    }

                async def model_switch_choice(
                    self, session_id: str, choice: str, target: str
                ) -> None:
                    del session_id, choice, target
                    self.completed = True
                    raise StarlingError("the exact confirmation dialog is not visible")

            bridge.starling = AlreadyCompleted()
            bridge._verify_model_snapshot = AsyncMock(return_value=None)
            bot = FakeBot()
            await bridge._watch_tui_gates(
                SimpleNamespace(bot=bot), [{"id": "s-one", "title": "nlpmil"}]
            )
            keyboard = bot.reply_markups[-1]
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/model</command-name>'
                '<command-args>opus</command-args>"}}\n'
                '{"type":"user","message":{"content":"'
                '<local-command-stdout>Set model to Opus 5</local-command-stdout>'
                '"}}\n',
                encoding="utf-8",
            )
            callback = keyboard.inline_keyboard[0][0].callback_data
            action = bridge.state.consume_action(callback.removeprefix("action:"))
            self.assertIsNotNone(action)

            class Message:
                def __init__(self) -> None:
                    self.replies: list[str] = []

                async def reply_text(self, value: str, **kwargs) -> None:
                    del kwargs
                    self.replies.append(value)

            message = Message()
            await bridge._run_action(
                SimpleNamespace(effective_message=message), action[0], action[1]
            )
            self.assertEqual(
                message.replies, ["✅ Модель уже переключена на Opus 5."]
            )
            bridge.state.close()

    async def test_stale_model_card_refuses_if_a_new_target_modal_is_visible(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            transcript = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text(
                '{"type":"user","message":{"content":"'
                '<command-name>/model</command-name>'
                '<command-args>opus</command-args>"}}\n'
                '{"type":"user","message":{"content":"'
                '<local-command-stdout>Set model to Opus 5</local-command-stdout>'
                '"}}\n',
                encoding="utf-8",
            )

            class ChangedTarget:
                async def model_switch_choice(
                    self, session_id: str, choice: str, target: str
                ) -> None:
                    del session_id, choice, target
                    raise StarlingError("the exact confirmation dialog is not visible")

                async def inspect(self, session_id: str) -> dict:
                    return {
                        "id": session_id,
                        "tui": {
                            "class": "model-switch-choice",
                            "hint": "history-reread",
                            "target": "Sonnet 5",
                            "selected": 1,
                        },
                    }

            bridge.starling = ChangedTarget()
            bridge._verify_model_snapshot = AsyncMock(return_value=None)

            class Message:
                def __init__(self) -> None:
                    self.replies: list[str] = []

                async def reply_text(self, value: str, **kwargs) -> None:
                    del kwargs
                    self.replies.append(value)

            message = Message()
            await bridge._run_action(
                SimpleNamespace(effective_message=message),
                "model_switch_choice",
                {
                    "session_id": "s-one",
                    "choice": "yes",
                    "expected_target": "Opus 5",
                    "requested_value": "Opus 5",
                    "requested_exact": False,
                    "transcript": str(transcript),
                    "transcript_offset": 0,
                },
            )
            self.assertEqual(len(message.replies), 1)
            self.assertIn("новый диалог смены модели на Sonnet 5", message.replies[0])
            self.assertNotIn("уже переключена", message.replies[0])
            bridge.state.close()

    async def test_paste_chip_does_not_send_an_unknown_card(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])

            class FakeInspect:
                async def inspect(self, session_id: str) -> dict:
                    return {
                        "id": session_id,
                        "title": "Scratch",
                        "tui": {"class": "paste-chip", "hint": "paste-chip"},
                    }

            bridge.starling = FakeInspect()
            bot = FakeBot()
            await bridge._watch_tui_gates(
                SimpleNamespace(bot=bot), [{"id": "s-one", "title": "Scratch"}]
            )
            self.assertEqual(bot.messages, [])
            bridge.state.close()

    async def test_human_trust_does_not_auto_accept(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])

            class FakeInspect:
                def __init__(self) -> None:
                    self.keys: list[tuple[str, str]] = []

                async def inspect(self, session_id: str) -> dict:
                    return {
                        "id": session_id,
                        "title": "human session",
                        "tui": {"class": "trust", "hint": "workspace-trust"},
                    }

                async def key(self, session_id: str, key: str) -> None:
                    self.keys.append((session_id, key))

            fake = FakeInspect()
            bridge.starling = fake
            bot = FakeBot()
            await bridge._watch_tui_gates(SimpleNamespace(bot=bot), [{"id": "s-one"}])
            self.assertEqual(fake.keys, [])
            self.assertEqual(len(bot.messages), 1)
            self.assertIn("trust", bot.messages[0][1])
            bridge.state.close()

    async def test_hook_wait_does_not_send_an_unknown_card(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_owner_chat(100)
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            bridge.state.set_pending_question(
                {
                    "event_id": "123e4567-e89b-42d3-a456-426614174099",
                    "session_id": "s-one",
                    "title": "Scratch",
                    "questions": [],
                    "index": 0,
                    "answers": {},
                    "expires_at": time.time() + 60,
                }
            )

            class FakeInspect:
                async def inspect(self, session_id: str) -> dict:
                    raise AssertionError(f"inspect should be skipped for {session_id}")

            bridge.starling = FakeInspect()
            bot = FakeBot()
            await bridge._watch_tui_gates(
                SimpleNamespace(bot=bot), [{"id": "s-one", "title": "Scratch"}]
            )
            self.assertEqual(bot.messages, [])
            bridge.state.close()


if __name__ == "__main__":
    unittest.main()
