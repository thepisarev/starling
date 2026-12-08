from __future__ import annotations

import asyncio
import json
import time
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from starling.bot import Bridge
from starling.config import Config
from starling.starling import StarlingError
from test_attachment_queue import FakeBot


class FakeMessage:
    def __init__(self) -> None:
        self.replies: list[str] = []
        self.reply_markups: list[object | None] = []
        self.reply_to_message = None

    async def reply_text(self, text: str, **kwargs):
        self.replies.append(text)
        self.reply_markups.append(kwargs.get("reply_markup"))
        return SimpleNamespace(message_id=len(self.replies))


class FailingStarling:
    def __init__(self, transcript: Path, *, status: str = "idle") -> None:
        self.transcript = transcript
        self.status = status
        self.send_count = 0

    async def inspect(self, session_id: str):
        return {
            "id": session_id,
            "title": "Scratch",
            "active": True,
            "claude": {
                "sessionId": "uuid",
                "status": self.status,
                "transcript": str(self.transcript),
            },
        }

    async def send(
        self, session_id: str, text: str, *, delivery_id: str | None = None
    ) -> None:
        del delivery_id
        self.send_count += 1
        raise StarlingError("tmux failed")

    async def capture(self, session_id: str, lines: int = 80) -> str:
        del session_id, lines
        return "❯"


class CountingStarling(FailingStarling):
    def __init__(self, transcript: Path, *, status: str = "idle") -> None:
        super().__init__(transcript, status=status)
        self.send_count = 0

    async def send(
        self, session_id: str, text: str, *, delivery_id: str | None = None
    ) -> None:
        del delivery_id
        self.send_count += 1


class InterruptStarling:
    def __init__(self) -> None:
        self.interrupted: list[str] = []

    async def interrupt(self, session_id: str) -> None:
        self.interrupted.append(session_id)


class KeyStarling:
    def __init__(self) -> None:
        self.keys: list[tuple[str, str]] = []

    async def inspect(self, session_id: str):
        return {"id": session_id, "active": True, "title": "Exact session"}

    async def key(self, session_id: str, key: str) -> None:
        self.keys.append((session_id, key))


class SessionStarling:
    def __init__(self, sessions: list[dict[str, object]]) -> None:
        self.sessions = sessions
        self.list_count = 0

    async def list_sessions(self, active_only: bool = False):
        self.list_count += 1
        if active_only:
            return [item for item in self.sessions if item.get("active")]
        return self.sessions

    async def inspect(self, session_id: str):
        return next(item for item in self.sessions if item.get("id") == session_id)


class StartingStarling:
    async def new_session(
        self, project: str, title: str, *, resume_uuid: str | None = None
    ):
        del project, title, resume_uuid
        return {"id": "s-not-ready"}


class RerouteStarling(SessionStarling):
    def __init__(self, sessions: list[dict[str, object]]) -> None:
        super().__init__(sessions)
        self.sent: list[tuple[str, str]] = []

    async def send(
        self, session_id: str, text: str, *, delivery_id: str | None = None
    ) -> None:
        del delivery_id
        self.sent.append((session_id, text))


class RoutingTests(unittest.IsolatedAsyncioTestCase):
    async def drain(self, bridge, session_id):
        # Intake persists immediately; exercise the separate delivery phase.
        await asyncio.gather(*bridge.receipt_tasks)
        await bridge._deliver_attachments(session_id, now=time.time(), force=True)

    @staticmethod
    def config(root: Path) -> Config:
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
            workspaces_dir=root / "workspaces",
            claude_projects_dir=root / "claude-projects",
            status_dir=root / "status",
        )

    async def test_confirmed_stopped_selection_moves_to_the_recent_live_session(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bridge.state.set_active_session("s-older")
            bridge.state.set_active_session("s-dead")
            bridge.starling = SessionStarling(
                [
                    {"id": "s-newest", "title": "Newest", "active": True},
                    {"id": "s-older", "title": "Older", "active": True},
                    {"id": "s-dead", "title": "Dead", "active": False},
                ]
            )

            self.assertEqual(await bridge._live_target(), "s-older")
            self.assertEqual(bridge.state.active_session(), "s-older")
            bridge.state.close()

    async def test_live_target_reuses_fresh_watcher_cache(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            starling = SessionStarling(
                [{"id": "s-live", "title": "Live", "active": True}]
            )
            bridge.starling = starling

            self.assertEqual(await bridge._live_target(), "s-live")
            self.assertEqual(await bridge._live_target(), "s-live")
            self.assertEqual(starling.list_count, 1)
            bridge.state.close()

    async def test_resume_without_selected_session_shows_projects_with_history(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = self.config(root)
            workdir = config.workspaces_dir / "sample-app"
            workdir.mkdir(parents=True)
            encoded = config.claude_projects_dir / str(workdir.resolve()).replace("/", "-")
            encoded.mkdir(parents=True)
            transcript = encoded / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            transcript.write_text(
                json.dumps({"type": "user", "message": {"content": "Fix billing"}})
                + "\n",
                encoding="utf-8",
            )
            bridge = Bridge(config)
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)

            await bridge._show_resume_projects(update)

            self.assertIn("sample-app", message.replies[-1])
            self.assertIn("Fix billing", message.replies[-1])
            self.assertIsNotNone(message.reply_markups[-1])
            bridge.state.close()

    async def test_resume_by_human_title_selects_a_live_session(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = self.config(root)
            workdir = config.workspaces_dir / "sample-app"
            workdir.mkdir(parents=True)
            session = {
                "id": "s-olga",
                "title": "olga",
                "active": True,
                "workdir": str(workdir),
                "project": "sample-app",
                "claude": {},
            }
            bridge = Bridge(config)
            bridge.starling = SessionStarling([session])
            message = FakeMessage()
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=1, type="private"),
                effective_message=message,
            )

            await bridge.resume(update, SimpleNamespace(args=["olga"]))

            self.assertEqual(bridge.state.active_session(), "s-olga")
            self.assertIn("Подключено к живой сессии: olga", message.replies[-1])
            bridge.state.close()

    async def test_resume_history_selects_live_transcript_instead_of_cloning_it(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = self.config(root)
            workdir = config.workspaces_dir / "sample-app"
            workdir.mkdir(parents=True)
            encoded = config.claude_projects_dir / str(workdir.resolve()).replace("/", "-")
            encoded.mkdir(parents=True)
            claude_uuid = "123e4567-e89b-42d3-a456-426614174000"
            transcript = encoded / f"{claude_uuid}.jsonl"
            transcript.write_text(
                json.dumps({"type": "user", "message": {"content": "Continue"}})
                + "\n",
                encoding="utf-8",
            )
            bridge = Bridge(config)
            bridge.starling = SessionStarling(
                [
                    {
                        "id": "s-olga",
                        "title": "olga",
                        "active": True,
                        "workdir": str(workdir),
                        "claude": {
                            "sessionId": claude_uuid,
                            "transcript": str(transcript),
                        },
                    }
                ]
            )
            message = FakeMessage()

            await bridge._show_resume_history(
                SimpleNamespace(effective_message=message), "sample-app", [workdir]
            )

            keyboard = message.reply_markups[-1]
            callback_data = keyboard.inline_keyboard[0][0].callback_data
            action = bridge.state.consume_action(callback_data.removeprefix("action:"))
            self.assertIsNotNone(action)
            self.assertEqual(action[0], "select_session")
            self.assertEqual(action[1]["session_id"], "s-olga")
            bridge.state.close()

    async def test_resume_catalog_includes_existing_project_worktrees(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            config = self.config(root)
            main = config.workspaces_dir / "sample-app"
            worktree = root / "worktrees" / "sample-app" / "s-feature"
            main.mkdir(parents=True)
            worktree.mkdir(parents=True)
            main_uuid = "123e4567-e89b-42d3-a456-426614174000"
            worktree_uuid = "223e4567-e89b-42d3-a456-426614174000"
            for source, session_uuid, prompt in (
                (main, main_uuid, "Main dialogue"),
                (worktree, worktree_uuid, "Worktree dialogue"),
            ):
                encoded = config.claude_projects_dir / str(source.resolve()).replace(
                    "/", "-"
                )
                encoded.mkdir(parents=True)
                (encoded / f"{session_uuid}.jsonl").write_text(
                    json.dumps({"type": "user", "message": {"content": prompt}})
                    + "\n",
                    encoding="utf-8",
                )
            bridge = Bridge(config)
            bridge.starling = SessionStarling([])
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)

            await bridge._show_resume_history(update, "sample-app")

            self.assertIn("Main dialogue", message.replies[-1])
            self.assertIn("Worktree dialogue", message.replies[-1])
            keyboard = message.reply_markups[-1]
            actions = [
                bridge.state.consume_action(
                    button.callback_data.removeprefix("action:")
                )
                for row in keyboard.inline_keyboard[:-1]
                for button in row
            ]
            self.assertEqual(
                {str(action[1]["path"]) for action in actions if action},
                {str(main.resolve()), str(worktree.resolve())},
            )
            bridge.state.close()

    async def test_failed_start_does_not_replace_the_live_recipient(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = StartingStarling()
            bridge.state.set_active_session("s-existing")

            async def not_ready(session_id: str):
                del session_id
                raise StarlingError("not ready")

            bridge._inspect_ready = not_ready  # type: ignore[method-assign]
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)

            workspace = bridge.config.workspaces_dir
            workspace.mkdir()
            await bridge._start_path(update, workspace, "project")

            self.assertEqual(bridge.state.active_session(), "s-existing")
            self.assertIn("Не удалось запустить", message.replies[-1])
            bridge.state.close()

    async def test_session_dying_before_send_never_reroutes_to_live_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "live.jsonl"
            transcript.write_text("", encoding="utf-8")
            sessions = [
                {"id": "s-dead", "title": "Dead", "active": False},
                {
                    "id": "s-live",
                    "title": "Live",
                    "active": True,
                    "claude": {
                        "sessionId": "uuid-live",
                        "status": "idle",
                        "transcript": str(transcript),
                    },
                },
            ]
            bridge = Bridge(self.config(root))
            starling = RerouteStarling(sessions)
            bridge.starling = starling
            bridge.state.set_active_session("s-dead")
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)

            await bridge._route_prompt(update, "s-dead", "continue")

            self.assertEqual(starling.sent, [])
            self.assertEqual(bridge.state.active_session(), "s-dead")
            await self.drain(bridge, "s-dead")
            self.assertTrue(bridge.state.has_pending_attachments("s-dead"))
            self.assertEqual(bridge.state.attachment_items()[0]["caption"], "continue")
            bridge.state.close()

    def test_bridge_registers_only_session_commands(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            application = bridge.build_application()
            commands = {
                command
                for handlers in application.handlers.values()
                for handler in handlers
                for command in getattr(handler, "commands", frozenset())
            }
            self.assertTrue({"sessions", "resume", "projects"}.issubset(commands))
            self.assertTrue({"tasks", "task", "result", "taskwatch"}.isdisjoint(commands))
            bridge.state.close()

    def test_prompt_delivery_id_is_stable_per_telegram_message(self) -> None:
        message = SimpleNamespace(message_id=41)
        update = SimpleNamespace(
            update_id=77,
            effective_chat=SimpleNamespace(id=100),
            effective_message=message,
        )
        first = Bridge._prompt_delivery_id(update, "s-one")
        self.assertEqual(first, Bridge._prompt_delivery_id(update, "s-one"))
        self.assertRegex(first, r"^[0-9a-f]{64}$")
        other = SimpleNamespace(
            update_id=78,
            effective_chat=SimpleNamespace(id=100),
            effective_message=SimpleNamespace(message_id=42),
        )
        self.assertNotEqual(first, Bridge._prompt_delivery_id(other, "s-one"))

    async def test_tui_key_action_is_bound_to_exact_session_and_whitelist(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            starling = KeyStarling()
            bridge.starling = starling
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)

            sent = await bridge._run_action(
                update, "tui_key", {"session_id": "s-one", "key": "Enter"}
            )
            self.assertTrue(sent)
            self.assertEqual(starling.keys, [("s-one", "Enter")])

            refused = await bridge._run_action(
                update, "tui_key", {"session_id": "s-one", "key": "C-c"}
            )
            self.assertFalse(refused)
            self.assertEqual(starling.keys, [("s-one", "Enter")])
            bridge.state.close()

    async def test_unknown_starling_send_rolls_back_cursor_and_retains_uncertain_input(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "session.jsonl"
            transcript.write_text("baseline\n", encoding="utf-8")
            bridge = Bridge(self.config(root))
            bridge.starling = FailingStarling(transcript)
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid",
                transcript_path=str(transcript),
                byte_offset=transcript.stat().st_size,
                last_status="idle",
                pending=False,
            )
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)
            await bridge._route_prompt(update, "s-one", "hello")
            await self.drain(bridge, "s-one")
            self.assertFalse(bridge.state.cursor("s-one")["pending"])
            item = bridge.state.attachment_items()[0]
            self.assertEqual(item["status"], "uncertain")
            self.assertEqual(item["caption"], "hello")
            self.assertIn("tmux failed", item["last_error"])
            await self.drain(bridge, "s-one")
            self.assertEqual(bridge.starling.send_count, 1)
            bridge.state.close()

    async def test_second_prompt_is_queued_while_one_is_pending(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "session.jsonl"
            transcript.write_text("", encoding="utf-8")
            bridge = Bridge(self.config(root))
            starling = CountingStarling(transcript)
            bridge.starling = starling
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid",
                transcript_path=str(transcript),
                byte_offset=0,
                last_status="busy",
                pending=True,
            )
            bot = FakeBot()
            bridge._schedule_attachment_queue = lambda *args, **kwargs: None
            message = FakeMessage()
            message.message_id = 1
            message.get_bot = lambda: bot
            await bridge._route_prompt(
                SimpleNamespace(effective_message=message, effective_chat=SimpleNamespace(id=100)), "s-one", "second"
            )
            await self.drain(bridge, "s-one")
            self.assertEqual(starling.send_count, 1)
            self.assertTrue(bridge.state.cursor("s-one")["pending"])
            self.assertTrue(bot.messages[0].text.startswith("👀 → "))
            self.assertEqual(bridge.state.attachment_items()[0]["status"], "delivered")
            await bridge._sync_delivery_signals(bot)
            self.assertTrue(bot.messages[0].text.startswith("→ "))
            self.assertEqual(len(bot.messages), 1)
            bridge.state.close()

    async def test_prompt_is_queued_when_live_registry_reports_busy(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "session.jsonl"
            transcript.write_text("", encoding="utf-8")
            bridge = Bridge(self.config(root))
            starling = CountingStarling(transcript, status="busy")
            bridge.starling = starling
            bot = FakeBot()
            bridge._schedule_attachment_queue = lambda *args, **kwargs: None
            message = FakeMessage()
            message.message_id = 1
            message.get_bot = lambda: bot

            await bridge._route_prompt(
                SimpleNamespace(effective_message=message, effective_chat=SimpleNamespace(id=100)), "s-one", "follow-up"
            )

            await self.drain(bridge, "s-one")
            self.assertEqual(starling.send_count, 1)
            self.assertTrue(bridge.state.cursor("s-one")["pending"])
            self.assertTrue(bot.messages[0].text.startswith("👀 → "))
            self.assertEqual(bridge.state.attachment_items()[0]["status"], "delivered")
            await bridge._sync_delivery_signals(bot)
            self.assertTrue(bot.messages[0].text.startswith("→ "))
            self.assertEqual(len(bot.messages), 1)
            bridge.state.close()

    async def test_prompt_is_queued_while_compaction_is_pending(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "session.jsonl"
            transcript.write_text("", encoding="utf-8")
            bridge = Bridge(self.config(root))
            starling = CountingStarling(transcript)
            bridge.starling = starling
            bridge.state.set_setting("compact_pending:s-one", str(time.time()))
            bot = FakeBot()
            bridge._schedule_attachment_queue = lambda *args, **kwargs: None
            message = FakeMessage()
            message.message_id = 1
            message.get_bot = lambda: bot
            await bridge._route_prompt(
                SimpleNamespace(effective_message=message, effective_chat=SimpleNamespace(id=100)), "s-one", "too early"
            )
            await self.drain(bridge, "s-one")
            self.assertEqual(starling.send_count, 0)
            self.assertEqual(bridge.state.attachment_items()[0]["status"], "pending")
            self.assertTrue(bot.messages[0].text.startswith("👀 → "))
            bridge.state.set_setting("compact_pending:s-one", "0")
            await self.drain(bridge, "s-one")
            self.assertEqual(starling.send_count, 1)
            self.assertEqual(bridge.state.attachment_items()[0]["status"], "delivered")
            await bridge._sync_delivery_signals(bot)
            self.assertTrue(bot.messages[0].text.startswith("→ "))
            self.assertEqual(len(bot.messages), 1)
            bridge.state.close()

    async def test_reply_routes_without_switching_active_session(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            transcript = root / "session.jsonl"
            transcript.write_text("", encoding="utf-8")
            bridge = Bridge(self.config(root))
            starling = CountingStarling(transcript)
            bridge.starling = starling
            bridge.state.set_active_session("s-active")
            bridge.state.remember_route(99, "s-reply")
            message = FakeMessage()
            message.reply_to_message = SimpleNamespace(message_id=99)
            update = SimpleNamespace(effective_message=message)

            await bridge._handle_user_text(update, "reply text")

            await self.drain(bridge, "s-reply")
            self.assertEqual(starling.send_count, 1)
            self.assertEqual(bridge.state.active_session(), "s-active")
            self.assertTrue(bridge.state.cursor("s-reply")["pending"])
            bridge.state.close()

    async def test_interrupt_atomically_clears_pending(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            starling = InterruptStarling()
            bridge.starling = starling
            bridge.state.set_active_session("s-one")
            bridge.state.save_cursor(
                "s-one",
                claude_session_id="uuid",
                transcript_path="/tmp/session.jsonl",
                byte_offset=10,
                last_status="busy",
                pending=True,
            )
            message = FakeMessage()
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(type="private", id=1),
                effective_message=message,
            )
            await bridge.interrupt(update, SimpleNamespace())
            await asyncio.gather(*bridge.control_tasks)
            self.assertEqual(starling.interrupted, ["s-one"])
            cursor = bridge.state.cursor("s-one")
            self.assertFalse(cursor["pending"])
            self.assertEqual(cursor["last_status"], "interrupted")
            bridge.state.close()

    async def test_attachment_without_recipient_is_kept_while_question_waits(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bridge.state.set_pending_question(
                {
                    "event_id": "event-one",
                    "session_id": "s-one",
                    "expires_at": 9999999999,
                }
            )
            message = FakeMessage()
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(type="private", id=1),
                effective_message=message,
            )
            message.document = SimpleNamespace(file_id="file", file_name="note.txt", file_size=4)
            await bridge.attachment(update, SimpleNamespace())
            self.assertIn("ждёт ответа", message.replies[-1])
            self.assertIn("сохранён в /queue", message.replies[-1])
            kept = bridge.state.attachment_items(session_id="")
            self.assertEqual([(row["status"], row["file_id"]) for row in kept], [("pending", "file")])
            bridge.state.close()


if __name__ == "__main__":
    unittest.main()
