from __future__ import annotations

import tempfile
import time
import unittest
import json
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import AsyncMock, Mock, patch
from pathlib import Path

from bridge_paths import bridge_script
from types import SimpleNamespace

from starling.bot import Bridge
from starling.config import Config
from starling.events import write_decision


class FakeMessage:
    def __init__(self) -> None:
        self.replies: list[tuple[str, object | None]] = []
        self.voice = None
        self.chat = FakeChat()
        self.reply_to_message = None

    async def reply_text(self, text: str, reply_markup=None):
        self.replies.append((text, reply_markup))
        return SimpleNamespace(message_id=len(self.replies))


class FakeChat:
    async def send_action(self, action: str) -> None:
        del action


class FakeTelegramFile:
    async def download_to_drive(self, custom_path: Path) -> None:
        custom_path.write_bytes(b"voice")


class FakeTelegramBot:
    async def send_message(self, **kwargs):
        return SimpleNamespace(message_id=1000)

    async def get_file(self, file_id: str) -> FakeTelegramFile:
        del file_id
        return FakeTelegramFile()


class FakeWhisper:
    async def transcribe(self, path: Path) -> str:
        self.path = path
        return "Voice answer"


class QuestionTests(unittest.IsolatedAsyncioTestCase):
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
        )

    async def test_cancel_uses_reply_and_requires_question_choice(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            self.addCleanup(bridge.state.close)
            first = {"event_id": "q-a", "session_id": "s-a", "kind": "ask_user_question",
                     "index": 0, "expires_at": time.time() + 300}
            second = {**first, "event_id": "q-b", "session_id": "s-b"}
            bridge.state.set_pending_question(first)
            bridge.state.set_pending_question(second, activate=False)
            bridge._remember_question_route(10, second)
            bridge.state.remember_route(11, "s-b")
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message,
                                     effective_user=SimpleNamespace(id=1),
                                     effective_chat=SimpleNamespace(id=1, type="private"))
            bridge._finish_question = AsyncMock()
            for reply_id in (10, 11):
                message.reply_to_message = SimpleNamespace(message_id=reply_id)
                await bridge.cancel(update, None)
                self.assertEqual(bridge._finish_question.await_args.args[1]["event_id"], "q-b")
                self.assertFalse(bridge._finish_question.await_args.kwargs["allow"])
            bridge._finish_question.reset_mock()
            # No reply and an unknown reply must never cancel the active A.
            for reply_id in (None, 999):
                message.reply_to_message = None if reply_id is None else SimpleNamespace(message_id=reply_id)
                await bridge.cancel(update, None)
                bridge._finish_question.assert_not_awaited()
                self.assertIn("Reply" if reply_id is None else "Нет ожидающего", message.replies[-1][0])
            # A session reply cannot pick arbitrarily between two of its questions.
            bridge.state.set_pending_question({**second, "event_id": "q-c"}, activate=False)
            message.reply_to_message = SimpleNamespace(message_id=11)
            await bridge.cancel(update, None)
            bridge._finish_question.assert_not_awaited()
            self.assertIn("Какой вопрос", message.replies[-1][0])
            # A stale question card must not be treated as a generic session reply.
            bridge.state.clear_pending_question("q-b")
            message.reply_to_message = SimpleNamespace(message_id=10)
            await bridge.cancel(update, None)
            bridge._finish_question.assert_not_awaited()

    async def test_cancel_single_inactive_elicitation(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            self.addCleanup(bridge.state.close)
            payload = {"event_id": "q-mcp", "session_id": "s-b", "kind": "elicitation",
                       "expires_at": time.time() + 300}
            bridge.state.set_pending_question(payload, activate=False)
            bridge._finish_elicitation = AsyncMock()
            update = SimpleNamespace(effective_message=FakeMessage(),
                                     effective_user=SimpleNamespace(id=1),
                                     effective_chat=SimpleNamespace(id=1, type="private"))
            await bridge.cancel(update, None)
            bridge._finish_elicitation.assert_awaited_once_with(update, payload, allow=False)

    async def test_next_question_remains_bound_to_free_text(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            payload: dict[str, object] = {
                "event_id": "123e4567-e89b-42d3-a456-426614174001",
                "session_id": "s-one",
                "questions": [
                    {"question": "First?", "options": [{"label": "A"}]},
                    {"question": "Second?", "options": [{"label": "B"}]},
                ],
                "index": 0,
                "answers": {},
                "expires_at": time.time() + 300,
            }
            bridge._question_view(payload)
            bridge.state.set_pending_question(payload)
            message = FakeMessage()
            update = SimpleNamespace(effective_message=message)

            await bridge._advance_question(update, payload, "A")

            pending = bridge.state.pending_question()
            self.assertIsNotNone(pending)
            assert pending is not None
            self.assertEqual(
                pending["event_id"], "123e4567-e89b-42d3-a456-426614174001"
            )
            self.assertEqual(pending["index"], 1)
            self.assertEqual(pending["answers"], {"First?": "A"})
            self.assertIn("Second?", message.replies[-1][0])
            bridge.state.close()

    async def test_inactive_parallel_question_does_not_steal_text_focus(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            first = {
                "event_id": "123e4567-e89b-42d3-a456-426614174002",
                "session_id": "s-one",
                "questions": [{"question": "First?"}],
                "index": 0,
                "answers": {},
                "expires_at": time.time() + 300,
            }
            second = {
                "event_id": "123e4567-e89b-42d3-a456-426614174003",
                "session_id": "s-two",
                "questions": [
                    {"question": "Second A?", "options": [{"label": "A"}]},
                    {"question": "Second B?", "options": [{"label": "B"}]},
                ],
                "index": 0,
                "answers": {},
                "expires_at": time.time() + 300,
            }
            bridge.state.set_pending_question(first)
            bridge._question_view(second)
            bridge.state.set_pending_question(second, activate=False)

            await bridge._advance_question(
                SimpleNamespace(effective_message=FakeMessage()), second, "A"
            )

            self.assertEqual(
                bridge.state.pending_question()["event_id"],
                "123e4567-e89b-42d3-a456-426614174002",
            )
            self.assertEqual(
                bridge.state.pending_question(
                    "123e4567-e89b-42d3-a456-426614174003"
                )["index"],
                1,
            )
            bridge.state.close()

    def test_hook_activation_requires_explicit_pairing(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            self.assertFalse((bridge.config.data_dir / "enabled").exists())
            bridge.activate_hooks()
            self.assertTrue((bridge.config.data_dir / "paired").is_file())
            self.assertTrue((bridge.config.data_dir / "enabled").is_file())
            bridge.state.close()

    async def test_voice_answers_pending_question_instead_of_tty(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bridge.whisper = FakeWhisper()
            event_id = "123e4567-e89b-42d3-a456-426614174010"
            bridge.state.set_pending_question(
                {
                    "event_id": event_id,
                    "session_id": "s-one",
                    "questions": [{"question": "Answer?"}],
                    "index": 0,
                    "answers": {},
                    "expires_at": time.time() + 300,
                }
            )
            message = FakeMessage()
            message.voice = SimpleNamespace(
                file_id="voice-id", duration=2, file_size=5
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(type="private", id=1),
                effective_message=message,
            )
            bot = FakeTelegramBot()
            bridge._schedule_attachment_queue = Mock()
            await bridge.voice(update, SimpleNamespace(bot=bot))
            await bridge._download_attachment(bot, bridge.state.attachment_items()[0])
            with patch("starling.bot.time.time", return_value=time.time() + 1):
                await bridge._deliver_question_inputs(bot, "s-one")
            decision = bridge.config.decisions_dir / f"{event_id}.json"
            self.assertTrue(decision.is_file())
            self.assertIn("Voice answer", decision.read_text(encoding="utf-8"))
            self.assertIsNone(bridge.state.pending_question())
            bridge.state.close()

    def test_telegram_and_tmux_decision_race_has_one_winner(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            decisions = Path(directory) / "decisions"
            event_id = "123e4567-e89b-42d3-a456-426614174010"
            with ThreadPoolExecutor(max_workers=12) as pool:
                results = list(
                    pool.map(
                        lambda index: write_decision(
                            decisions,
                            event_id,
                            "allow" if index % 2 else "deny",
                            content={"source": "tmux" if index % 2 else "telegram"},
                        ),
                        range(24),
                    )
                )
            self.assertEqual(results.count(True), 1)
            winner = json.loads((decisions / f"{event_id}.json").read_text())
            self.assertIn(winner["decision"], {"allow", "deny"})
            self.assertIn(winner["content"]["source"], {"tmux", "telegram"})

    def test_tmux_helper_answers_without_shell_interpolation(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            event_id = "123e4567-e89b-42d3-a456-426614174011"
            questions = root / "questions"
            questions.mkdir()
            (root / "decisions").mkdir()
            (root / "popups").mkdir()
            marker = root / "popups" / f"{event_id}.lock"
            marker.write_text("", encoding="utf-8")
            injected = root / "injected"
            dangerous = f"$(touch {injected}) `id` ; rm -rf /"
            (questions / f"{event_id}.json").write_text(
                json.dumps(
                    {
                        "event_id": event_id,
                        "questions": [
                            {
                                "header": dangerous,
                                "question": dangerous,
                                "options": [{"label": dangerous}],
                            }
                        ],
                        "answers": {},
                        "expires_at": time.time() + 30,
                    }
                ),
                encoding="utf-8",
            )
            helper = bridge_script("libexec/starling-question-tmux")
            env = os.environ.copy()
            env["PYTHONPATH"] = str(Path(__file__).resolve().parents[1])
            env["STARLING_TELEGRAM_DATA_DIR"] = str(root)
            result = subprocess.run(
                [sys.executable, str(helper), event_id],
                input="1\n",
                text=True,
                capture_output=True,
                env=env,
                timeout=5,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            decision = json.loads(
                (root / "decisions" / f"{event_id}.json").read_text()
            )
            self.assertEqual(
                decision["content"]["answers"][dangerous], dangerous
            )
            self.assertFalse(injected.exists())
            self.assertFalse(marker.exists())

    async def test_late_attach_retries_popup_until_client_exists(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            bridge = Bridge(self.config(Path(directory)))
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            event_id = "123e4567-e89b-42d3-a456-426614174012"
            payload = {
                "event_id": event_id,
                "session_id": "s-one",
                "questions": [{"question": "Choose?"}],
                "expires_at": time.time() + 30,
            }
            bridge.state.set_pending_question(payload)
            bridge._stage_tmux_question(payload)

            class PopupStarling:
                def __init__(self):
                    self.calls = 0

                async def show_question(self, session_id, candidate):
                    self.calls += 1
                    if self.calls == 1:
                        raise Exception("no client")
                    return session_id == "s-one" and candidate == event_id

            fake = PopupStarling()
            bridge.starling = fake
            # Production catches StarlingError; emulate the no-client return path
            # with a false response, then prove the next watcher pass retries.
            fake.show_question = AsyncMock(side_effect=[False, True])
            await bridge._ensure_question_popups()
            await bridge._ensure_question_popups()
            self.assertEqual(fake.show_question.await_count, 2)
            bridge.state.close()

    async def test_muted_question_opens_tmux_without_telegram_delivery(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.state.set_setting("muted", "1")
            bridge._set_live_owners([{"id": "s-one", "active": True}])
            event_id = "123e4567-e89b-42d3-a456-426614174013"
            event = bridge.config.events_dir / f"{event_id}.json"
            event.write_text(
                json.dumps(
                    {
                        "_bridge_event_id": event_id,
                        "_starling_id": "s-one",
                        "_created_at": time.time(),
                        "hook_event_name": "PreToolUse",
                        "tool_name": "AskUserQuestion",
                        "tool_input": {
                            "questions": [
                                {"question": "Choose?", "options": [{"label": "A"}]}
                            ]
                        },
                    }
                ),
                encoding="utf-8",
            )

            class PopupStarling:
                show_question = AsyncMock(return_value=True)

            bridge.starling = PopupStarling()
            await bridge._process_muted_question_events()
            await bridge._ensure_question_popups()
            bridge.starling.show_question.assert_awaited_once_with("s-one", event_id)
            self.assertFalse(event.exists())
            self.assertIsNotNone(bridge.state.pending_question(event_id))
            # No Telegram application/bot was supplied or called.
            bridge.state.close()


if __name__ == "__main__":
    unittest.main()
