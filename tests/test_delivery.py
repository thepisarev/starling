"""Delivery regressions: all transports are fakes; no Telegram requests are made."""
import asyncio
import json
import os
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from bridge_paths import bridge_script
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import httpx
from telegram.error import BadRequest, RetryAfter, TimedOut

from starling.bot import Bridge, _cloud_send_rich_message, split_text
from starling.config import Config
from starling.history import conversation_page
from starling.transcript import read_assistant_records
from test_flood_safety import OutgoingClock

UUID = "123e4567-e89b-42d3-a456-426614174000"
UUID_NEW = "123e4567-e89b-42d3-a456-426614174001"


def assistant(text, identity="answer"):
    return {"type": "assistant", "uuid": identity,
            "message": {"id": identity, "content": [{"type": "text", "text": text}]}}


def write_rows(path, rows):
    path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


class RecordingBot:
    def __init__(self):
        self.messages = []
        self.markups = []
        self.rich = []
        self.files = []
        self.order = []

    def record(self, text, markup=None):
        self.messages.append(text)
        self.markups.append(markup)
        self.order.append(("text", text))
        return len(self.messages) + len(self.files)

    async def _post(self, endpoint, data):
        text = data["rich_message"]["markdown"]
        self.rich.append(text)
        return {"message_id": self.record(text)}

    async def send_message(self, *, text, **kwargs):
        return SimpleNamespace(message_id=self.record(text, kwargs.get("reply_markup")))

    async def send_document(self, *, filename, **kwargs):
        self.files.append(filename)
        self.order.append(("file", filename))
        return SimpleNamespace(message_id=len(self.messages) + len(self.files))


class DeliveryTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = Config(
            telegram_bot_token="test", allowed_user_id=1, starling_bin=Path("/bin/false"),
            data_dir=self.root / "data", groq_api_key="test",
            groq_base_url="https://example.invalid", groq_model="test",
            max_voice_seconds=1200, max_voice_bytes=20 * 1024 * 1024,
            poll_seconds=1, claude_projects_dir=self.root,
            workspaces_dir=self.root / "workspace", status_dir=self.root / "status",
        )
        self.path = self.root / f"{UUID}.jsonl"
        self.bridge = self.new_bridge()
        self.addCleanup(lambda: self.bridge.state.close())
        self.bridge.state.set_owner_chat(100)
        self.bridge.state.set_active_session("s-one")
        self.bot = RecordingBot()
        self.app = SimpleNamespace(bot=self.bot)
        OutgoingClock().start(self)

    def session(self, path=None, uuid=UUID, session="s-one"):
        return {"id": session, "title": "One", "active": True,
                "claude": {"sessionId": uuid, "transcript": str(path or self.path), "status": "busy"}}

    def new_bridge(self):
        bridge = Bridge(self.config)
        bridge.starling = SimpleNamespace(list_sessions=AsyncMock(return_value=[self.session()]),
                                    inspect=AsyncMock(return_value=self.session()))
        bridge._set_live_owners([self.session()])
        return bridge

    async def asyncSetUp(self):
        self.path.write_text("", encoding="utf-8")
        await self.bridge._baseline_session(self.session())

    def baseline(self, path=None, uuid=UUID, offset=0, session="s-one"):
        path = path or self.path
        self.bridge.state.save_cursor(
            session, claude_session_id=uuid, transcript_path=str(path),
            byte_offset=offset, last_status="busy", pending=True,
        )
        self.bridge.state.save_live_cursor(
            session, claude_session_id=uuid, transcript_path=str(path), byte_offset=offset,
        )

    async def flush(self, path=None, uuid=UUID):
        self.bridge._set_live_owners([self.session(path, uuid)])
        return await self.bridge._flush_live(
            self.app, session_id="s-one", title="One", claude_session_id=uuid,
            transcript=str(path or self.path), status="idle",
        )

    async def test_disappeared_process_skips_final_record_and_resumes_only_fresh_output(self):
        write_rows(self.path, [assistant("stale last words")])
        self.baseline()
        await self.bridge._watch_once(self.app, sessions=[])
        await self.bridge._watch_once(self.app, sessions=[])
        self.assertEqual(self.bot.messages, [])
        await self.bridge._watch_once(self.app, sessions=[self.session()])
        self.assertEqual(self.bot.messages, [])
        with self.path.open("a") as stream:
            stream.write(json.dumps(assistant("fresh after activation", "fresh")) + "\n")
        await self.bridge._watch_once(self.app, sessions=[self.session()])
        self.assertEqual(self.bot.messages, ["fresh after activation"])

    async def test_stopped_pending_last_turn_delivers_once_with_exact_transcript_ownership(self):
        stamp = datetime.now(timezone.utc).isoformat()
        prompt = {"type": "user", "sessionId": UUID, "timestamp": stamp,
                  "message": {"content": "Finish this fresh task"}}
        write_rows(self.path, [prompt])
        self.baseline(offset=self.path.stat().st_size)
        final = {**assistant("Fresh final before exit", "fresh-final"),
                 "sessionId": UUID, "timestamp": stamp}
        with self.path.open("a", encoding="utf-8") as stream:
            stream.write(json.dumps(final) + "\n")
        await self.bridge._watch_once(self.app, sessions=[])
        self.assertEqual(self.bot.messages, ["Fresh final before exit"])
        self.assertFalse(self.bridge.state.cursor("s-one")["pending"])
        await self.bridge._watch_once(self.app, sessions=[])
        self.assertEqual(self.bot.messages, ["Fresh final before exit"])

    async def test_failing_session_does_not_starve_healthy_live_session(self):
        original = self.bridge._flush_live
        calls = []
        broken_path = self.root / f"{UUID_NEW}.jsonl"
        broken_path.write_text("")
        sessions = [self.session(broken_path, UUID_NEW, "s-broken"), self.session()]
        self.bridge._set_live_owners(sessions)
        for info in sessions:
            await self.bridge._baseline_session(info)
        write_rows(self.path, [assistant("healthy delivered")])

        async def fail_one(application, **kwargs):
            calls.append(kwargs["session_id"])
            if kwargs["session_id"] == "s-broken":
                raise RuntimeError("corrupt first session")
            return await original(application, **kwargs)

        with patch.object(self.bridge, "_flush_live", side_effect=fail_one):
            await self.bridge._watch_once(self.app, sessions=sessions)
            await self.bridge._watch_once(self.app, sessions=sessions)
        self.assertIn("healthy delivered", self.bot.messages)
        self.assertIn("s-one", calls)
        self.assertEqual(calls.count("s-broken"), 1, "failed session needs its own backoff")

    async def test_optional_watcher_failure_does_not_starve_fresh_live_answer(self):
        write_rows(self.path, [assistant("final survives housekeeping")])
        self.baseline()
        names = ("_process_attachment_queue", "_process_events", "_ensure_question_popups",
                 "_watch_tui_gates", "_watch_context_thresholds", "_send_typing_status",
                 "_sync_session_keyboard")
        for name in names:
            setattr(self.bridge, name, AsyncMock())
        self.bridge._watch_hook_drift = AsyncMock(side_effect=RuntimeError("broken drift check"))
        with patch("starling.bot.asyncio.sleep", side_effect=asyncio.CancelledError):
            with self.assertRaises(asyncio.CancelledError):
                await self.bridge.watch(self.app)
        self.assertIn("final survives housekeeping", self.bot.messages)

    async def test_cloud_read_timeout_is_a_telegram_timeout_not_name_error(self):
        client = AsyncMock()
        client.post.side_effect = httpx.ReadTimeout("response lost")
        manager = AsyncMock()
        manager.__aenter__.return_value = client
        with patch("httpx.AsyncClient", return_value=manager):
            with self.assertRaises(TimedOut):
                await _cloud_send_rich_message("test", 100, "answer")

    async def test_truncated_transcript_baselines_replacement_then_delivers_fresh_append(self):
        old = assistant("old " * 2000, "old-record")
        write_rows(self.path, [old])
        self.baseline()
        await self.flush()
        write_rows(self.path, [assistant("new", "new-record")])
        await self.flush()
        # Replacement establishes an EOF baseline, including previously unseen IDs.
        self.assertEqual(len(self.bot.messages), 1)
        self.assertNotIn("new", self.bot.messages)
        write_rows(self.path, [assistant("new", "new-record"), assistant("tail", "tail-record")])
        await self.flush()
        self.assertEqual(self.bot.messages[-1], "tail")
        self.assertEqual(self.bot.messages.count("new"), 0)
        self.assertEqual(self.bot.messages.count("tail"), 1)

    async def test_response_only_cursor_truncation_does_not_read_replacement_from_start(self):
        write_rows(self.path, [assistant("new shortened answer", "shortened")])
        self.bridge.state.save_cursor(
            "s-one", claude_session_id=UUID, transcript_path=str(self.path),
            byte_offset=10000, last_status="busy", pending=True,
        )
        await self.flush()
        self.assertEqual(self.bot.messages, [])
        with self.path.open("a") as stream:
            stream.write(json.dumps(assistant("fresh after truncation", "fresh-short")) + "\n")
        await self.flush()
        self.assertEqual(self.bot.messages, ["fresh after truncation"])

    async def test_response_only_cursor_rotation_baselines_new_generation(self):
        write_rows(self.path, [assistant("old pending tail", "old-tail")])
        self.bridge.state.save_cursor(
            "s-one", claude_session_id=UUID, transcript_path=str(self.path),
            byte_offset=0, last_status="busy", pending=True,
        )
        new_path = self.root / f"{UUID_NEW}.jsonl"
        write_rows(new_path, [assistant("new generation", "new-generation")])
        await self.flush(new_path, UUID_NEW)
        self.assertEqual(self.bot.messages, [])

        with new_path.open("a") as stream:
            stream.write(json.dumps(assistant("fresh generation tail", "fresh-tail")) + "\n")
        await self.flush(new_path, UUID_NEW)
        self.assertEqual(self.bot.messages, ["fresh generation tail"])

    async def test_uuid_rotation_baselines_before_new_output(self):
        write_rows(self.path, [assistant("old tail", "old-tail")])
        self.baseline()
        new_path = self.root / f"{UUID_NEW}.jsonl"
        write_rows(new_path, [assistant("new generation", "new-generation")])
        await self.flush(new_path, UUID_NEW)
        self.assertEqual(self.bot.messages, [])
        await self.flush(new_path, UUID_NEW)
        self.assertEqual(self.bot.messages, [])

        with new_path.open("a") as stream:
            stream.write(json.dumps(assistant("fresh generation tail", "fresh-tail")) + "\n")
        await self.flush(new_path, UUID_NEW)
        self.assertEqual(self.bot.messages, ["fresh generation tail"])

    async def test_on_when_enabled_preserves_cursors_pending_and_staged_files(self):
        write_rows(self.path, [assistant("pending")])
        self.baseline()
        staged = self.config.outbox_dir / "files" / "queued.txt"
        staged.write_text("keep", encoding="utf-8")
        event = self.config.outbox_dir / "pending" / f"{UUID}.json"
        event.write_text("{}", encoding="utf-8")
        before = self.bridge.state.cursor("s-one")
        self.bridge.starling = SimpleNamespace(list_sessions=AsyncMock(return_value=[self.session()]),
                                    inspect=AsyncMock(return_value=self.session()))
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=1), effective_chat=SimpleNamespace(id=100, type="private"),
            get_bot=lambda: self.bot,
            effective_message=SimpleNamespace(chat_id=100, reply_text=AsyncMock(return_value=SimpleNamespace(message_id=999)), get_bot=lambda: self.bot),
        )
        await self.bridge.on(update, None)
        self.assertEqual(self.bridge.state.cursor("s-one"), before)
        self.assertEqual(self.bridge.state.live_cursor("s-one")["byte_offset"], 0)
        self.assertTrue(staged.is_file())
        self.assertTrue(event.is_file())

    async def test_real_off_on_preserves_unknown_document_delivery_ownership(self):
        staged, event = self.outbox_file(UUID, "uncertain.txt", 1)
        self.bot.send_document = AsyncMock(side_effect=TimedOut("accepted?"))
        await self.bridge._process_outbox(self.app, [self.session()])
        self.bridge.starling = SimpleNamespace(list_sessions=AsyncMock(return_value=[self.session()]),
                                    inspect=AsyncMock(return_value=self.session()))
        update = SimpleNamespace(
            effective_user=SimpleNamespace(id=1), effective_chat=SimpleNamespace(id=100, type="private"),
            get_bot=lambda: self.bot,
            effective_message=SimpleNamespace(chat_id=100, reply_text=AsyncMock(return_value=SimpleNamespace(message_id=999)), get_bot=lambda: self.bot),
        )
        await self.bridge.off(update, None)
        self.assertTrue(self.bridge.muted(), "/off must actually mute an enabled bridge")
        self.assertTrue(staged.exists())
        self.assertTrue(event.exists())
        await self.bridge.on(update, None)
        self.assertFalse(self.bridge.muted())
        self.assertTrue(staged.exists())
        self.assertTrue(event.exists())
        await self.bridge._process_outbox(self.app, [self.session()])
        self.bot.send_document.assert_awaited_once()
        self.assertEqual(self.bridge.state.deliveries("s-one")[0]["status"], "unknown")

    async def test_real_sender_payload_is_accepted_by_outbox_importer(self):
        workspace = self.config.workspaces_dir
        workspace.mkdir()
        metadata = self.root / ".local/state/starling/sessions"
        metadata.mkdir(parents=True)
        (metadata / "s-one.json").write_text(json.dumps({"workdir": str(workspace)}), encoding="utf-8")
        source = workspace / "real-report.txt"
        source.write_text("report", encoding="utf-8")
        env = dict(os.environ, HOME=str(self.root), STARLING_SESSION_ID="s-one",
                   STARLING_TELEGRAM_DATA_DIR=str(self.config.data_dir), PYTHONDONTWRITEBYTECODE="1")
        sender = bridge_script("bin/starling-telegram-send")
        run = subprocess.run([sys.executable, str(sender), str(source)], cwd=workspace,
                             env=env, capture_output=True, text=True, check=False)
        self.assertEqual(run.returncode, 0, run.stderr)
        await self.bridge._process_outbox(self.app, [self.session()])
        self.assertEqual(self.bot.files, ["real-report.txt"])
        self.assertEqual(self.bridge.state.route_for_message(1), "s-one")
        self.assertEqual(list((self.config.outbox_dir / "pending").glob("*.json")), [])

    async def test_plain_partial_failure_records_route_and_resumes_only_unaccepted_parts(self):
        self.bot._post = AsyncMock(side_effect=BadRequest("rich rejected"))
        plain_send = self.bot.send_message
        count = 0

        async def fail_second(**kwargs):
            nonlocal count
            count += 1
            if count == 2:
                raise RuntimeError("definite local failure")
            return await plain_send(**kwargs)

        self.bot.send_message = fail_second
        write_rows(self.path, [assistant("a" * 3900 + "\n" + "b" * 3900)])
        self.baseline()
        try:
            await self.flush()
        except RuntimeError:
            pass
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bridge.state.route_for_message(1), "s-one")
        first = self.bot.messages[0]
        self.bot.send_message = plain_send
        await self.flush()
        self.assertEqual(self.bot.messages.count(first), 1)
        self.assertIn("b" * 100, self.bot.messages[-1])

    async def test_ambiguous_text_is_persisted_and_not_blindly_retried_after_restart(self):
        self.bot._post = AsyncMock(side_effect=TimedOut("accepted?"))
        write_rows(self.path, [assistant("recover this answer")])
        self.baseline()
        await self.flush()
        await self.flush()
        self.bot._post.assert_awaited_once()
        unknown = [item for item in self.bridge.state.deliveries("s-one") if item["status"] == "unknown"]
        self.assertEqual(len(unknown), 1)
        self.assertIn("recover this answer", json.dumps(unknown, ensure_ascii=False))
        notices = [text for text in self.bot.messages if "Telegram не подтвердил доставку" in text]
        self.assertEqual(len(notices), 1)
        self.assertIn("«recover this answer»", notices[0])
        self.assertTrue(any(self.bot.markups), "unknown outcome needs an explicit retry button")
        self.bridge.state.close()
        self.bridge = self.new_bridge()
        await self.flush()
        self.bot._post.assert_awaited_once()
        self.assertEqual(len(self.bot.messages), 1)

    async def test_process_crash_during_send_recovers_as_unknown_from_disk(self):
        entered = asyncio.Event()
        never = asyncio.Event()
        async def in_flight(*args, **kwargs):
            entered.set()
            await never.wait()
        self.bot._post = AsyncMock(side_effect=in_flight)
        write_rows(self.path, [assistant("survive crash")])
        self.baseline()
        task = asyncio.create_task(self.flush())
        await asyncio.wait_for(entered.wait(), timeout=5)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.bridge.state.close()
        self.bridge = self.new_bridge()
        await self.flush()
        self.bot._post.assert_awaited_once()
        unknown = [item for item in self.bridge.state.deliveries("s-one") if item["status"] == "unknown"]
        self.assertEqual(len(unknown), 1)
        self.assertEqual(len(self.bot.messages), 1, "one unresolved send needs a recovery notice")
        self.assertIn("Telegram не подтвердил доставку: «survive crash»", self.bot.messages[0])
        callbacks = [button.callback_data for row in self.bot.markups[0].inline_keyboard for button in row]
        self.assertIn("delivery:" + unknown[0]["id"], callbacks)
        self.assertIn("delivery-skip:" + unknown[0]["id"], callbacks)
        self.assertIn("survive crash", json.dumps(unknown), "manual recovery retains the original payload")

    async def test_unknown_recovery_button_double_click_sends_only_one_retry(self):
        original_post = self.bot._post
        self.bot._post = AsyncMock(side_effect=TimedOut("accepted?"))
        write_rows(self.path, [assistant("manual retry")])
        self.baseline()
        await self.flush()
        callback_data = self.bot.markups[0].inline_keyboard[0][0].callback_data
        def update():
            return SimpleNamespace(
                callback_query=SimpleNamespace(data=callback_data, answer=AsyncMock(),
                                               edit_message_reply_markup=AsyncMock()),
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=SimpleNamespace(),
            )
        self.bot._post = original_post
        await asyncio.gather(self.bridge.callback(update(), None), self.bridge.callback(update(), None))
        await self.bridge._drain_deliveries(self.app, "s-one")
        await self.bridge._drain_deliveries(self.app, "s-one")
        self.assertEqual(self.bot.messages.count("manual retry"), 1)
        self.assertEqual(self.bridge.state.route_for_message(2), "s-one")

    async def test_timeout_of_unknown_notice_never_replays_original_answer(self):
        self.bot._post = AsyncMock(side_effect=TimedOut("answer accepted?"))
        self.bot.send_message = AsyncMock(side_effect=TimedOut("notice accepted?"))
        write_rows(self.path, [assistant("uncertain answer")])
        self.baseline()
        await self.flush()
        self.bridge.state.close()
        self.bridge = self.new_bridge()
        await self.flush()
        await self.bridge._drain_deliveries(self.app, "s-one")
        self.bot._post.assert_awaited_once()
        self.bot.send_message.assert_awaited_once()
        self.assertEqual(self.bridge.state.deliveries("s-one")[0]["status"], "unknown")

    async def test_unknown_notice_recovers_after_deadline_without_replaying_answer(self):
        original_send = self.bot.send_message
        self.bot._post = AsyncMock(side_effect=TimedOut("answer accepted?"))
        self.bot.send_message = AsyncMock(side_effect=TimedOut("notice lost"))
        write_rows(self.path, [assistant("uncertain answer")])
        self.baseline()
        await self.flush()
        item = self.bridge.state.deliveries("s-one")[0]
        self.assertEqual(item["notice"], "unknown")
        deadline = item["payload"]["notice_retry_at"]
        self.bot.send_message = original_send
        with patch("starling.bot.time.time", return_value=deadline - 1):
            await self.bridge._drain_deliveries(self.app, "s-one")
        self.assertEqual(self.bot.messages, [])
        with patch("starling.bot.time.time", return_value=deadline + 1):
            await self.bridge._drain_deliveries(self.app, "s-one")
            await self.bridge._drain_deliveries(self.app, "s-one")
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn("Telegram не подтвердил доставку: «uncertain answer»", self.bot.messages[0])
        self.bot._post.assert_awaited_once()
        self.assertEqual(self.bridge.state.delivery(item["id"])["notice"], "sent")
        self.assertEqual(self.bridge.state.delivery(item["id"])["status"], "unknown")

    async def test_unknown_notice_legacy_state_and_retry_after_are_recoverable(self):
        delivery_id = self.bridge._enqueue_text("s-one", "one", "held answer", "legacy-notice")
        item = self.bridge.state.delivery(delivery_id)
        item["payload"]["parts"][0]["status"] = "unknown"
        self.bridge.state.update_delivery(delivery_id, payload=item["payload"], status="unknown", notice="unknown")
        original_send = self.bot.send_message
        self.bot.send_message = AsyncMock(side_effect=RetryAfter(120))
        with patch("starling.bot.time.time", return_value=1000):
            await self.bridge._drain_deliveries(self.app, "s-one")
        self.assertEqual(self.bridge.state.delivery(delivery_id)["payload"]["notice_retry_at"], 1120)
        with patch("starling.bot.time.time", return_value=1119):
            await self.bridge._drain_deliveries(self.app, "s-one")
        self.bot.send_message.assert_awaited_once()
        self.bot.send_message = original_send
        with patch("starling.bot.time.time", return_value=1121):
            await self.bridge._drain_deliveries(self.app, "s-one")
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn("Telegram не подтвердил доставку: «held answer»", self.bot.messages[0])
        self.assertEqual(self.bridge.state.delivery(delivery_id)["notice"], "sent")

    def outbox_file(self, event_id, filename, sequence):
        staged = self.config.outbox_dir / "files" / filename
        staged.write_text(filename, encoding="utf-8")
        event = self.config.outbox_dir / "pending" / f"{event_id}.json"
        event.write_text(json.dumps({
            "id": event_id, "session_id": "s-one", "filename": filename,
            "path": str(staged), "caption": filename,
            "created_at": self.bridge.started_at + sequence, "sequence": sequence,
        }), encoding="utf-8")
        return staged, event

    async def test_oversized_outbox_is_retained_and_does_not_block_file_or_answer(self):
        oversized, event_path = self.outbox_file(UUID, "oversized.txt", 1)
        with oversized.open("wb") as stream:
            stream.truncate(self.config.max_attachment_bytes + 1)
        self.outbox_file(UUID_NEW, "next.txt", 2)
        await self.bridge._process_outbox(self.app, [self.session()])
        write_rows(self.path, [assistant("answer after invalid file")])
        self.baseline()
        await self.flush()
        self.assertEqual(self.bot.files, ["next.txt"])
        self.assertIn("answer after invalid file", self.bot.messages)
        self.assertTrue(oversized.exists())
        self.assertTrue(event_path.exists())
        failed = [item for item in self.bridge.state.deliveries("s-one") if item["status"] == "failed"]
        self.assertEqual(len(failed), 1)
        notices = [index for index, text in enumerate(self.bot.messages) if "oversized.txt" in text]
        self.assertEqual(len(notices), 1)
        keyboard = self.bot.markups[notices[0]]
        self.assertIsNotNone(keyboard)
        self.bridge.state.close()
        self.bridge = self.new_bridge()
        await self.bridge._process_outbox(self.app, [self.session()])
        self.assertEqual(sum("oversized.txt" in text for text in self.bot.messages), 1)
        oversized.write_text("now small", encoding="utf-8")
        query = SimpleNamespace(data=keyboard.inline_keyboard[0][0].callback_data,
                                answer=AsyncMock(), edit_message_reply_markup=AsyncMock())
        update = SimpleNamespace(callback_query=query,
                                 effective_user=SimpleNamespace(id=1),
                                 effective_chat=SimpleNamespace(id=100, type="private"),
                                 effective_message=SimpleNamespace(reply_text=AsyncMock()))
        await self.bridge.callback(update, None)
        await self.bridge._drain_deliveries(self.app, "s-one")
        self.assertEqual(self.bot.files, ["next.txt", "oversized.txt"])
        self.assertFalse(event_path.exists())

    async def test_missing_outbox_file_and_failed_notice_do_not_starve_answer(self):
        missing, _ = self.outbox_file(UUID, "missing.txt", 1)
        missing.unlink()
        self.bot.send_message = AsyncMock(side_effect=BadRequest("notice unavailable"))
        await self.bridge._process_outbox(self.app, [self.session()])
        write_rows(self.path, [assistant("answer despite failed notice")])
        self.baseline()
        await self.flush()
        self.assertIn("answer despite failed notice", self.bot.messages)
        self.assertEqual(self.bridge.state.deliveries("s-one")[0]["status"], "failed")

    async def test_document_timeout_survives_restart_without_automatic_duplicate(self):
        staged, _ = self.outbox_file(UUID, "answer.txt", 1)
        self.bot.send_document = AsyncMock(side_effect=TimedOut("accepted?"))
        await self.bridge._process_outbox(self.app, [self.session()])
        await self.bridge._process_outbox(self.app, [self.session()])
        self.bridge.state.close()
        self.bridge = self.new_bridge()
        await self.bridge._process_outbox(self.app, [self.session()])
        self.bot.send_document.assert_awaited_once()
        self.assertTrue(staged.exists(), "unknown document must remain recoverable")
        unknown = [item for item in self.bridge.state.deliveries("s-one") if item["status"] == "unknown"]
        self.assertEqual(len(unknown), 1)
        self.assertEqual(sum("Telegram не подтвердил доставку: файл answer.txt" in text
                             for text in self.bot.messages), 1)

    async def test_file_retry_revalidates_staging_path_after_symlink_swap(self):
        staged, _ = self.outbox_file(UUID, "queued.txt", 1)
        self.bridge._ingest_outbox()
        outside = self.root / "outside.txt"
        outside.write_text("must not send", encoding="utf-8")
        staged.unlink()
        staged.symlink_to(outside)
        await self.bridge._drain_deliveries(self.app, "s-one")
        self.assertEqual(self.bot.files, [])
        self.assertEqual(outside.read_text(), "must not send")
        self.assertEqual(self.bridge.state.deliveries("s-one")[0]["status"], "failed")

    async def test_outbox_uses_session_sequence_not_uuid_lexicographic_order(self):
        self.outbox_file(UUID_NEW, "first.txt", 1)
        self.outbox_file(UUID, "second.txt", 2)
        await self.bridge._process_outbox(self.app, [self.session()])
        self.assertEqual(self.bot.files, ["first.txt", "second.txt"])

    async def test_sequence_survives_wall_clock_moving_backwards(self):
        _, first = self.outbox_file(UUID_NEW, "first.txt", 1)
        _, second = self.outbox_file(UUID, "second.txt", 2)
        payload = json.loads(first.read_text())
        payload["created_at"] = self.bridge.started_at + 300
        first.write_text(json.dumps(payload), encoding="utf-8")
        payload = json.loads(second.read_text())
        payload["created_at"] = self.bridge.started_at + 200
        second.write_text(json.dumps(payload), encoding="utf-8")
        await self.bridge._process_outbox(self.app, [self.session()])
        self.assertEqual(self.bot.files, ["first.txt", "second.txt"])

    async def test_legacy_outbox_is_inserted_between_transcript_records(self):
        self.outbox_file(UUID, "between.txt", 20)
        earlier = assistant("before file", "before-file")
        earlier["timestamp"] = datetime.fromtimestamp(self.bridge.started_at + 10, timezone.utc).isoformat()
        later = assistant("after file", "after-file")
        later["timestamp"] = datetime.fromtimestamp(self.bridge.started_at + 30, timezone.utc).isoformat()
        write_rows(self.path, [earlier, later])
        self.baseline()
        await self.flush()
        self.assertEqual(self.bot.order, [("text", "before file"), ("file", "between.txt"), ("text", "after file")])

    async def test_native_file_precedes_following_text(self):
        workspace = self.config.workspaces_dir
        workspace.mkdir()
        source = workspace / "answer.txt"
        source.write_text("answer", encoding="utf-8")
        write_rows(self.path, [
            {"type": "assistant", "uuid": "tool-row", "cwd": str(workspace),
             "message": {"content": [{"type": "tool_use", "name": "SendUserFile", "id": "tool-file",
                                       "input": {"files": [str(source)]}}]}},
            {"type": "user", "message": {"content": [{"type": "tool_result", "tool_use_id": "tool-file"}]},
             "toolUseResult": {"attachments": [{"path": str(source), "pathValidated": True}]}},
            assistant("after file", "after-file"),
        ])
        self.baseline()
        await self.flush()
        await self.bridge._process_outbox(self.app, [self.session()])
        self.assertEqual(self.bot.order, [("file", "answer.txt"), ("text", "after file")])

    async def test_migrated_live_cursor_does_not_replay_prior_delivered_ids_after_rewrite(self):
        self.bridge.state.close()
        self.bridge = self.new_bridge()
        old = assistant("already delivered", "old-delivered")
        write_rows(self.path, [old])
        self.baseline(offset=self.path.stat().st_size)
        await self.flush()
        self.assertEqual(self.bot.messages, [])
        replacement = self.root / "replacement.tmp"
        write_rows(replacement, [old, assistant("new tail", "new-tail")])
        replacement.replace(self.path)
        await self.flush()
        self.assertEqual(self.bot.messages, [])
        with self.path.open("a") as stream:
            stream.write(json.dumps(assistant("fresh append", "fresh-append")) + "\n")
        await self.flush()
        self.assertEqual(self.bot.messages, ["fresh append"])

    async def test_rewrite_between_read_and_cursor_commit_baselines_replacement(self):
        write_rows(self.path, [assistant("old", "id1")])
        self.baseline()
        enqueue = self.bridge._enqueue_text
        def rewrite_after_enqueue(*args, **kwargs):
            result = enqueue(*args, **kwargs)
            write_rows(self.path, [assistant("new", "id2")])
            return result
        with patch.object(self.bridge, "_enqueue_text", side_effect=rewrite_after_enqueue):
            await self.flush()
        await self.flush()
        self.assertEqual(self.bot.messages, ["old"])
        with self.path.open("a") as stream:
            stream.write(json.dumps(assistant("fresh after race", "id3")) + "\n")
        await self.flush()
        self.assertEqual(self.bot.messages, ["old", "fresh after race"])

    async def test_same_size_rewrite_is_detected_and_baselined(self):
        write_rows(self.path, [assistant("before", "row-one")])
        size = self.path.stat().st_size
        self.baseline()
        await self.flush()
        write_rows(self.path, [assistant("after!", "row-two")])
        self.assertEqual(self.path.stat().st_size, size)
        await self.flush()
        self.assertEqual(self.bot.messages, ["before"])
        with self.path.open("a") as stream:
            stream.write(json.dumps(assistant("fresh after same size", "row-three")) + "\n")
        await self.flush()
        self.assertEqual(self.bot.messages, ["before", "fresh after same size"])

    async def test_full_history_command_makes_tail_accessible(self):
        original = "answer " * 3000 + "LAST-LINE"
        write_rows(self.path, [assistant(original)])
        self.bridge.starling = SimpleNamespace(inspect=AsyncMock(return_value={
            "id": "s-one", "title": "One", "claude": {"sessionId": UUID, "transcript": str(self.path)},
        }))
        replies = []
        async def reply_text(text, **kwargs):
            replies.append(text)
            return SimpleNamespace(message_id=len(replies))
        update = SimpleNamespace(
            effective_message=SimpleNamespace(reply_text=reply_text, chat_id=100),
            get_bot=lambda: self.bot,
        )
        await self.bridge._show_history(update, "s-one", page=0, full=True)
        self.assertTrue(any("LAST-LINE" in text for text in self.bot.messages))

    async def test_rich_fenced_code_reopens_with_language_after_split(self):
        body = "```python\n" + ("    value = 1\n" * 3000) + "```"
        await self.bridge.send_session_text(self.app, "s-one", "One", body)
        self.assertGreater(len(self.bot.rich), 1)
        for part in self.bot.rich:
            self.assertEqual(part.count("```"), 2)
            self.assertTrue(part.startswith("```python\n"))
            self.assertTrue(part.endswith("```"))
        self.assertEqual(sum(part.count("    value = 1") for part in self.bot.rich), 3000)


class DeliveryFormattingTests(unittest.TestCase):
    def test_split_preserves_every_whitespace_character(self):
        text = "  begin\n" + "    nested_line()\n" * 30 + "\tend  \n"
        chunks = split_text(text, limit=70)
        self.assertEqual("".join(chunks), text)
        self.assertTrue(all(len(chunk) <= 70 for chunk in chunks))

    def test_native_tool_in_same_message_preserves_text_file_text_order(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "session.jsonl"
            write_rows(path, [
                {"type": "assistant", "uuid": "interleaved", "cwd": "/workspace",
                 "message": {"content": [
                     {"type": "text", "text": "before"},
                     {"type": "tool_use", "name": "SendUserFile", "id": "file-tool",
                      "input": {"files": ["report.txt"]}},
                     {"type": "text", "text": "after"},
                 ]}},
                {"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "file-tool"},
                 ]}, "toolUseResult": {"attachments": [{"path": "/workspace/report.txt", "pathValidated": True}]}},
            ])
            records = read_assistant_records(path, 0).records
            actual = []
            for record in records:
                if record.text:
                    actual.append(("text", record.text))
                actual.extend(("file", attachment.path) for attachment in record.files)
            self.assertEqual(actual, [("text", "before"), ("file", "report.txt"), ("text", "after")])
            self.assertEqual(len({record.record_id for record in records}), len(records))

    def test_full_history_exposes_entire_long_answer(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "history.jsonl"
            original = "first\n" + "long answer " * 4000 + "\nLAST-LINE"
            write_rows(path, [assistant(original)])
            page = conversation_page(path, full=True)
            entries = list(page.entries)
            while page.has_older:
                page = conversation_page(path, page=page.page + 1, full=True)
                entries = list(page.entries) + entries
            self.assertEqual("".join(entry.text for entry in entries), original)


class SenderSequenceTests(unittest.TestCase):
    def test_sender_allocates_persistent_session_sequence(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspace"
            workspace.mkdir()
            metadata = root / ".local/state/starling/sessions"
            metadata.mkdir(parents=True)
            (metadata / "s-test.json").write_text(json.dumps({"workdir": str(workspace)}), encoding="utf-8")
            data = root / "data"
            env = dict(os.environ, HOME=str(root), STARLING_SESSION_ID="s-test",
                       STARLING_TELEGRAM_DATA_DIR=str(data), PYTHONDONTWRITEBYTECODE="1")
            sender = bridge_script("bin/starling-telegram-send")
            for filename in ("first.txt", "second.txt"):
                (workspace / filename).write_text(filename, encoding="utf-8")
                run = subprocess.run([sys.executable, str(sender), filename], cwd=workspace,
                                     env=env, capture_output=True, text=True, check=False)
                self.assertEqual(run.returncode, 0, run.stderr)
            payloads = [json.loads(path.read_text()) for path in (data / "outbox/pending").glob("*.json")]
            payloads.sort(key=lambda item: item["sequence"])
            self.assertEqual([item["filename"] for item in payloads], ["first.txt", "second.txt"])
            self.assertLess(payloads[0]["sequence"], payloads[1]["sequence"])
