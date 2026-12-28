"""Durable attachment delivery, exercised without Telegram, tmux or a network."""

import asyncio
import errno
import json
import sqlite3
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.bot import Bridge
from starling.config import Config
from starling.i18n import tr
from starling.starling import StarlingError, StarlingNotSent
from starling.state import StateStore


class FakeTelegramFile:
    async def download_to_drive(self, custom_path):
        Path(custom_path).write_bytes(b"saved attachment")


class FakeBot:
    def __init__(self):
        self.messages = []
        self.edits = []
        self.deleted = []
        self.reactions = []

    async def delete_message(self, *, chat_id, message_id):
        self.deleted.append(message_id)

    async def set_message_reaction(self, *, chat_id, message_id, reaction, **kwargs):
        self.reactions.append((message_id, reaction))

    async def get_file(self, file_id):
        return FakeTelegramFile()

    async def send_message(self, *, chat_id, text, **kwargs):
        message = SimpleNamespace(
            message_id=1000 + len(self.messages), text=text, chat_id=chat_id,
            reply_markup=kwargs.get("reply_markup"),
        )
        self.messages.append(message)
        return message

    async def edit_message_text(self, *, chat_id, message_id, text, **kwargs):
        self.edits.append((message_id, text, kwargs.get("reply_markup")))
        message = next(m for m in self.messages if m.message_id == message_id)
        message.text = text
        message.reply_markup = kwargs.get("reply_markup")
        return message


class FakeStarling:
    def __init__(self, transcript):
        self.transcript = transcript
        self.calls = []
        self.failures = 0
        self.sessions = {"s-one": True, "s-two": True}
        self.before_send = None

    async def inspect(self, session_id):
        return {
            "id": session_id, "title": session_id,
            "active": self.sessions.get(session_id, False),
            "claude": {"sessionId": f"uuid-{session_id}",
                       "transcript": str(self.transcript if session_id == "s-one" else
                                         self.transcript.with_name(f"{session_id}.jsonl"))},
        }

    async def list_sessions(self, active_only=False):
        return [await self.inspect(s) for s in self.sessions
                if not active_only or self.sessions[s]]

    async def send(self, session_id, text, *, delivery_id=None):
        if self.before_send:
            self.before_send()
        self.calls.append((session_id, text, delivery_id))
        if self.failures:
            self.failures -= 1
            raise StarlingError("Claude input is not empty or a modal dialog is open; prompt was not sent")


class AttachmentQueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.config = Config(
            telegram_bot_token="test", allowed_user_id=1,
            starling_bin=Path("/bin/false"), data_dir=root / "data",
            groq_api_key="test", groq_base_url="https://example.invalid",
            groq_model="test", max_voice_seconds=1200,
            max_voice_bytes=20 * 1024 * 1024, poll_seconds=1,
            claude_projects_dir=root / "projects", status_dir=root / "status",
        )
        self.bridge = Bridge(self.config)
        self.addCleanup(lambda: self.bridge.state.close())
        self.starling = FakeStarling(root / "transcript.jsonl")
        self.bridge.starling = self.starling
        self.bridge.state.set_active_session("s-one")
        self.bot = FakeBot()
        self.application = SimpleNamespace(bot=self.bot)

    def update(self, number=1, *, caption=None, group=None, reply_to=None):
        async def reply_text(text, **kwargs):
            return await self.bot.send_message(chat_id=100, text=text, **kwargs)

        message = SimpleNamespace(
            message_id=number, document=SimpleNamespace(
                file_id=f"file-{number}", file_name=f"file-{number:03}.txt", file_size=16,
            ), photo=[], caption=caption, media_group_id=group,
            reply_to_message=reply_to, reply_text=reply_text,
            get_bot=lambda: self.bot,
        )
        return SimpleNamespace(
            effective_user=SimpleNamespace(id=1),
            effective_chat=SimpleNamespace(id=100, type="private"),
            effective_message=message, get_bot=lambda: self.bot,
        )

    async def test_unconfigured_stt_claims_voice_without_downloading(self):
        self.bridge.whisper = None
        update = self.update()
        update.update_id = 17
        update.effective_message.voice = SimpleNamespace(file_id="voice")
        await self.bridge.voice(update, self.application)
        await self.bridge.voice(update, self.application)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn("Расшифровка не настроена", self.bot.messages[0].text)
        self.assertIsNone(self.bridge.state.attachment_for_message(1))

    async def receive(self, number=1, *, at=1000, **kwargs):
        with patch("starling.bot.time.time", return_value=at):
            update = self.update(number, **kwargs)
            await self.bridge.attachment(update, self.application)
            # Admission returns before network I/O. Queue-state tests explicitly
            # finish the download, keeping delivery under their simulated clock.
            item = self.bridge.state.attachment_for_message(number)
            if item is not None:
                await self.bridge._download_attachment(self.bot, item)
                await self.bridge._update_attachment_summaries(
                    self.bot, batch_id=item["batch_id"], reply_message=update.effective_message,
                    initial_only=True,
                )

    async def drain(self, at=1004, **kwargs):
        with patch("starling.bot.time.time", return_value=at):
            await self.bridge._process_attachment_queue(self.application, now=at, **kwargs)

    async def settle_workers(self):
        tasks = list(self.bridge.attachment_tasks.values())
        if self.bridge.attachment_summary_task is not None:
            tasks.append(self.bridge.attachment_summary_task)
        if tasks:
            await asyncio.gather(*tasks)

    async def asyncTearDown(self):
        await self.bridge._stop_attachment_tasks()

    def cards(self):
        return [message for message in self.bot.messages
                if message.reply_markup is not None and message.message_id not in self.bot.deleted]

    def items(self):
        return self.bridge.state.attachment_items()

    async def test_first_prompt_bootstraps_the_exact_transcript_and_reads_its_reply(self):
        claude_id = "123e4567-e89b-42d3-a456-426614174000"
        cwd = "/home/claude/workspaces/film_v2"
        project = self.config.claude_projects_dir / "-home-claude-workspaces-film-v2"
        project.mkdir(parents=True)
        transcript = project / f"{claude_id}.jsonl"
        other = project / "123e4567-e89b-42d3-a456-426614174001.jsonl"
        other.write_text(json.dumps({"type": "assistant", "message": {"content": "Other session"}}) + "\n")

        async def inspect(session_id):
            claude = {"sessionId": claude_id, "cwd": cwd, "status": "idle"}
            if transcript.exists():
                claude["transcript"] = str(transcript)
            else:
                claude["expectedTranscript"] = str(transcript)
            return {"id": session_id, "title": session_id, "active": True, "claude": claude,
                    "tui": {"class": "ready", "hint": "composer"}}

        self.starling.inspect = inspect
        self.starling.sessions = {"s-one": True}
        self.bridge.state.set_owner_chat(100)
        with patch("starling.bot.time.time", return_value=1001):
            self.bridge.state.enqueue_attachment_text("s-one", "First prompt", telegram_message_id=3)
        await self.drain()

        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertEqual([(sid, text) for sid, text, _ in self.starling.calls], [("s-one", "First prompt")])
        self.assertFalse(transcript.exists())
        cursor = self.bridge.state.cursor("s-one")
        self.assertEqual((cursor["transcript_path"], cursor["byte_offset"], cursor["pending"]),
                         (str(transcript), 0, True))
        await self.bridge._watch_once(self.application, [await inspect("s-one")])
        self.assertEqual(self.bridge.state.cursor("s-one"), cursor)
        self.assertFalse(self.bridge.state.has_transcript_watermark(str(other), other.stem))

        # Claude can complete the whole turn before the next registry poll.
        transcript.write_text(
            json.dumps({"type": "user", "message": {"content": "First prompt"}}) + "\n"
            + json.dumps({"type": "assistant", "message": {"content": "First reply"}}) + "\n",
            encoding="utf-8",
        )
        info = await inspect("s-one")
        await self.bridge._watch_once(self.application, [info])
        await self.bridge._watch_once(self.application, [info])
        self.assertEqual(sum("First reply" in message.text for message in self.bot.messages), 1)
        self.assertFalse(any("Other session" in message.text for message in self.bot.messages))
        cursor = self.bridge.state.cursor("s-one")
        self.assertEqual((cursor["transcript_path"], cursor["byte_offset"], cursor["pending"]),
                         (str(transcript), transcript.stat().st_size, False))
        self.assertTrue(self.bridge.state.has_transcript_watermark(str(transcript), claude_id))

    async def test_expected_transcript_requires_a_ready_composer_and_matching_session_id(self):
        claude_id = "123e4567-e89b-42d3-a456-426614174000"
        project = self.config.claude_projects_dir / "-home-claude-workspaces-film"
        info = {
            "id": "s-one", "active": True, "claude": {
                "sessionId": claude_id, "cwd": "/home/claude/workspaces/film",
                "expectedTranscript": str(project / f"{claude_id}.jsonl"),
            },
            "tui": {"class": "modal", "hint": "trust"},
        }
        self.starling.inspect = AsyncMock(return_value=info)
        self.starling.sessions = {"s-one": True}
        with patch("starling.bot.time.time", return_value=1001):
            self.bridge.state.enqueue_attachment_text("s-one", "First prompt", telegram_message_id=3)
        with self.assertLogs("starling.bot", level="WARNING") as captured:
            await self.drain()
            info["tui"] = {"class": "ready", "hint": "composer"}
            info["claude"]["expectedTranscript"] = str(project / "123e4567-e89b-42d3-a456-426614174001.jsonl")
            await self.drain(at=1005, force=True)
        self.assertEqual(len(captured.output), 2)
        self.assertTrue(all("Attachment delivery preparation failed for s-one" in row for row in captured.output))
        self.assertEqual(self.starling.calls, [])
        self.assertIsNone(self.bridge.state.cursor("s-one"))

    async def test_ready_pane_wakes_the_first_prompt_before_its_retry_timer(self):
        claude_id = "123e4567-e89b-42d3-a456-426614174000"
        path = self.config.claude_projects_dir / "work" / f"{claude_id}.jsonl"
        info = {"id": "s-one", "active": True, "claude": {
            "sessionId": claude_id, "expectedTranscript": str(path),
        }, "tui": {"class": "modal"}}
        self.starling.inspect = AsyncMock(return_value=info)
        self.bridge._set_live_owners([info])
        self.bridge.attachment_tui_class["s-one"] = "modal"
        self.bridge.state.enqueue_attachment_text("s-one", "First prompt")
        with patch("starling.bot.time.time", return_value=1000):
            await self.bridge._deliver_attachments("s-one", now=1000, force=False)
            head = self.items()[0]
            self.assertGreater(self.bridge.state.attachment_next_wake("s-one"), 1000)
            self.assertFalse(self.starling.calls)
            info["tui"] = {"class": "ready", "hint": "composer"}
            await self.bridge._watch_tui_gates(self.application, [info])
            await self.settle_workers()
        self.assertEqual(self.starling.calls, [("s-one", "First prompt", head["delivery_id"])])
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_new_transcript_or_prompt_journal_wakes_the_existing_delivery(self):
        for missing in ("transcript", "journal"):
            with self.subTest(missing=missing):
                path = self.config.claude_projects_dir / "work" / "123e4567-e89b-42d3-a456-426614174000.jsonl"
                path.parent.mkdir(parents=True, exist_ok=True)
                info = {"id": "s-one", "active": True, "claude": {"sessionId": path.stem}}
                self.bridge.starling_state_root = Path(self.temp.name) / "kzc"
                journal = self.bridge.starling_state_root / "sessions/deliveries/s-one/prompts.jsonl"
                if missing == "journal":
                    info["claude"]["transcript"] = str(path)
                    original_send = self.starling.send
                    self.starling.send = AsyncMock(side_effect=StarlingNotSent(tr("transport.journal_unavailable")))
                self.starling.inspect = AsyncMock(return_value=info)
                self.bridge._set_live_owners([info])
                self.bridge.state.enqueue_attachment_text("s-one", missing)
                with patch("starling.bot.time.time", return_value=1000):
                    await self.bridge._attachment_worker(self.application, "s-one")
                    timer = self.bridge.attachment_timers["s-one"]
                    self.bridge._wake_recovered_attachment_queues(self.application)
                    self.assertIs(self.bridge.attachment_timers["s-one"], timer)
                    head = self.bridge.state.attachment_queue_head("s-one")
                    if missing == "transcript":
                        path.touch()
                        info["claude"]["transcript"] = str(path)
                    else:
                        self.starling.send = original_send
                        journal.parent.mkdir(parents=True)
                        journal.write_text("fixture")
                    self.bridge._wake_recovered_attachment_queues(self.application)
                    self.assertTrue(timer.cancelled())
                    await self.settle_workers()
                self.assertEqual(self.starling.calls[-1], ("s-one", missing, head["delivery_id"]))
                self.assertIsNone(self.bridge.state.attachment_queue_head("s-one"))

    async def test_stopped_session_with_many_batches_posts_only_one_card(self):
        self.bridge.state.set_owner_chat(100)
        for number in range(10):
            self.bridge.state.enqueue_attachment_text("s-one", f"Queued {number}")
        for _ in range(8):
            self.bridge.state.mark_attachment_session_unavailable("s-one")
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.cards()), 1)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertFalse(self.bot.edits)
        self.assertEqual(len(self.items()), 10)

    async def test_rollout_keeps_preexisting_stopped_queues_silent(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        for number in range(12):
            state.enqueue_attachment_text(f"s-old-{number}", "Old queued text")
        with state._db:
            state._db.execute("ALTER TABLE attachment_batches DROP COLUMN summary_stopped_quiet")
            # The live database can have both quiet and dirty old batches.
            state._db.execute("UPDATE attachment_batches SET summary_legacy_quiet=1,summary_dirty=0 WHERE id%2=0")
        state.close()
        self.bridge.state = StateStore(self.config.state_db)
        self.bridge._eligible_session = AsyncMock(return_value=False)
        self.bridge._follow_resumed_queue = AsyncMock(return_value=None)
        self.bridge.registry_available = True
        for step in range(8):
            with patch("starling.bot.time.time", return_value=1000 + 3 * step):
                await self.bridge._process_attachment_queue(self.application)
        self.assertFalse(self.bot.messages)
        self.assertEqual(len(self.items()), 12)
        self.assertTrue(all(row["status"] == "blocked" for row in self.items()))
        batches = self.bridge.state.attachment_batches()
        self.assertTrue(all(row["summary_stopped_quiet"] for row in batches))
        self.assertEqual([row["summary_legacy_quiet"] for row in batches], [0, 1] * 6)

    async def test_stopped_card_budget_is_global_and_survives_reopening_state(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        for number in range(5):
            sid = f"s-new-{number}"
            state.enqueue_attachment_text(sid, "New queued text")
            for _ in range(3):
                state.mark_attachment_session_unavailable(sid)
        self.bridge._eligible_session = AsyncMock(return_value=False)
        for step in range(3):
            with patch("starling.bot.time.time", return_value=1000 + 3 * step):
                await self.bridge._update_attachment_summaries(self.bot)
            self.assertEqual(len(self.cards()), step + 1)
        state.close()
        self.bridge.state = StateStore(self.config.state_db)
        with patch("starling.bot.time.time", return_value=1010):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.cards()), 3)
        with patch("starling.bot.time.time", return_value=4600):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.cards()), 4)

    async def test_unicode_basename_reserves_prefix_and_partial_suffix_bytes(self):
        for number, name in enumerate(("я" * 116 + ".txt", "名" * 120 + ".pdf"), 1):
            update = self.update(number)
            update.effective_message.document.file_name = name
            await self.bridge.attachment(update, self.application)
            await self.bridge._download_attachment(self.bot, self.items()[-1])
            item = self.items()[-1]
            self.assertEqual(item["original_name"], name)
            self.assertLessEqual(len((Path(item["path"]).name + ".part").encode("utf-8")), 255)
            self.assertEqual(item["download_status"], "ready")
            self.assertTrue(Path(item["path"]).is_file())

    async def test_legacy_oversized_download_path_is_repaired_after_restart(self):
        name = "я" * 116 + ".txt"
        old_path = self.bridge._session_inbox("s-one") / ("20261015-120000-12345678-" + name)
        row = self.bridge.state.claim_attachment(
            1, "s-one", str(old_path), name, "caption", 1, None,
            file_id="file-1", original_name=name, now=1000,
        )
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        await self.drain(1010)
        item = self.items()[0]
        self.assertNotEqual(item["path"], row["path"])
        self.assertLessEqual(len((Path(item["path"]).name + ".part").encode("utf-8")), 255)
        self.assertTrue(Path(item["path"]).is_file())
        self.assertEqual(item["status"], "delivered")
        self.assertIn(item["path"], self.starling.calls[0][1])

    async def test_identical_failures_refresh_retry_target_only_for_displayed_item(self):
        state = self.bridge.state
        state.set_owner_chat(100)
        rows = [state.claim_attachment(i, "s-one", f"/file-{i}", "file", "", i, file_id=str(i))
                for i in (1, 2)]
        for row in rows:
            state.finish_attachment_download(row["id"], "same failure", permanent=True)
        self.assertEqual(rows[0]["batch_id"], rows[1]["batch_id"])
        for index, row in enumerate(rows):
            with patch("starling.bot.time.time", return_value=time.time() + 10 * (index + 1)):
                await self.bridge._update_attachment_summaries(self.bot)
            token = self.cards()[0].reply_markup.inline_keyboard[0][0].callback_data.removeprefix("action:")
            _, payload = state.consume_action(token)
            self.assertEqual(payload["item_ids"], [row["id"]])
            state.clear_attachments("s-one", item_ids=[row["id"]])

    async def test_permanent_download_failure_does_not_block_later_file_or_text(self):
        save = self.bridge._save_telegram_file
        async def fail_one(bot, file_id, path):
            if file_id == "file-1":
                raise OSError(errno.ENOTDIR, "inbox parent is not a directory")
            await save(bot, file_id, path)
        self.bridge._save_telegram_file = fail_one
        await self.receive(1)
        await self.receive(2)
        with patch("starling.bot.time.time", return_value=1001):
            self.bridge.state.enqueue_attachment_text("s-one", "explain the file", telegram_message_id=3)
        await self.drain(1010)
        items = self.items()
        self.assertEqual([item["status"] for item in items], ["failed", "delivered", "delivered"])
        self.assertEqual([prompt for _, prompt, _ in self.starling.calls],
                         ["Файл: " + items[1]["path"] + "\n\nexplain the file"])
        summary = self.bot.messages[0]
        self.assertIn("file-001.txt", summary.text)
        self.assertIn("не удалось", summary.text.lower())
        self.assertIsNotNone(summary.reply_markup)
        self.bridge.state.prune_attachment_history(now=1010 + 8 * 86400)
        self.assertTrue(any(item["status"] == "failed" for item in self.items()))
        self.bridge._save_telegram_file = save
        # Finish the prior admission worker before advancing the mocked clock
        # and explicitly retrying. Receipt synchronization now yields while
        # that worker finishes; otherwise this only awaits the old worker,
        # leaving the retry scheduled on its normal wake timer.
        await self.settle_workers()
        with patch("starling.bot.time.time", return_value=1020):
            token = summary.reply_markup.inline_keyboard[0][0].callback_data.removeprefix("action:")
            action, payload = self.bridge.state.consume_action(token)
            self.assertEqual(payload["item_ids"], [items[0]["id"]])
            await self.bridge._run_action(self.update(99), action, payload)
            await self.settle_workers()
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_stalled_download_allows_ready_prefix_and_control_commands(self):
        await self.receive(1)
        path = self.bridge._session_inbox("s-one") / "later.txt"
        self.bridge.state.claim_attachment(
            2, "s-one", str(path), "later.txt", "", 2, None,
            file_id="slow", now=1000,
        )
        entered, release, delivered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def blocked_download(bot, file_id, destination):
            entered.set()
            await release.wait()
            destination.write_bytes(b"later")
        self.bridge._save_telegram_file = blocked_download
        self.starling.before_send = delivered.set
        self.bridge._inspect_ready = AsyncMock(return_value=await self.starling.inspect("s-one"))
        self.starling.capture = AsyncMock(return_value="")
        self.starling.send_control = AsyncMock()
        self.bridge._wait_control_result = AsyncMock(return_value=(True, "done"))
        self.bridge._verify_model_snapshot = AsyncMock(return_value=True)
        worker = asyncio.create_task(self.drain(1010))
        try:
            await asyncio.wait_for(entered.wait(), 2)
            for kind, value in (("model", "sonnet"), ("effort", "high")):
                await asyncio.wait_for(self.bridge._execute_control_command(
                    self.update(99), kind, value, session_id="s-one",
                ), 2)
            await asyncio.wait_for(delivered.wait(), 2)
            self.assertFalse(release.is_set())
            self.assertEqual(self.items()[0]["status"], "delivered")
            self.assertEqual(self.starling.send_control.await_count, 2)
        finally:
            release.set()
            await worker

    async def test_ready_prefix_wakes_after_debounce_while_later_download_stalls(self):
        await self.receive(1, group="album")
        path = self.bridge._session_inbox("s-one") / "later.txt"
        self.bridge.state.claim_attachment(2, "s-one", str(path), "later.txt", "", 2,
                                           "album", file_id="slow", now=1000)
        entered, release, delivered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def blocked_download(bot, file_id, destination):
            entered.set()
            await release.wait()
            destination.write_bytes(b"later")
        self.bridge._save_telegram_file = blocked_download
        self.starling.before_send = delivered.set
        clock = [1000.1]
        with patch("starling.bot.time.time", side_effect=lambda: clock[0]):
            worker = asyncio.create_task(self.bridge._process_attachment_queue(self.application))
            try:
                await asyncio.wait_for(entered.wait(), 2)
                self.assertFalse(delivered.is_set())
                # An album is one message, but a stuck part holds it only so long.
                clock[0] = 1000.4
                with self.assertRaises(asyncio.TimeoutError):
                    await asyncio.wait_for(asyncio.shield(delivered.wait()), 0.8)
                clock[0] = 1031
                await asyncio.wait_for(delivered.wait(), 3)
                self.assertFalse(release.is_set())
            finally:
                release.set()
                await worker

    async def test_real_download_helper_preserves_permanent_bad_request(self):
        from telegram.error import BadRequest
        self.bot.get_file = AsyncMock(side_effect=BadRequest("wrong file identifier"))
        with patch("starling.bot.asyncio.sleep", new=AsyncMock()):
            await self.receive(1)
        self.assertEqual(self.items()[0]["status"], "failed")
        self.assertEqual(self.bot.get_file.await_count, 1)
        self.assertIn("file-001.txt", self.bot.messages[0].text)
        self.assertIsNotNone(self.bot.messages[0].reply_markup)

    async def test_intake_downloads_share_a_bounded_parallel_limit(self):
        entered, release = asyncio.Event(), asyncio.Event()
        active = peak = 0
        async def blocked_download(bot, file_id, destination):
            nonlocal active, peak
            active += 1
            peak = max(peak, active)
            if active >= 2:
                entered.set()
            try:
                await release.wait()
                destination.write_bytes(b"saved")
            finally:
                active -= 1
        self.bridge._save_telegram_file = blocked_download
        tasks = [asyncio.create_task(self.bridge.attachment(self.update(number), self.application))
                 for number in range(1, 21)]
        try:
            await asyncio.wait_for(entered.wait(), 2)
            await asyncio.sleep(0)
            self.assertGreaterEqual(peak, 2)
            self.assertLess(peak, len(tasks), "intake must not bypass the download limit")
        finally:
            release.set()
            await asyncio.gather(*tasks)
            await self.settle_workers()
        self.assertTrue(all(item["download_status"] == "ready" for item in self.items()))

    async def test_queued_owner_text_has_named_ack_and_no_attachment_summary(self):
        inspect = self.starling.inspect
        async def named(session_id):
            return {**await inspect(session_id), "title": "Рабочая сессия"}
        self.starling.inspect = named
        self.bridge.active_sessions_cache = [await named("s-one")]
        await self.receive(1)
        with patch("starling.bot.time.time", return_value=1001):
            await self.bridge._route_prompt(self.update(2), "s-one", "explain please")
            await asyncio.gather(*self.bridge.receipt_tasks)
        self.assertIn(self.bot.messages[-1].text, {"👀 → Рабочая сессия", "→ Рабочая сессия"})
        await self.drain(1010)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(len({item["receipt_message_id"] for item in self.items()}), 1)
        self.assertEqual(sum(message.text.startswith("📎") for message in self.bot.messages), 0)
        self.assertEqual([item["status"] for item in self.items()], ["delivered", "delivered"])
        self.assertEqual([prompt for _, prompt, _ in self.starling.calls],
                         ["Файл: " + self.items()[0]["path"] + "\n\nexplain please"])

    async def test_one_hundred_files_use_two_prompts_without_problem_cards(self):
        for number in range(1, 101):
            await self.receive(number, group=f"album-{(number - 1) // 10}")
        self.assertEqual(len(self.items()), 100)
        self.assertFalse(self.starling.calls)
        self.assertFalse(self.cards())
        await self.drain()
        await self.drain(1008)
        self.assertEqual(len(self.starling.calls), 2)
        paths = [f"Файл: {item['path']}" for item in self.items()]
        actual_paths = []
        for _, prompt, delivery_id in self.starling.calls:
            self.assertRegex(delivery_id, r"^[0-9a-f]{64}$")
            self.assertLessEqual(len(prompt.encode("utf-8")), 64 * 1024)
            chunk_paths = [line for line in prompt.splitlines() if line in paths]
            self.assertLessEqual(len(chunk_paths), 50)
            actual_paths.extend(chunk_paths)
        self.assertEqual(actual_paths, paths)
        self.assertTrue(all(item["status"] == "delivered" for item in self.items()))
        self.assertFalse(self.cards())
        self.assertEqual(sum(reaction == "👌" for _, reaction in self.bot.reactions), 100)

    async def test_saved_records_exist_before_send_and_captions_are_exact(self):
        captions = ["  Прочитай\r\nбез изменений  \n", "\t", "", "е\u0301 😀\n\n"]
        for number, caption in enumerate(captions, 1):
            await self.receive(number, caption=caption, group="one")
        items = self.items()
        self.assertEqual([item["caption"] for item in items], captions)
        self.assertEqual([item["telegram_message_id"] for item in items], [1, 2, 3, 4])
        self.assertEqual([item["media_group_id"] for item in items], ["one"] * 4)
        self.starling.before_send = lambda: self.assertEqual(len(self.items()), 4)
        await self.drain()
        prompt = self.starling.calls[0][1]
        for item, caption in zip(items, captions):
            self.assertIn(f"{caption}\nФайл: {item['path']}" if caption else f"Файл: {item['path']}", prompt)
        expected = [f"{item['caption']}\nФайл: {item['path']}" if item["caption"] else f"Файл: {item['path']}"
                    for item in items]
        self.assertEqual(prompt, "\n\n".join(expected))

    async def test_failed_delivery_retries_later_with_same_id_and_frozen_payload(self):
        await self.receive()
        self.starling.failures = 1
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "blocked")
        self.assertEqual(self.items()[0]["attempts"], 1)
        self.assertIn("поле ввода занято", self.items()[0]["last_error"])
        first_call = self.starling.calls[0]
        await self.receive(2, at=1004.1)
        await self.drain(1004.2)
        self.assertEqual(len(self.starling.calls), 1)
        await self.drain(1015)
        self.assertEqual(self.starling.calls[1], first_call)
        await self.drain(1020)
        self.assertEqual(self.items()[1]["status"], "delivered")
        self.assertNotEqual(self.starling.calls[-1][2], first_call[2])
        self.assertFalse(self.cards())

    async def test_restart_preserves_queue_metadata_summary_and_failed_delivery_identity(self):
        await self.receive(caption="  keep\r\n", group="album")
        self.starling.failures = 1
        await self.drain()
        before = self.items()
        batches = self.bridge.state.attachment_batches()
        self.bridge.state.set_setting("unrelated-setting", "preserved")
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.assertEqual(self.items(), before)
        self.assertEqual(self.bridge.state.attachment_batches(), batches)
        self.assertEqual(self.bridge.state.get_setting("unrelated-setting"), "preserved")
        await self.drain(1015)
        self.assertEqual(self.starling.calls[0], self.starling.calls[1])
        self.assertFalse(self.cards())
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_cancelled_send_waits_for_decision_after_restart(self):
        await self.receive(caption="  keep exactly\r\n")
        send = self.starling.send

        async def interrupted_send(session_id, text, *, delivery_id=None):
            await send(session_id, text, delivery_id=delivery_id)
            # The process loses the result after Claude may already have accepted it.
            raise asyncio.CancelledError()

        self.starling.send = interrupted_send
        with self.assertRaises(asyncio.CancelledError):
            await self.drain()
        self.assertEqual(self.items()[0]["status"], "inserting")
        self.assertEqual(self.items()[0]["attempts"], 1)
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.starling.send = send
        self.bridge.starling = self.starling
        await self.drain(1015)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual(self.items()[0]["status"], "uncertain")
        self.assertEqual(self.items()[0]["delivery_id"], self.starling.calls[0][2])
        self.assertEqual(len(self.cards()), 1)

    async def test_retry_button_delivers_before_backoff_expires(self):
        await self.receive()
        self.starling.failures = 3
        await self.drain()
        await self.drain(1005)
        await self.drain(1006)
        keyboard = self.cards()[0].reply_markup
        button = next(button for row in keyboard.inline_keyboard for button in row
                      if "Дослать сейчас" in button.text)
        update = self.update(99)
        update.callback_query = SimpleNamespace(
            data=button.callback_data, answer=AsyncMock(),
            edit_message_reply_markup=AsyncMock(),
        )
        with patch("starling.bot.time.time", return_value=1007):
            await self.bridge.callback(update, self.application)
            await self.settle_workers()
        self.assertEqual(len(self.starling.calls), 4)
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_failed_first_chunk_cannot_be_overtaken(self):
        for number in range(1, 56):
            await self.receive(number)
        self.starling.failures = 2
        await self.drain()
        await self.drain(1015)
        self.assertEqual(len(self.starling.calls), 2)
        self.assertEqual(self.starling.calls[0], self.starling.calls[1])
        self.assertTrue(all(item["status"] in {"pending", "blocked"} for item in self.items()))
        await self.drain(1040)
        await self.drain(1044)
        self.assertEqual(self.starling.calls[2], self.starling.calls[0])
        self.assertIn(self.items()[50]["path"], self.starling.calls[3][1])

    async def test_album_quiet_period_is_measured_from_latest_attachment(self):
        await self.receive(at=1000, group="album")
        await self.receive(2, at=1000.2, group="album")
        await self.drain(1000.4)
        self.assertFalse(self.starling.calls)
        await self.drain(1000.6)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual(len(self.bridge.state.attachment_batches()), 1)

    async def test_muted_bridge_keeps_pending_files_without_attempting_delivery(self):
        await self.receive()
        self.bridge.state.set_setting("muted", "1")
        await self.drain(1010, force=True)
        self.assertFalse(self.starling.calls)
        self.assertEqual(self.items()[0]["status"], "pending")
        self.bridge.state.set_setting("muted", "0")
        await self.drain(1011)
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_inbox_remains_storage_only(self):
        self.bridge._set_inbox_only("s-one", True)
        await self.receive()
        await self.drain()
        self.assertEqual(len(self.items()), 1)
        self.assertEqual(self.items()[0]["status"], "stored")
        self.assertFalse(self.starling.calls)
        self.assertIn("сохранено", self.bot.messages[0].text.lower())
        files = list(self.bridge._drop_inbox("s-one").iterdir())
        self.assertEqual(len(files), 1)
        self.assertEqual(files[0].read_bytes(), b"saved attachment")

    async def test_closed_question_answer_stays_unsent_until_explicit_transfer(self):
        self.bridge.state.set_owner_chat(100)
        route = {"kind": "question", "payload": {"event_id": "closed", "index": 0}, "chat_id": 100}
        item = self.bridge.state.claim_attachment(1, "s-one", "", "Ответ", "да", 1,
            file_id=None, kind="text", inbox_only=True, question_route=route)
        await self.bridge._deliver_question_inputs(self.bot, "s-one")
        self.assertEqual(self.items()[0]["status"], "failed")
        await self.drain()
        self.assertFalse(self.starling.calls)
        self.assertTrue(any("ответ не отправлен" in message.text for message in self.bot.messages))
        self.bridge.state.set_active_session("s-two")
        await self.bridge._run_action(self.update(99), "attachment_reassign", {"session_id": "s-one"})
        await self.settle_workers()
        await self.drain(force=True)
        self.assertEqual([call[:2] for call in self.starling.calls], [("s-two", "да")])
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertIsNone(self.items()[0]["question_route"])

    async def test_reply_to_closed_stopped_question_has_foreground_notice_and_transfer_summary(self):
        self.bridge.state.set_owner_chat(100)
        self.starling.sessions["s-one"] = False
        self.bridge._remember_question_route(900, {"session_id": "s-one", "event_id": "closed", "index": 0})
        update = self.update(1, reply_to=SimpleNamespace(message_id=900, text="Question"))
        await self.bridge._handle_user_text(update, "yes")
        self.assertEqual(self.items()[0]["status"], "failed")
        self.assertTrue(any("не отправлен" in message.text and "/queue" in message.text for message in self.bot.messages))
        await self.bridge._update_attachment_summaries(self.bot, reply_message=update.effective_message)
        card = self.bot.messages[-1]
        self.assertIn("Ответ не отправлен", card.text)
        self.assertTrue(any("текущую" in button.text for row in card.reply_markup.inline_keyboard for button in row))
        await self.drain()
        self.assertFalse(self.starling.calls)

    async def test_stopped_question_answer_has_transfer_card_and_can_reach_live_session(self):
        self.bridge.state.set_owner_chat(100)
        self.starling.sessions["s-one"] = False
        self.bridge.state.claim_attachment(1, "s-one", "", "Ответ", "yes", 1,
            file_id=None, kind="text", inbox_only=True,
            question_route={"payload": {"event_id": "stopped", "index": 0}})
        for at in (1004, 1009, 1014):
            await self.drain(at)
        self.assertFalse(self.starling.calls)
        card = self.bot.messages[-1]
        self.assertIn("остановлена", card.text)
        self.assertTrue(any("текущую" in button.text for row in card.reply_markup.inline_keyboard for button in row))
        self.bridge.state.set_active_session("s-two")
        await self.bridge._run_action(self.update(99), "attachment_reassign", {"session_id": "s-one"})
        await self.settle_workers()
        await self.drain(force=True)
        self.assertEqual([call[:2] for call in self.starling.calls], [("s-two", "yes")])

    async def test_waiting_control_retries_quietly_before_prolonged_failure(self):
        self.bridge.state.set_owner_chat(100)
        self.bridge.state.claim_attachment(1, "s-one", "", "Команда", '{"kind":"compact"}', 1,
            file_id=None, kind="control")
        delivery = self.bridge.state.prepare_attachment_delivery("s-one")
        self.bridge.state.start_attachment_delivery(delivery["id"])
        self.bridge.state.defer_control_delivery(delivery["id"], "Claude занят; команда ждёт")
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertFalse(any(message.reply_markup for message in self.bot.messages))
        self.assertEqual(self.items()[0]["status"], "pending")
        self.assertFalse(self.starling.calls)

    async def test_stopped_plain_text_queue_gets_visible_transfer_card(self):
        self.bridge.state.set_owner_chat(100)
        self.starling.sessions["s-one"] = False
        self.bridge.state.enqueue_attachment_text("s-one", "answer", telegram_message_id=1)
        for at in (1004, 1009, 1014):
            await self.drain(at)
        self.assertFalse(self.starling.calls)
        card = self.bot.messages[-1]
        self.assertIn("остановлена", card.text)
        self.assertTrue(any("текущую" in button.text for row in card.reply_markup.inline_keyboard for button in row))

    async def test_legacy_uncertain_head_is_actionable_via_queue_and_unblocks(self):
        self.bridge.state.set_owner_chat(100)
        batch = self.bridge.state.enqueue_attachment_text("s-one", "old", telegram_message_id=1)
        delivery = self.bridge.state.prepare_attachment_delivery("s-one")
        self.bridge.state.finish_attachment_delivery(delivery["id"], "unknown", uncertain=True)
        self.bridge.state.save_attachment_summary(batch, None, "old invisible summary")
        with self.bridge.state._db:
            self.bridge.state._db.execute("DELETE FROM settings WHERE key='attachment_queue_summary_migration_v1'")
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge.state.enqueue_attachment_text("s-one", "later", telegram_message_id=2)
        await self.drain(force=True)
        self.assertFalse(self.starling.calls)
        self.assertFalse(any(message.reply_markup and any(
            button.text == "Уже дошло" for row in message.reply_markup.inline_keyboard for button in row)
            for message in self.bot.messages))
        await self.bridge.queue(self.update(98), self.application)
        decision_card = next(message for message in self.bot.messages if message.reply_markup and any(
            button.text == "Уже дошло" for row in message.reply_markup.inline_keyboard for button in row))
        self.assertIn("В очереди 2", decision_card.text)
        count = len(self.bot.messages)
        await self.drain(1010, force=True)
        self.assertEqual(len(self.bot.messages), count)
        self.assertEqual(self.bridge.state.resolve_uncertain_attachment(delivery["id"], "delivered"), "s-one")
        await self.drain(1020, force=True)
        self.assertEqual([call[1] for call in self.starling.calls], ["later"])

    async def test_dead_receiver_stays_pending_and_can_be_reassigned(self):
        await self.receive()
        self.starling.sessions["s-one"] = False
        self.bridge.state.set_active_session("s-two")
        await self.drain()
        self.assertFalse(self.starling.calls)
        self.assertEqual(self.items()[0]["status"], "blocked")
        await self.bridge.queue(self.update(98), self.application)
        buttons = [b for row in self.bot.messages[-1].reply_markup.inline_keyboard for b in row]
        button = next(b for b in buttons if "текущ" in b.text.lower())
        update = self.update(99)
        update.callback_query = SimpleNamespace(
            data=button.callback_data, answer=AsyncMock(), edit_message_reply_markup=AsyncMock(),
        )
        with patch("starling.bot.time.time", return_value=1005):
            await self.bridge.callback(update, self.application)
            await self.settle_workers()
        await self.drain(1010)
        self.assertEqual(self.starling.calls[0][0], "s-two")
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_clear_requires_confirmation_and_preserves_files(self):
        await self.receive()
        stored = Path(self.items()[0]["path"])
        update = self.update(99)
        await self.bridge._run_action(update, "attachment_clear", {"session_id": "s-one"})
        self.assertEqual(self.items()[0]["status"], "pending")
        self.assertTrue(stored.exists())
        keyboard = self.bot.messages[-1].reply_markup
        actions = [self.bridge.state.consume_action(b.callback_data.removeprefix("action:"))
                   for row in keyboard.inline_keyboard for b in row
                   if b.callback_data.startswith("action:")]
        action, payload = next(a for a in actions if a and a[0] == "attachment_clear_confirm")
        await self.bridge._run_action(update, action, payload)
        self.assertTrue(stored.exists())
        await self.drain()
        self.assertFalse(self.starling.calls)
        self.assertFalse(self.bridge.state.attachment_batches(pending_only=True))

    async def test_clear_confirmation_preserves_new_uploads_and_never_resends_removed_paths(self):
        await self.receive()
        update = self.update(99)
        with patch("starling.bot.time.time", return_value=1001):
            await self.bridge._run_action(update, "attachment_clear", {"session_id": "s-one"})
        keyboard = self.bot.messages[-1].reply_markup
        token = keyboard.inline_keyboard[0][0].callback_data.removeprefix("action:")
        await self.receive(2, at=1002)
        old_path, new_path = [item["path"] for item in self.items()]
        self.starling.failures = 1
        await self.drain(1006)
        self.assertIn(old_path, self.starling.calls[0][1])
        # The implementation may isolate the confirmation boundary before sending.
        with patch("starling.bot.time.time", return_value=1007):
            action, payload = self.bridge.state.consume_action(token)
            await self.bridge._run_action(update, action, payload)
        await self.drain(1020)
        self.assertEqual(self.starling.calls[-1][1], "Файл: " + new_path)
        self.assertNotEqual(self.starling.calls[-1][2], self.starling.calls[0][2])
        self.assertTrue(Path(old_path).exists())
        self.assertTrue(Path(new_path).exists())

    async def test_retry_button_remains_usable_after_same_error_repeats(self):
        await self.receive()
        self.starling.failures = 4
        await self.drain()
        await self.drain(1005)
        await self.drain(1006)
        for at in (1007, 1008):
            keyboard = self.cards()[0].reply_markup
            button = next(b for row in keyboard.inline_keyboard for b in row
                          if b.text == "Дослать сейчас")
            update = self.update(99)
            update.callback_query = SimpleNamespace(
                data=button.callback_data, answer=AsyncMock(),
                edit_message_reply_markup=AsyncMock(),
            )
            with patch("starling.bot.time.time", return_value=at):
                await self.bridge.callback(update, self.application)
                await self.settle_workers()
        self.assertEqual(len(self.starling.calls), 5)
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_same_album_late_arrival_keeps_summary_and_frozen_retry(self):
        await self.receive(group="album")
        self.starling.failures = 1
        await self.drain()
        original_call = self.starling.calls[0]
        await self.receive(2, at=1005, group="album")
        await self.drain(1015)
        self.assertEqual(self.starling.calls[1], original_call)
        self.assertEqual(len(self.starling.calls), 3)
        self.assertNotIn(self.items()[1]["path"], self.starling.calls[1][1])
        self.assertIn(self.items()[1]["path"], self.starling.calls[2][1])
        self.assertFalse(self.cards())

    async def test_transfer_appends_after_recipient_queue_and_before_future_uploads(self):
        await self.receive(1)
        await self.receive(2)
        self.starling.failures = 1
        await self.drain()
        self.bridge.state.set_active_session("s-two")
        await self.receive(3, at=1005)
        self.bridge.state.reassign_attachments("s-one", "s-two")
        await self.receive(4, at=1006)
        self.starling.calls.clear()
        await self.drain(1010)
        await self.drain(1014)
        by_message = {item["telegram_message_id"]: f"Файл: {item['path']}" for item in self.items()}
        paths = set(by_message.values())
        actual = [line for _, prompt, _ in self.starling.calls
                  for line in prompt.splitlines() if line in paths]
        self.assertEqual(actual, [by_message[n] for n in (3, 1, 2, 4)])
        self.assertTrue(all(call[0] == "s-two" for call in self.starling.calls))

    async def test_partial_transfer_summary_identifies_original_recipient(self):
        for number in range(1, 56):
            await self.receive(number)
        send = self.starling.send

        async def stop_after_first_chunk(session_id, text, *, delivery_id=None):
            await send(session_id, text, delivery_id=delivery_id)
            self.starling.sessions[session_id] = False

        self.starling.send = stop_after_first_chunk
        await self.drain()
        self.assertEqual(sum(item["status"] == "delivered" for item in self.items()), 50)
        self.starling.send = send
        self.bridge.state.set_active_session("s-two")
        with patch("starling.bot.time.time", return_value=1005):
            await self.bridge._run_action(
                self.update(99), "attachment_reassign", {"session_id": "s-one"},
            )
            await self.settle_workers()
        self.assertTrue(all(item["status"] == "delivered" for item in self.items()))
        await self.drain(1008)  # Coalesced summary observes the edit frequency limit.
        self.assertIn("s-one", self.bot.messages[0].text)
        self.assertIn("s-two", self.bot.messages[0].text)
        self.assertEqual(self.bridge.state.route_for_message(self.bot.messages[0].message_id), "s-one")
        self.assertTrue(any(self.bridge.state.route_for_message(message.message_id) == "s-two"
                            for message in self.bot.messages if message.message_id not in self.bot.deleted))

    async def test_receiver_missing_from_starling_can_still_be_reassigned(self):
        await self.receive()
        inspect = self.starling.inspect

        async def missing(session_id):
            if session_id == "s-one":
                raise StarlingError("Session not found: s-one")
            return await inspect(session_id)

        self.starling.inspect = missing
        self.starling.sessions.pop("s-one")
        self.bridge.state.set_active_session("s-two")
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "blocked")
        await self.bridge.queue(self.update(98), self.application)
        buttons = [b for row in self.bot.messages[-1].reply_markup.inline_keyboard for b in row]
        self.assertTrue(any("текущ" in b.text.lower() for b in buttons))
        with patch("starling.bot.time.time", return_value=1005):
            await self.bridge._run_action(
                self.update(99), "attachment_reassign", {"session_id": "s-one"},
            )
            await self.settle_workers()
        self.assertEqual(self.starling.calls[0][0], "s-two")
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_off_during_inspection_prevents_pending_delivery(self):
        await self.receive()
        inspect = self.starling.inspect

        async def mute_during_inspect(session_id):
            self.bridge.state.set_setting("muted", "1")
            return await inspect(session_id)

        self.starling.inspect = mute_during_inspect
        await self.drain()
        self.assertFalse(self.starling.calls)
        self.assertEqual(self.items()[0]["status"], "pending")

    async def test_queue_lists_pending_names_by_receiver_with_retry_and_clear(self):
        await self.receive()
        self.bridge.state.set_active_session("s-two")
        await self.receive(2)
        await self.bridge.queue(self.update(99), self.application)
        reports = self.bot.messages[-2:]
        self.assertIn("s-one", reports[0].text)
        self.assertIn("file-001.txt", reports[0].text)
        self.assertIn("s-two", reports[1].text)
        self.assertIn("file-002.txt", reports[1].text)
        for report in reports:
            labels = [b.text for row in report.reply_markup.inline_keyboard for b in row]
            self.assertIn("Дослать сейчас", labels)
            self.assertIn("Очистить очередь", labels)

    async def test_global_work_view_commands_and_legacy_override_migration(self):
        update = self.update()
        async def command(*args):
            await self.bridge.work_view(update, SimpleNamespace(args=args))

        self.assertFalse(self.bridge.state.work_view_enabled())
        await command()
        self.assertTrue(self.bridge.state.work_view_enabled())
        await command("off")
        self.assertFalse(self.bridge.state.work_view_enabled())
        await command("on")
        await command("all", "off")
        self.assertEqual(self.bot.messages[-1].text, tr("bridge.work_view.usage"))
        self.bridge.state.set_setting("work_view:s-one", "0")
        restarted = Bridge(self.config)
        self.addCleanup(restarted.state.close)
        self.assertIsNone(restarted.state.get_setting("work_view:s-one"))
        self.assertTrue(restarted.state.work_view_enabled())

    async def test_status_and_why_report_fifo_blocker_with_one_probe(self):
        self.bridge.state.enqueue_attachment_text("s-one", "first", now=1000)
        delivery = self.bridge.state.prepare_attachment_delivery("s-one", now=1001)
        self.bridge.state.finish_attachment_delivery(
            delivery["id"], "Prompt journal is unavailable; prompt was not sent", now=1001,
        )
        self.bridge.state.enqueue_attachment_text("s-one", "second", now=1002)
        self.bridge.state.enqueue_attachment_text("s-two", "another session", now=900)
        await self.bridge.status(self.update(98), self.application)
        status = self.bot.messages[-1]
        self.assertIn("2, с 1970-01-01 00:16 UTC", status.text)
        self.assertIn("ждёт журнал Claude", status.text)
        self.assertEqual([b.text for row in status.reply_markup.inline_keyboard for b in row],
                         ["Отправить пробное"])

        await self.bridge.queue(self.update(99), self.application)
        button = next(b for row in self.bot.messages[-2].reply_markup.inline_keyboard
                      for b in row if b.text == "Почему не уходит?")
        update = self.update(100)
        update.callback_query = SimpleNamespace(data=button.callback_data, answer=AsyncMock())
        update.effective_user.id = 2
        message_count = len(self.bot.messages)
        await self.bridge.callback(update, self.application)
        self.assertEqual(len(self.bot.messages), message_count)
        update.effective_user.id = 1
        await self.bridge.callback(update, self.application)
        why = self.bot.messages[-1]
        self.assertIn("Очередь сессии «s-one»", why.text)
        self.assertIn("ждёт журнал Claude", why.text)
        self.assertEqual(len(why.reply_markup.inline_keyboard), 1)

        await self.click_attachment("", at=1001.1, button=why.reply_markup.inline_keyboard[0][0])
        self.assertEqual(self.starling.calls[0][2], delivery["id"])
        self.assertTrue(all(row["status"] == "delivered" for row in self.items() if row["session_id"] == "s-one"))
        self.assertEqual(self.items()[-1]["status"], "pending")

    async def test_diagnostic_clear_keeps_messages_added_after_status(self):
        self.bridge.state.set_setting("muted", "1")
        self.bridge.state.enqueue_attachment_text("s-one", "before status")
        await self.bridge.status(self.update(98), self.application)
        status = self.bot.messages[-1]
        clear = status.reply_markup.inline_keyboard[0][0]
        self.assertEqual(clear.text, "Снять с очереди")
        self.bridge.state.enqueue_attachment_text("s-one", "after status")
        await self.click_attachment("", at=time.time(), button=clear)
        confirm = self.bot.messages[-1].reply_markup.inline_keyboard[0][0]
        self.assertEqual(confirm.text, "Да, очистить")
        await self.click_attachment("", at=time.time(), button=confirm)
        self.assertEqual([row["removed"] for row in self.items()], [1, 0])

    async def test_diagnostic_token_tracks_head_and_error_across_status_changes(self):
        self.bridge.state.set_setting("muted", "1")
        self.bridge.state.enqueue_attachment_text("s-one", "waiting")
        head = self.items()[0]
        _, first = self.bridge._queue_diagnostic("s-one")
        with self.bridge.state._db:
            self.bridge.state._db.execute(
                "UPDATE attachment_queue SET status='inserting' WHERE id=?", (head["id"],),
            )
        await self.click_attachment("", at=time.time(), button=first.inline_keyboard[0][0])
        self.assertEqual(self.bot.messages[-1].reply_markup.inline_keyboard[0][0].text, "Да, очистить")

        with self.bridge.state._db:
            self.bridge.state._db.execute("UPDATE attachment_queue SET status='blocked' WHERE id=?", (head["id"],))
        _, second = self.bridge._queue_diagnostic("s-one")
        with self.bridge.state._db:
            self.bridge.state._db.execute(
                "UPDATE attachment_queue SET last_error='new reason' WHERE id=?", (head["id"],),
            )
        await self.click_attachment("", at=time.time(), button=second.inline_keyboard[0][0])
        self.assertEqual(self.bot.messages[-1].text, tr("bridge.queue.diagnostic.changed"))

    async def test_status_explains_outgoing_unknown_without_retrying_it(self):
        delivery_id = self.bridge.state.enqueue_delivery(
            "s-one", "response:1", {"parts": [{"kind": "plain", "status": "unknown", "text": "answer"}]},
        )
        self.bridge.state.update_delivery(delivery_id, status="unknown")
        await self.bridge.status(self.update(98), self.application)
        status = self.bot.messages[-1]
        self.assertIn("В Telegram ждут ответы: 1", status.text)
        self.assertIn("Telegram не подтвердил доставку", status.text)
        button = status.reply_markup.inline_keyboard[0][0]
        self.assertEqual(button.callback_data, f"delivery-skip:{delivery_id}")
        self.assertEqual(self.bridge.state.delivery(delivery_id)["status"], "unknown")

    async def test_status_keeps_the_stopped_recipient_when_its_queue_is_waiting(self):
        self.starling.sessions["s-one"] = False
        self.bridge.state.enqueue_attachment_text("s-one", "waiting")
        await self.bridge.status(self.update(98), self.application)
        status = self.bot.messages[-1]
        self.assertIn("Сессия остановлена или недоступна", status.text)
        self.assertEqual(status.reply_markup.inline_keyboard[0][0].text, "Снять с очереди")
        self.assertEqual(self.bridge.state.active_session(), "s-one")

    async def test_telegram_summary_failure_does_not_lose_saved_files(self):
        from telegram.error import TelegramError

        send_message = self.bot.send_message
        self.bot.send_message = AsyncMock(side_effect=TelegramError("offline"))
        await self.receive()
        self.assertEqual(len(self.items()), 1)
        self.assertTrue(Path(self.items()[0]["path"]).exists())
        self.bot.send_message = send_message
        await self.drain()
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertEqual(len(self.bot.messages), 1)

    async def test_multibyte_caption_batches_obey_byte_limit(self):
        for number in range(1, 51):
            await self.receive(number, caption="😀" * 1000)
        for at in (1004, 1008):
            await self.drain(at)
        self.assertGreater(len(self.starling.calls), 2)
        self.assertTrue(all(len(call[1].encode("utf-8")) <= 64 * 1024 for call in self.starling.calls))
        self.assertTrue(all(item["status"] == "delivered" for item in self.items()))

    async def make_uncertain(self, *, summary=True):
        await self.receive(caption="  exact caption\r\n", group="album")
        if not summary:
            # Simulate an upload whose initial summary was never dispatched.
            batch_id = self.items()[0]["batch_id"]
            self.bridge.state.save_attachment_summary(batch_id, None, None, now=1000)
            self.bot.messages.clear()
        async def refused(session_id, text, *, delivery_id=None):
            self.starling.calls.append((session_id, text, delivery_id))
            raise StarlingError("A previous exact delivery may have pasted without acceptance proof; refusing duplicate paste")
        with patch.object(self.starling, "send", side_effect=refused):
            await self.drain(1004)
        return self.items()[0]["delivery_id"]

    async def click_attachment(self, label, *, at=1010, button=None):
        if button is None:
            button = next(b for row in self.cards()[0].reply_markup.inline_keyboard
                          for b in row if b.text == label)
        update = self.update(99)
        update.callback_query = SimpleNamespace(data=button.callback_data, answer=AsyncMock())
        with patch("starling.bot.time.time", return_value=at):
            await self.bridge.callback(update, self.application)
            await self.settle_workers()
        return update

    async def test_uncertain_refusal_holds_later_file_and_text_until_resolved(self):
        delivery_id = await self.make_uncertain()
        self.assertEqual(self.items()[0]["status"], "uncertain")
        self.assertEqual(self.bridge.state.uncertain_attachment_deliveries(self.items()[0]["batch_id"])[0]["id"], delivery_id)
        self.assertEqual(self.bridge.state.pending_attachment_sessions(), [])
        # Wake only to check the receipt. No retry can pass the uncertain head.
        self.assertEqual(self.bridge.state.attachment_next_wake("s-one", now=1010), 1015)
        await self.receive(2, at=1005, group="album")
        self.bridge.state.enqueue_attachment_text("s-one", "later text", now=1005)
        self.assertTrue(self.bridge.state.has_pending_attachments("s-one"))
        for at in (1010, 1100, 2000):
            await self.drain(at, force=True)
            with patch("starling.bot.time.time", return_value=at):
                await self.bridge._run_action(self.update(99), "attachment_retry", {"session_id": "s-one"})
                await self.settle_workers()
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual([row["status"] for row in self.items()], ["uncertain", "pending", "pending"])
        self.assertEqual(self.items()[0]["delivery_id"], delivery_id)
        self.assertEqual([b.text for row in self.cards()[0].reply_markup.inline_keyboard for b in row],
                         ["Дослать заново", "Уже дошло", "Убрать", "Почему не уходит?"])
        self.assertEqual(self.bridge.state.attachment_next_wake("s-one", now=2001), 2006)
        self.assertIsNone(self.bridge.state.attachment_next_wake("s-one", now=3000))

    async def test_several_uncertain_rows_follow_queue_order_and_name_their_file(self):
        positions = {"late": (9, "b.png"), "early": (2, "a.png")}
        with patch.object(self.bridge.state, "attachment_delivery_position",
                          side_effect=lambda delivery_id: positions[delivery_id]):
            rows = self.bridge._uncertain_attachment_buttons([{"id": "late"}, {"id": "early"}])
        self.assertEqual([button.text for button in rows[0]],
                         ["Дослать заново · a.png", "Уже дошло · a.png", "Убрать · a.png"])
        self.assertEqual(rows[1][0].text, "Дослать заново · b.png")
        action, payload = self.bridge.state.consume_action(rows[0][1].callback_data.removeprefix("action:"))
        self.assertEqual((action, payload["delivery_id"], payload["choice"]),
                         ("attachment_resolve", "early", "delivered"))

    async def test_uncertain_creates_one_card_and_repeated_polls_do_not_edit_it(self):
        await self.make_uncertain()
        self.assertEqual(len(self.cards()), 1)
        card = self.cards()[0]
        self.assertIn("Исход вставки неизвестен", card.text)
        self.assertEqual([b.text for row in card.reply_markup.inline_keyboard for b in row],
                         ["Дослать заново", "Уже дошло", "Убрать", "Почему не уходит?"])
        edits_before = [edit for edit in self.bot.edits if edit[0] == card.message_id]
        for at in (1010, 1100, 2000):
            await self.drain(at)
        self.assertEqual(self.cards(), [card])
        self.assertEqual([edit for edit in self.bot.edits if edit[0] == card.message_id], edits_before)

    async def test_uncertain_without_summary_creates_one_budgeted_card(self):
        await self.make_uncertain(summary=False)
        await self.drain(1020)
        self.assertEqual(len(self.cards()), 1)
        self.assertIn("Нужна проверка", self.cards()[0].text)

    async def test_uncertain_resend_new_receipt_exact_rows_and_payload_and_stale_buttons(self):
        old_id = await self.make_uncertain()
        original = self.starling.calls[0]
        old_buttons = list(self.cards()[0].reply_markup.inline_keyboard[0])
        await self.receive(2, at=1005, group="album")
        await self.click_attachment("Дослать заново", button=old_buttons[0])
        self.assertEqual(self.starling.calls[1][:2], original[:2])
        self.assertNotEqual(self.starling.calls[1][2], old_id)
        self.assertNotEqual(self.items()[0]["delivery_id"], self.items()[1]["delivery_id"])
        before = self.items()
        call_count = len(self.starling.calls)
        for button in old_buttons:
            update = await self.click_attachment("", at=1020, button=button)
            self.assertEqual(update.callback_query.answer.call_args.args[0], "Кнопка устарела")
        self.assertEqual(self.items(), before)
        self.assertEqual(len(self.starling.calls), call_count)
        self.assertIsNone(self.bridge.state.resolve_uncertain_attachment(old_id, "remove"))

    async def test_uncertain_already_delivered_does_not_send_again(self):
        old_id = await self.make_uncertain()
        await self.click_attachment("Уже дошло")
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertEqual(len(self.starling.calls), 1)
        self.assertFalse(self.cards())
        self.assertIn("Решение сохранено", self.bot.messages[-1].text)
        self.assertIsNone(self.bridge.state.resolve_uncertain_attachment(old_id, "resend"))
        self.assertTrue(self.bot.deleted)

    async def test_uncertain_remove_keeps_files_and_does_not_touch_other_delivery(self):
        old_id = await self.make_uncertain()
        original = self.items()[0]
        self.bridge.state.enqueue_attachment("s-two", "/other", "other", "", now=1005)
        other = self.bridge.state.attachment_items(session_id="s-two")
        await self.click_attachment("Убрать")
        self.assertTrue(self.items()[0]["removed"])
        self.assertTrue(Path(original["path"]).is_file())
        self.assertEqual(self.bridge.state.attachment_items(session_id="s-two"), other)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertIsNone(self.bridge.state.resolve_uncertain_attachment(old_id, "delivered"))

    async def test_uncertain_restart_and_pruning_preserve_state_card_and_buttons(self):
        await self.make_uncertain()
        before = self.items()
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge.state.prune_attachment_history(now=1004 + 40 * 86400)
        self.assertEqual(self.items(), before)
        await self.drain(1010, force=True)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual(len(self.cards()), 1)
        await self.click_attachment("Уже дошло", at=1020)
        self.assertEqual(self.items()[0]["status"], "delivered")

    async def test_uncertain_again_replaces_buttons_even_with_identical_card_text(self):
        old_id = await self.make_uncertain()
        old_text = self.cards()[0].text
        async def refused(session_id, text, *, delivery_id=None):
            self.starling.calls.append((session_id, text, delivery_id))
            raise StarlingError("A previous exact delivery may have pasted without acceptance proof; refusing duplicate paste")
        with patch.object(self.starling, "send", side_effect=refused):
            await self.click_attachment("Дослать заново")
        await self.drain(1020)
        self.assertEqual(self.cards()[0].text, old_text)
        self.assertNotEqual(self.items()[0]["delivery_id"], old_id)
        await self.click_attachment("Уже дошло", at=1030)
        self.assertEqual(self.items()[0]["status"], "delivered")
        self.assertEqual(len(self.starling.calls), 2)

    async def test_uncertain_transfer_preserves_barrier_and_original_session_notice(self):
        await self.make_uncertain()
        self.starling.sessions["s-one"] = False
        self.bridge.state.set_active_session("s-two")
        self.bridge.state.enqueue_attachment("s-two", "/existing", "existing", "", now=1005)
        with patch("starling.bot.time.time", return_value=1010):
            await self.bridge._run_action(self.update(99), "attachment_reassign", {"session_id": "s-one"})
            await self.settle_workers()
        self.assertEqual(self.items()[-1]["status"], "uncertain")
        self.assertEqual(self.items()[-1]["session_id"], "s-two")
        self.assertIn("«s-one»", self.cards()[0].text)
        self.assertEqual([call[1] for call in self.starling.calls[1:]], ["Файл: /existing"])
        await self.click_attachment("Дослать заново", at=1020)
        self.assertEqual(self.starling.calls[-1][0], "s-two")
        self.assertEqual(self.starling.calls[-1][1], self.starling.calls[0][1])
        self.assertNotEqual(self.starling.calls[-1][2], self.starling.calls[0][2])

    async def test_transient_then_transferred_uncertain_names_actual_destination(self):
        await self.receive()
        self.starling.failures = 1
        await self.drain(1004)
        self.starling.sessions["s-one"] = False
        self.bridge.state.set_active_session("s-two")
        async def refused(session_id, text, *, delivery_id=None):
            self.starling.calls.append((session_id, text, delivery_id))
            raise StarlingError("may have pasted without acceptance proof")
        with patch.object(self.starling, "send", side_effect=refused), patch("starling.bot.time.time", return_value=1010):
            await self.bridge._run_action(self.update(99), "attachment_reassign", {"session_id": "s-one"})
            await self.settle_workers()
        await self.drain(1020)
        self.assertEqual(self.items()[0]["status"], "uncertain")
        self.assertIn("«s-two»", self.cards()[0].text)
        self.assertNotIn("«s-one»", self.cards()[0].text)

    async def test_reassign_does_not_reset_existing_target_receipt_backoff(self):
        await self.receive()
        self.bridge.state.enqueue_attachment("s-two", "/target", "target", "", now=1001)
        self.starling.failures = 2
        await self.drain(1004)
        target = self.bridge.state.prepare_attachment_delivery("s-two", now=1005)
        self.bridge.state.reassign_attachments("s-one", "s-two")
        self.assertEqual(self.bridge.state.attachment_next_wake("s-two", now=1004), 1004.5)
        self.assertEqual(self.bridge.state.prepare_attachment_delivery("s-two", now=1005), target)

    async def test_uncertain_decision_is_atomic_across_two_database_connections(self):
        old_id = await self.make_uncertain()
        second = StateStore(self.bridge.state._path)
        try:
            self.assertEqual(self.bridge.state.resolve_uncertain_attachment(old_id, "resend"), "s-one")
            new_id = self.items()[0]["delivery_id"]
            for choice in ("resend", "delivered", "remove"):
                self.assertIsNone(second.resolve_uncertain_attachment(old_id, choice))
            self.assertEqual(self.items()[0]["delivery_id"], new_id)
            self.assertEqual(self.items()[0]["status"], "pending")
            self.assertFalse(self.items()[0]["removed"])
        finally:
            second.close()

    async def test_owner_refusals_retry_with_bounded_backoff_and_one_problem_card(self):
        await self.receive()
        at = 1004
        delays = []
        async def refused(session_id, text, *, delivery_id=None):
            self.starling.calls.append((session_id, text, delivery_id))
            errors = ["Claude input is not empty", "modal dialog", "Claude input is not empty"]
            raise StarlingError(errors[(len(self.starling.calls) - 1) % len(errors)] + "; prompt was not sent")
        with patch.object(self.starling, "send", side_effect=refused):
            for _ in range(10):
                await self.drain(at)
                item = self.items()[0]
                self.assertEqual(item["status"], "blocked")
                due = self.bridge.state.attachment_next_wake("s-one", now=at)
                delays.append(due - at)
                count = len(self.starling.calls)
                await self.drain(due - 0.01)
                self.assertEqual(len(self.starling.calls), count)
                at = due
        self.assertEqual(delays, [.5, 1, 2, 3, 3, 3, 3, 3, 3, 3])
        self.assertEqual(len(self.cards()), 1)
        self.assertEqual(len({call[2] for call in self.starling.calls}), 1)




# Verbatim CREATE TABLE statements from 1a42699 state.py.
LEGACY_SCHEMA = '\n            CREATE TABLE IF NOT EXISTS settings (\n                key TEXT PRIMARY KEY,\n                value TEXT NOT NULL\n            );\n            CREATE TABLE IF NOT EXISTS routes (\n                telegram_message_id INTEGER PRIMARY KEY,\n                session_id TEXT NOT NULL,\n                created_at REAL NOT NULL\n            );\n            CREATE TABLE IF NOT EXISTS cursors (\n                session_id TEXT PRIMARY KEY,\n                claude_session_id TEXT,\n                transcript_path TEXT,\n                byte_offset INTEGER NOT NULL DEFAULT 0,\n                last_status TEXT,\n                pending INTEGER NOT NULL DEFAULT 0,\n                updated_at REAL NOT NULL\n            );\n            CREATE TABLE IF NOT EXISTS live_cursors (\n                session_id TEXT PRIMARY KEY,\n                claude_session_id TEXT,\n                transcript_path TEXT NOT NULL,\n                byte_offset INTEGER NOT NULL,\n                updated_at REAL NOT NULL\n            );\n            CREATE TABLE IF NOT EXISTS processed_updates (\n                update_id INTEGER PRIMARY KEY,\n                processed_at REAL NOT NULL\n            );\n            CREATE TABLE IF NOT EXISTS action_tokens (\n                token TEXT PRIMARY KEY,\n                action TEXT NOT NULL,\n                payload TEXT NOT NULL,\n                expires_at REAL NOT NULL,\n                group_id TEXT\n            );\n            CREATE TABLE IF NOT EXISTS pending_questions (\n                event_id TEXT PRIMARY KEY,\n                session_id TEXT,\n                payload TEXT NOT NULL,\n                updated_at REAL NOT NULL\n            );\n            CREATE TABLE IF NOT EXISTS delivered_events (\n                event_id TEXT PRIMARY KEY,\n                delivered_at REAL NOT NULL\n            );\n            '


class AttachmentStateTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "state.db"
        self.state = StateStore(self.path)
        self.addCleanup(lambda: self.state.close())

    def claim(self, number=1, session="s", **kwargs):
        return self.state.claim_attachment(
            number, session, f"/inbox/{number}.txt", f"{number}.txt", "  caption\r\n\t",
            number, "album", file_id=f"tg-{number}", now=100, **kwargs,
        )

    def test_explicit_move_releases_legacy_unrouted_reply(self):
        row = self.state.claim_attachment(1, "", "", "Текст", "reply", 1,
            file_id=None, kind="text", inbox_only=True, reply_to_message_id=99)
        self.state.reassign_attachments("", "s")
        moved = self.state.attachment_for_message(1)
        self.assertFalse(moved["inbox_only"])
        self.assertIsNone(moved["reply_to_message_id"])
        self.assertEqual(self.state.prepare_attachment_delivery("s")["prompt"], "reply")

    def test_closed_answer_is_retained_without_becoming_prompt_or_fifo_barrier(self):
        row = self.state.claim_attachment(1, "s", "", "Ответ", "да", 1,
            file_id=None, kind="text", inbox_only=True,
            question_route={"payload": {"event_id": "closed"}})
        self.state.release_question_input(row["id"])
        self.state.enqueue_attachment_text("s", "next", telegram_message_id=2)
        self.assertEqual(self.state.attachment_for_message(1)["status"], "failed")
        self.assertEqual(self.state.prepare_attachment_delivery("s")["prompt"], "next")
        self.state.reassign_attachments("s", "live")
        moved = self.state.attachment_for_message(1)
        self.assertFalse(moved["inbox_only"])
        self.assertIsNone(moved["question_route"])
        self.assertEqual(moved["status"], "pending")

    def test_control_delivery_is_standalone_fifo_and_survives_retry(self):
        self.state.enqueue_attachment_text("s", "before", telegram_message_id=1)
        self.state.claim_attachment(2, "s", "", "Команда", '{"kind":"model"}', 2,
            file_id=None, kind="control")
        self.state.enqueue_attachment_text("s", "after", telegram_message_id=3)
        before = self.state.prepare_attachment_delivery("s")
        self.assertEqual(before["prompt"], "before")
        self.state.start_attachment_delivery(before["id"])
        self.state.finish_attachment_delivery(before["id"])
        control = self.state.prepare_attachment_delivery("s")
        self.assertEqual(control["kind"], "control")
        self.assertEqual(control["prompt"], '{"kind":"model"}')
        self.assertEqual(self.state.prepare_attachment_delivery("s"), control)
        self.state.start_attachment_delivery(control["id"])
        self.state.finish_attachment_delivery(control["id"])
        self.assertEqual(self.state.prepare_attachment_delivery("s")["prompt"], "after")

    def test_control_proven_unsent_wait_retries_without_uncertainty(self):
        self.state.claim_attachment(1, "s", "", "Команда", '{"kind":"compact"}', 1,
            file_id=None, kind="control")
        delivery = self.state.prepare_attachment_delivery("s")
        self.state.start_attachment_delivery(delivery["id"])
        with patch("starling.state.time.time", return_value=100):
            self.state.defer_control_delivery(delivery["id"], "Claude занят", delay=2)
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=101))
        self.assertIsNone(self.state.attachment_queue_blocker("s"))
        retry = self.state.prepare_attachment_delivery("s", now=102)
        self.assertEqual(retry["id"], delivery["id"])
        self.assertEqual(retry["attempts"], 1)

    def test_interrupted_control_waits_for_explicit_decision_after_restart(self):
        self.state.claim_attachment(1, "s", "", "Команда", '{"kind":"compact"}', 1,
            file_id=None, kind="control")
        delivery = self.state.prepare_attachment_delivery("s")
        self.state.start_attachment_delivery(delivery["id"])
        self.state.close()
        self.state = StateStore(self.path)
        self.state.recover_attachment_insertions()
        self.assertIsNone(self.state.prepare_attachment_delivery("s", force=True))
        self.assertEqual(self.state.attachment_queue_blocker("s")["delivery_id"], delivery["id"])
        self.assertEqual(self.state.resolve_uncertain_attachment(delivery["id"], "resend"), "s")
        retry = self.state.prepare_attachment_delivery("s")
        self.assertEqual(retry["kind"], "control")
        self.assertEqual(retry["prompt"], '{"kind":"compact"}')
        self.assertNotEqual(retry["id"], delivery["id"])

    def test_legacy_uncertain_without_delivery_gets_actionable_receipt(self):
        batch = self.state.enqueue_attachment_text("s", "old", telegram_message_id=1)
        with self.state._db:
            self.state._db.execute("UPDATE attachment_queue SET status='uncertain' WHERE telegram_message_id=1")
            self.state._db.execute("DELETE FROM settings WHERE key='attachment_queue_summary_migration_v1'")
        # An existing visible card may be refreshed once on legacy migration.
        self.state.save_attachment_summary(batch, 123, "old")
        self.state.close()
        self.state = StateStore(self.path)
        delivery = self.state.uncertain_attachment_deliveries(batch)[0]
        self.assertEqual(self.state.attachment_batches(dirty_only=True)[0]["id"], batch)
        self.assertEqual(self.state.resolve_uncertain_attachment(delivery["id"], "resend"), "s")
        self.assertEqual(self.state.prepare_attachment_delivery("s")["prompt"], "old")

    def test_intent_and_claim_roll_back_together_on_insert_failure(self):
        enqueue = self.state._enqueue_attachment

        def fail_after_insert(*args, **kwargs):
            enqueue(*args, **kwargs)
            raise RuntimeError("process failed before transaction commit")

        with patch.object(self.state, "_enqueue_attachment", side_effect=fail_after_insert):
            with self.assertRaises(RuntimeError):
                self.claim()
        self.assertFalse(self.state.update_processed(1))
        self.assertEqual(self.state.attachment_items(), [])
        self.assertIsNotNone(self.claim())

    def test_restart_recovers_intent_with_exact_metadata_and_dedupes(self):
        row = self.claim()
        self.state.close()
        self.state = StateStore(self.path)
        self.assertTrue(self.state.update_processed(1))
        self.assertEqual(self.state.pending_attachment_downloads(now=101), [row])
        self.assertEqual(row["caption"], "  caption\r\n\t")
        self.assertEqual(row["file_id"], "tg-1")
        self.assertEqual(row["media_group_id"], "album")
        self.assertIsNone(self.claim())
        self.assertEqual(len(self.state.attachment_items()), 1)

    def test_failed_download_retries_and_blocks_later_ready_items(self):
        row = self.claim()
        self.state.start_attachment_download(row["id"], now=100)
        self.state.finish_attachment_download(row["id"], "telegram unavailable", now=100)
        self.state.enqueue_attachment("s", "/later", "later", "", 2, now=101)
        self.assertEqual(self.state.pending_attachment_downloads(now=100.4), [])
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=120, force=True))
        self.assertEqual(self.state.pending_attachment_downloads(now=100.5)[0]["label"], "1.txt")
        self.state.finish_attachment_download(row["id"], now=111)
        self.assertEqual(self.state.prepare_attachment_delivery("s", now=120)["prompt"],
                         "  caption\r\n\t\nФайл: /inbox/1.txt\n\nФайл: /later")

    def test_inbox_stores_durable_intent_and_never_prepares_claude_delivery(self):
        row = self.claim(inbox_only=True)
        self.state.finish_attachment_download(row["id"], now=110)
        self.assertEqual(self.state.attachment_items()[0]["status"], "stored")
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=120, force=True))
        self.assertEqual(self.state.attachment_batches()[0]["stored"], 1)

    def test_clear_old_snapshot_preserves_transferred_lower_ids(self):
        for number in range(1, 51):
            self.state.enqueue_attachment("a", f"/{number}", str(number), "", number, now=100)
        for number in range(51, 61):
            self.state.enqueue_attachment("b", f"/{number}", str(number), "", number, now=100)
        snapshot = [item["id"] for item in self.state.attachment_items(session_id="b")]
        self.state.close_attachment_batches("b")
        self.state.reassign_attachments("a", "b")
        failed = self.state.prepare_attachment_delivery("b", now=110)
        self.state.start_attachment_delivery(failed["id"], now=110)
        self.state.finish_attachment_delivery(failed["id"], "busy; prompt was not sent", now=110)
        self.state.clear_attachments("b", item_ids=snapshot)
        remaining = [item for item in self.state.attachment_items(session_id="b") if not item["removed"]]
        self.assertEqual([item["id"] for item in remaining], list(range(1, 51)))
        self.assertEqual(self.state.prepare_attachment_delivery("b", now=120)["prompt"],
                         "\n\n".join(f"Файл: /{number}" for number in range(1, 51)))

    def test_file_text_file_fifo_survives_restart(self):
        self.state.enqueue_attachment("s", "/first", "first", "", 1, now=100)
        self.state.enqueue_attachment_text("s", "explain first\n", telegram_message_id=2, now=101)
        self.state.enqueue_attachment("s", "/last", "last", "", 3, now=102)
        self.state.close()
        self.state = StateStore(self.path)
        delivery = self.state.prepare_attachment_delivery("s", now=110)
        self.assertEqual(delivery["prompt"], "Файл: /first\n\nexplain first\n\n\nФайл: /last")
        self.state.start_attachment_delivery(delivery["id"])
        self.state.finish_attachment_delivery(delivery["id"], now=110)
        self.assertEqual([item["status"] for item in self.state.attachment_items()],
                         ["delivered"] * 3)
        self.assertIsNone(self.state.prepare_attachment_delivery("s", now=120))

    def test_retention_removes_completed_payloads_keeps_active_and_compact_dedupe(self):
        done = self.claim()
        self.state.finish_attachment_download(done["id"], now=101)
        delivery = self.state.prepare_attachment_delivery("s", now=110)
        self.state.start_attachment_delivery(delivery["id"])
        self.state.finish_attachment_delivery(delivery["id"], now=110)
        self.state.close_attachment_batches("s")
        active = self.claim(2)
        self.state.prune_attachment_history(now=110 + 8 * 86400)
        self.assertEqual([item["id"] for item in self.state.attachment_items()], [active["id"]])
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM attachment_deliveries").fetchone()[0], 0)
        self.state._db.execute("DELETE FROM processed_updates")
        self.state._db.commit()
        self.assertIsNone(self.claim())
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM attachment_dedupe").fetchone()[0], 2)

    def test_active_batches_are_filtered_in_sql_with_partial_index(self):
        self.state.enqueue_attachment("done", "/done", "done", "", 1, now=100)
        delivery = self.state.prepare_attachment_delivery("done", now=110)
        self.state.start_attachment_delivery(delivery["id"])
        self.state.finish_attachment_delivery(delivery["id"], now=110)
        self.claim(2, session="active")
        queries = []
        self.state._db.set_trace_callback(queries.append)
        batches = self.state.attachment_batches(pending_only=True)
        self.state._db.set_trace_callback(None)
        self.assertEqual([batch["session_id"] for batch in batches], ["active"])
        sql = next(query for query in queries if query.startswith("SELECT b.*"))
        plan = self.state._db.execute("EXPLAIN QUERY PLAN " + sql).fetchall()
        self.assertTrue(any("attachment_queue_active_idx" in row[3] for row in plan), plan)
        self.assertIn("b.id IN", sql)

    def test_summary_cas_does_not_hide_changes_during_telegram_edit(self):
        self.claim()
        batch = self.state.attachment_batches()[0]
        self.claim(2)
        self.state.save_attachment_summary(batch["id"], 1000, "old snapshot", now=101,
                                           revision=batch["summary_revision"])
        dirty = self.state.attachment_batches(dirty_only=True)
        self.assertEqual(len(dirty), 1)
        self.assertEqual(dirty[0]["received"], 2)
        self.state.save_attachment_summary(batch["id"], 1000, "new snapshot", now=103,
                                           revision=dirty[0]["summary_revision"])
        self.assertEqual(self.state.attachment_batches(dirty_only=True), [])

    def test_completed_payloads_expire_while_same_batch_stays_pending(self):
        for number in range(1, 101):
            self.state.enqueue_attachment("s", f"/{number}", str(number), "", number, now=100)
        with self.state._db:
            self.state._db.execute("UPDATE attachment_queue SET download_status='pending' WHERE id=100")
        for _ in range(2):
            delivery = self.state.prepare_attachment_delivery("s", now=110)
            self.state.start_attachment_delivery(delivery["id"])
            self.state.finish_attachment_delivery(delivery["id"], now=110)
        before = self.state.attachment_batches(pending_only=True)[0]
        self.assertEqual((before["received"], before["delivered"], before["pending"]), (100, 99, 1))
        self.state.prune_attachment_history(now=110 + 8 * 86400)
        after = self.state.attachment_batches(pending_only=True)[0]
        for counter in ("received", "delivered", "stored", "removed", "pending"):
            self.assertEqual(after[counter], before[counter], counter)
        self.assertEqual([item["id"] for item in self.state.attachment_items()], [100])
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM attachment_dedupe").fetchone()[0], 100)
        self.assertEqual(self.state._db.execute("SELECT COUNT(*) FROM attachment_deliveries").fetchone()[0], 0)
        self.state.reassign_attachments("s", "new")
        self.assertIn("ранее 99", self.state.attachment_batches()[0]["title"])

    def test_download_retry_after_and_original_name_survive_reopen(self):
        raw_name = "../" + "имя" * 60 + ".pdf"
        item = self.claim(original_name=raw_name)
        self.state.start_attachment_download(item["id"], now=100)
        self.state.finish_attachment_download(item["id"], "flood control", now=100, retry_after=3600)
        self.state.close()
        self.state = StateStore(self.path)
        self.assertEqual(self.state.pending_attachment_downloads(now=3699), [])
        self.assertEqual(self.state.pending_attachment_downloads(now=3700)[0]["original_name"], raw_name)

    def test_actual_pre_queue_schema_migrates_without_data_loss(self):
        self.state.close()
        legacy_path = Path(self.temp.name) / "legacy.db"
        with sqlite3.connect(legacy_path) as db:
            db.executescript(LEGACY_SCHEMA)
            db.executescript("""
                INSERT INTO settings VALUES('active_session','legacy');
                INSERT INTO routes VALUES(10,'legacy',100);
                INSERT INTO cursors VALUES('legacy','uuid','/transcript',123,'working',1,100);
                INSERT INTO live_cursors VALUES('legacy','uuid','/live',42,100);
                INSERT INTO processed_updates VALUES(7,100);
                INSERT INTO action_tokens VALUES('token','retry','{}',9999999999,'group');
                INSERT INTO pending_questions VALUES('event','legacy','{}',100);
                INSERT INTO delivered_events VALUES('done',100);
            """)
            tables = [row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")]
            before = {table: db.execute(f"SELECT * FROM {table}").fetchall() for table in tables}
        self.state = StateStore(legacy_path)
        for table, expected in before.items():
            actual = self.state._db.execute(f"SELECT * FROM {table}").fetchall()
            if table == "settings":
                actual = [row for row in actual if row[0] not in {"attachment_queue_summary_migration_v1", "delivery_signal_repair_v2"}]
            self.assertEqual(actual, expected, table)
        self.assertIsNotNone(self.claim())
        self.assertEqual(self.state.active_session(), "legacy")


if __name__ == "__main__":
    unittest.main()
