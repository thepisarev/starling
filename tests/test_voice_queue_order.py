"""Voice intake must reserve a durable FIFO position before recognition."""

import asyncio
import json
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import test_attachment_queue as fixtures
from starling.bot import Bridge
from starling.starling import StarlingError
from starling.voice import TranscriptionError


class VoiceQueueOrderTests(unittest.IsolatedAsyncioTestCase):
    update = fixtures.AttachmentQueueTests.update
    items = fixtures.AttachmentQueueTests.items

    async def asyncSetUp(self):
        await fixtures.AttachmentQueueTests.asyncSetUp(self)
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge.whisper.transcribe = AsyncMock(return_value="first voice")

    async def asyncTearDown(self):
        await self.bridge._stop_attachment_tasks()

    def voice_update(self, number=1, **kwargs):
        update = self.update(number, **kwargs)
        update.update_id = number
        message = update.effective_message
        message.document = None
        message.voice = SimpleNamespace(file_id=f"voice-{number}", duration=2, file_size=16)
        message.chat = SimpleNamespace(send_action=AsyncMock())
        return update

    async def test_intake_commits_before_recognition_and_deduplicates(self):
        update = self.voice_update()
        await asyncio.wait_for(self.bridge.voice(update, self.application), 1)
        self.assertTrue(self.bridge.state.has_pending_attachments("s-one"))
        self.bridge.whisper.transcribe.assert_not_awaited()
        self.assertEqual(self.items()[0]["download_status"], "pending")
        await self.bridge.voice(update, self.application)
        self.assertEqual(len(self.items()), 1)

    async def text(self, number, text, **kwargs):
        update = self.update(number, **kwargs)
        update.effective_message.text = text
        await self.bridge.text(update, self.application)

    async def drain(self):
        await self.bridge._process_attachment_queue(self.application, force=True)
        await asyncio.gather(*self.bridge.receipt_tasks)

    def gated_recognition(self, *numbers):
        entered = {number: asyncio.Event() for number in numbers}
        release = {number: asyncio.Event() for number in numbers}

        async def save(bot, file_id, path):
            path.write_text(file_id)

        async def transcribe(path):
            number = int(path.read_text().split("-")[-1])
            entered[number].set()
            await release[number].wait()
            return f"voice {number}"

        self.bridge._save_telegram_file = AsyncMock(side_effect=save)
        self.bridge.whisper.transcribe = AsyncMock(side_effect=transcribe)
        return entered, release

    async def test_mixed_fifo_for_both_recognition_completion_orders(self):
        for first in (3, 1):
            with self.subTest(first_finished=first):
                base = first * 10
                entered, release = self.gated_recognition(base + 1, base + 3)
                await self.bridge.voice(self.voice_update(base + 1), self.application)
                await self.text(base + 2, f"text {base + 2}")
                await self.bridge.voice(self.voice_update(base + 3), self.application)
                photo = self.update(base + 4, caption=f"photo {base + 4}", group=f"album-{base}")
                photo.effective_message.photo = [SimpleNamespace(file_id=f"photo-{base + 4}", file_size=16)]
                photo.effective_message.document = None
                await self.bridge.attachment(photo, self.application)
                rows = self.items()[-4:]
                workers = {n: asyncio.create_task(self.bridge._download_attachment(self.bot, rows[i]))
                           for n, i in ((base + 1, 0), (base + 3, 2))}
                try:
                    await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered.values())), 1)
                    before = len(self.starling.calls)
                    release[base + first].set()
                    await workers[base + first]
                    await self.bridge._deliver_attachments("s-one", now=time.time() + 2, force=True)
                    if first == 3:
                        self.assertEqual(len(self.starling.calls), before)
                    else:
                        self.assertEqual(self.starling.calls[-1][1], f"voice {base + 1}\n\ntext {base + 2}")
                    release[base + 4 - first].set()
                    await workers[base + 4 - first]
                    await self.drain()
                    sent = "\n\n".join(call[1] for call in self.starling.calls[before:])
                    self.assertEqual(sent, f"voice {base + 1}\n\ntext {base + 2}\n\nvoice {base + 3}"
                                          f"\n\nphoto {base + 4}\nФайл: {rows[3]['path']}")
                    self.assertTrue(all(row["status"] == "delivered" for row in self.items()))
                finally:
                    for event in release.values():
                        event.set()
                    await asyncio.gather(*workers.values())

    async def test_long_voice_delivers_complete_utf8_file_in_place(self):
        transcript = "Я" * 32769
        self.bridge.whisper.transcribe = AsyncMock(return_value=transcript)
        await self.bridge.voice(self.voice_update(), self.application)
        audio = Path(self.items()[0]["path"])
        await self.text(2, "после")
        await self.drain()
        row = self.items()[0]
        path = Path(row["path"])
        self.assertEqual(row["status"], "delivered")
        self.assertFalse(audio.exists())
        self.assertEqual(path.parent, self.config.inbox_dir)
        self.assertEqual(path.read_text(encoding="utf-8"), transcript)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertIn(str(path), self.starling.calls[0][1])
        self.assertTrue(self.starling.calls[0][1].endswith("после"))
        self.assertLess(len(self.starling.calls[0][1].encode()), 65536)

    async def test_resume_preserves_closed_answer_and_inbox_destination(self):
        state = self.bridge.state
        question = {"event_id": "ask", "session_id": "s-one", "index": 0,
                    "questions": [{"question": "Proceed?"}], "expires_at": time.time() + 300}
        state.set_pending_question(question)
        await self.bridge.voice(self.voice_update(), self.application)
        original = self.items()[0]["question_route"]
        self.assertIsNotNone(original)
        state.clear_pending_question("ask")
        state.claim_attachment(2, "s-one", str(self.config.inbox_dir / "upload"), "file", "",
                               2, file_id="file-2", inbox_only=True)
        state.reassign_attachments("s-one", "s-two", follow=True)
        await self.drain()
        with patch("starling.bot.time.time", return_value=time.time() + 2):
            await self.bridge._deliver_question_inputs(self.bot, "s-two")
        answer, stored = self.items()
        self.assertEqual(answer["question_route"], original)
        self.assertEqual(answer["caption"], "first voice")
        self.assertEqual(answer["status"], "failed")
        self.assertEqual(stored["status"], "stored")
        self.assertTrue(Path(stored["path"]).is_file())
        self.assertFalse(self.starling.calls)

    async def test_restart_does_not_extend_voice_retry_window(self):
        from starling.voice import TemporaryTranscriptionError
        await self.bridge.voice(self.voice_update(), self.application)
        self.bridge.whisper.transcribe = AsyncMock(side_effect=TemporaryTranscriptionError("down"))
        for _ in range(2):
            await self.bridge._download_attachment(self.bot, self.items()[0])
        started = self.items()[0]["voice_retry_started"]
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge.whisper.transcribe = AsyncMock(side_effect=TemporaryTranscriptionError("down"))
        with patch("starling.bot.time.time", return_value=started + 181):
            await self.bridge._download_attachment(self.bot, self.items()[0])
        self.assertEqual(self.items()[0]["status"], "failed")

    async def test_restart_during_recognition_retries_at_original_position(self):
        entered, release = self.gated_recognition(1)
        await self.bridge.voice(self.voice_update(), self.application)
        await self.text(2, "after restart")
        before = self.items()
        worker = asyncio.create_task(self.drain())
        await asyncio.wait_for(entered[1].wait(), 1)
        worker.cancel()
        await asyncio.gather(worker, return_exceptions=True)
        self.assertFalse(Path(before[0]["path"]).exists())
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling
        self.bridge._schedule_attachment_queue = Mock()
        self.bridge.whisper.transcribe = AsyncMock(return_value="recovered voice")
        await self.bridge.voice(self.voice_update(), self.application)
        self.assertEqual([row["id"] for row in self.items()], [row["id"] for row in before])
        await self.drain()
        self.assertEqual(self.starling.calls[0][1], "recovered voice\n\nafter restart")
        self.assertEqual(self.items()[0]["download_attempts"], 2)

    async def test_final_errors_release_following_text_and_file(self):
        for number, error in enumerate((TranscriptionError("Речь не распознана"), asyncio.TimeoutError(),
                                         AttributeError("unexpected provider response")), 1):
            with self.subTest(error=type(error).__name__):
                base = number * 10
                sent_before = len(self.starling.calls)
                await self.bridge.voice(self.voice_update(base), self.application)
                await self.text(base + 1, "later text")
                await self.bridge.attachment(self.update(base + 2), self.application)
                self.bridge.whisper.transcribe = AsyncMock(side_effect=error)
                row = self.items()[-3]
                for attempt in range(3):
                    # The retry window for temporary failures has its own test.
                    with patch("starling.bot.VOICE_RETRY_WINDOW", 0):
                        await self.bridge._download_attachment(self.bot, row)
                    current = self.bridge.state.attachment_for_message(base)
                    self.assertEqual(current["download_attempts"], attempt + 1)
                    self.assertEqual(current["status"], "failed" if attempt == 2 else "pending")
                    if attempt < 2:
                        self.assertGreater(current["next_download_at"], time.time())
                        self.assertIsNone(self.bridge.state.prepare_attachment_delivery("s-one", force=True))
                await self.drain()
                self.assertEqual("\n\n".join(call[1] for call in self.starling.calls[sent_before:]),
                                 "later text\n\nФайл: " + self.items()[-1]["path"])
                self.assertFalse(Path(row["path"]).exists())
                # A problem has one actionable card explaining the retained voice.
                with patch("starling.bot.time.time", return_value=time.time() + 3):
                    await self.bridge._update_attachment_summaries(self.bot)
                self.assertTrue(any(current["last_error"] in message.text and message.reply_markup
                                    for message in self.bot.messages))

    async def test_cancel_pending_voice_during_recognition(self):
        entered, release = self.gated_recognition(1)
        await self.bridge.voice(self.voice_update(), self.application)
        worker = asyncio.create_task(self.drain())
        try:
            await asyncio.wait_for(entered[1].wait(), 1)
            await self.bridge.cancel(self.update(99), self.application)
            button = self.bot.messages[-1].reply_markup.inline_keyboard[0][0]
            action, payload = self.bridge.state.consume_action(button.callback_data.removeprefix("action:"))
            await self.bridge._attachment_action(self.update(99), action, payload)
            release[1].set()
            await worker
            self.assertTrue(self.items()[0]["removed"])
            self.assertFalse(self.starling.calls)
            self.assertFalse(any(message.text.startswith("🎤") for message in self.bot.messages))
            await self.bridge.voice(self.voice_update(), self.application)
            self.assertEqual(len(self.items()), 1)
            self.assertFalse(Path(self.items()[0]["path"]).exists())
        finally:
            release[1].set()
            await worker

    async def test_reassign_pending_voice_preserves_destination_fifo(self):
        entered, release = self.gated_recognition(1)
        await self.bridge.voice(self.voice_update(), self.application)
        worker = asyncio.create_task(self.drain())
        try:
            await asyncio.wait_for(entered[1].wait(), 1)
            self.bridge.state.enqueue_attachment_text("s-two", "already there", telegram_message_id=2)
            self.starling.sessions["s-one"] = False
            self.bridge.state.set_active_session("s-two")
            await self.bridge._attachment_action(self.update(99), "attachment_reassign", {"session_id": "s-one"})
            release[1].set()
            await worker
            await self.drain()
            self.assertEqual(self.starling.calls[0][:2], ("s-two", "already there\n\nvoice 1"))
            self.assertEqual(self.bridge._schedule_attachment_queue.call_args.kwargs["session_id"], "s-two")
            self.assertEqual([reaction for number, reaction in self.bot.reactions if number == 1], ["👀", "👌"])
        finally:
            release[1].set()
            await worker

    async def test_voice_question_inputs_are_durable_and_apply_in_receipt_order(self):
        question = {"event_id": "123e4567-e89b-42d3-a456-426614174099", "session_id": "s-one", "index": 0,
                    "questions": [{"question": "First?"}, {"question": "Next?"}],
                    "expires_at": time.time() + 300}
        self.bridge.state.set_pending_question(question)
        self.bridge._advance_question = AsyncMock(wraps=self.bridge._advance_question)
        entered, release = self.gated_recognition(1, 2)
        await self.bridge.voice(self.voice_update(1), self.application)
        await self.bridge.voice(self.voice_update(2), self.application)
        rows = self.items()
        self.assertEqual(len(rows), 2)
        self.assertTrue(all(json.loads(row["question_route"])["payload"]["index"] == 0 for row in rows))
        workers = [asyncio.create_task(self.bridge._download_attachment(self.bot, row)) for row in rows]
        try:
            await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered.values())), 1)
            release[2].set()
            await workers[1]
            self.bridge._advance_question.assert_not_awaited()
            release[1].set()
            await workers[0]
            with patch("starling.bot.time.time", return_value=time.time() + 2):
                await self.bridge._deliver_question_inputs(self.bot, "s-one")
            self.bridge._advance_question.assert_awaited_once()
            self.assertEqual(self.bridge._advance_question.await_args.args[2], "voice 1")
            # Both arrived for index 0. Finishing recognition later must never
            # turn the second recording into an answer to the next question.
            self.assertEqual(self.bridge.state.pending_question(question["event_id"])["index"], 1)
            self.assertEqual([row["caption"] for row in self.items()], ["voice 1", "voice 2"])
            self.assertEqual(self.items()[0]["status"], "delivered")
            self.assertEqual(self.items()[1]["status"], "failed")
            self.assertFalse(self.starling.calls)
            # Finishing the form never authorizes an old answer as a new prompt.
            await self.bridge._handle_user_text(self.update(3), "final answer")
            with patch("starling.bot.time.time", return_value=time.time() + 10):
                await self.bridge._deliver_question_inputs(self.bot, "s-one")
            self.assertIsNone(self.bridge.state.pending_question(question["event_id"]))
            with patch("starling.bot.time.time", return_value=time.time() + 20):
                await self.drain()
            self.assertEqual(self.starling.calls, [])
            self.assertEqual(self.items()[1]["status"], "failed")
            self.assertEqual(self.items()[1]["caption"], "voice 2")
        finally:
            for event in release.values():
                event.set()
            await asyncio.gather(*workers)

    async def test_guard_does_not_claim_voice_before_durable_intake(self):
        self.bridge._refresh_live_owners = AsyncMock()
        update = self.voice_update()
        await self.bridge.guard(update, self.application)
        await self.bridge.voice(update, self.application)
        await self.bridge.registry_refresh_task
        self.assertEqual(len(self.items()), 1)

    async def test_voice_preview_notes_reactions_and_no_file_summary(self):
        update = self.voice_update(reply_to=SimpleNamespace(message_id=900, text="quoted text"))
        update.effective_message.forward_origin = SimpleNamespace(sender_user_name="Author")
        await self.bridge.voice(update, self.application)
        update.effective_message.forward_origin.sender_user_name = "changed later"
        self.assertEqual(self.items()[0]["session_id"], "s-one")
        self.assertIsNone(self.items()[0]["reply_to_message_id"])
        self.bridge.state.remember_route(900, "s-one")
        await self.drain()
        self.assertEqual(self.starling.calls[0][1], "[переслано от: Author]\n[ответ на: «quoted text»]\nfirst voice")
        self.assertTrue(any(message.text.startswith("🎤 ") for message in self.bot.messages))
        self.assertFalse(any("📎" in message.text for message in self.bot.messages))
        self.assertEqual([reaction for number, reaction in self.bot.reactions if number == 1], ["👀", "👌"])

    async def test_reply_to_other_session_can_pass_blocked_voice(self):
        await self.bridge.voice(self.voice_update(), self.application)
        self.bridge.state.remember_route(900, "s-two")
        await self.text(2, "other session", reply_to=SimpleNamespace(message_id=900))
        await self.bridge._process_attachment_queue(self.application, session_id="s-two", force=True)
        await asyncio.gather(*self.bridge.receipt_tasks)
        self.assertEqual(self.starling.calls[0][:2], ("s-two", "other session"))
        self.assertEqual(self.items()[0]["download_status"], "pending")
        self.assertEqual(self.bridge.state.active_session(), "s-one")

    async def test_text_during_inflight_voice_delivery_waits_behind_it(self):
        await self.bridge.voice(self.voice_update(), self.application)
        entered, release = asyncio.Event(), asyncio.Event()
        send = self.starling.send

        async def slow_send(*args, **kwargs):
            if not entered.is_set():
                entered.set()
                await release.wait()
            await send(*args, **kwargs)

        self.starling.send = slow_send
        worker = asyncio.create_task(self.drain())
        try:
            await asyncio.wait_for(entered.wait(), 1)
            await self.text(2, "after in-flight voice")
            self.assertEqual([row["status"] for row in self.items()], ["inserting", "pending"])
            release.set()
            await worker
            self.assertEqual([call[1] for call in self.starling.calls], ["first voice", "after in-flight voice"])
        finally:
            release.set()
            await worker

    async def test_busy_field_keeps_voice_and_followups_for_exact_retry(self):
        await self.bridge.voice(self.voice_update(), self.application)
        await self.text(2, "after voice")
        # A busy composer persists until explicitly cleared; download progress
        # can legitimately trigger another safe attempt during the same pass.
        self.starling.failures = 1000
        await self.drain()
        self.assertEqual([row["status"] for row in self.items()], ["blocked", "blocked"])
        refused = list(self.starling.calls)
        await self.text(3, "after refusal")
        self.starling.failures = 0
        await self.drain()
        self.assertTrue(all(call == refused[0] for call in refused))
        self.assertEqual(self.starling.calls[len(refused)], refused[0])
        self.assertEqual(self.starling.calls[-1][1], "after refusal")

    async def test_uncertain_voice_preserves_fifo_until_its_choice_is_resolved(self):
        await self.bridge.voice(self.voice_update(), self.application)
        with patch.object(self.starling, "send", side_effect=StarlingError("may have pasted without acceptance proof")):
            await self.drain()
        await self.text(2, "not stuck")
        await self.drain()
        self.assertFalse(self.starling.calls)
        self.assertEqual(self.items()[0]["status"], "uncertain")
        self.assertEqual(self.items()[1]["status"], "pending")
        uncertain = self.bridge.state.uncertain_attachment_deliveries(self.items()[0]["batch_id"])
        self.assertTrue(uncertain)
        self.bridge.state.resolve_uncertain_attachment(uncertain[0]["id"], "delivered")
        await self.drain()
        self.assertEqual(self.starling.calls[-1][1], "not stuck")

    async def test_three_slow_voices_do_not_hold_a_file_update(self):
        entered, release = self.gated_recognition(1, 2, 3)
        for number in (1, 2, 3):
            await self.bridge.voice(self.voice_update(number), self.application)
        workers = [asyncio.create_task(self.bridge._download_attachment(self.bot, row)) for row in self.items()]
        try:
            await asyncio.wait_for(asyncio.gather(*(event.wait() for event in entered.values())), 1)
            photo = self.update(4, caption="", group=None)
            photo.effective_message.photo = [SimpleNamespace(file_id="photo-4", file_size=16)]
            photo.effective_message.document = None
            await asyncio.wait_for(self.bridge.attachment(photo, self.application), 1)
            await asyncio.wait_for(self.bridge._download_attachment(self.bot, self.items()[-1]), 1)
            self.assertEqual(self.items()[-1]["download_status"], "ready")
            self.assertTrue(all(not event.is_set() for event in release.values()))
        finally:
            for event in release.values():
                event.set()
            await asyncio.gather(*workers)

    async def test_transient_voice_failure_retries_while_a_neighbour_is_still_long(self):
        self.bridge._schedule_attachment_queue = Bridge._schedule_attachment_queue.__get__(self.bridge)
        long_entered, long_release = asyncio.Event(), asyncio.Event()
        calls = {"short": 0}

        async def save(bot, file_id, path):
            path.write_text(file_id)

        async def transcribe(path):
            if path.read_text() == "voice-2":
                long_entered.set()
                await long_release.wait()
                return "long"
            calls["short"] += 1
            if calls["short"] == 1:
                raise TranscriptionError("temporary")
            return "short"

        self.bridge._save_telegram_file = AsyncMock(side_effect=save)
        self.bridge.whisper.transcribe = AsyncMock(side_effect=transcribe)
        await self.bridge.voice(self.voice_update(1), self.application)
        await self.bridge.voice(self.voice_update(2), self.application)
        worker = asyncio.create_task(self.bridge._process_attachment_queue(self.application, session_id="s-one"))
        try:
            await asyncio.wait_for(long_entered.wait(), 2)
            for _ in range(60):
                if self.items()[0]["download_status"] == "ready":
                    break
                await asyncio.sleep(0.1)
            self.assertEqual(self.items()[0]["download_status"], "ready")
            self.assertEqual(self.items()[0]["caption"], "short")
            self.assertFalse(long_release.is_set())
        finally:
            long_release.set()
            await asyncio.wait_for(worker, 5)

    async def test_refused_voice_is_marked_handled(self):
        update = self.voice_update(71)
        with patch.object(self.bridge, "muted", return_value=True):
            await self.bridge.voice(update, self.application)
        self.assertFalse(self.bridge.state.claim_update(71))
        self.assertEqual(self.items(), [])
        update = self.voice_update(72)
        self.bridge._live_target = AsyncMock(return_value=None)
        await self.bridge.voice(update, self.application)
        self.assertFalse(self.bridge.state.claim_update(72))
        self.assertEqual(len(self.items()), 1)
        self.assertEqual(self.items()[0]["session_id"], "")
        self.assertEqual(self.items()[0]["file_id"], "voice-72")
        self.assertFalse(self.starling.calls)
        self.assertTrue(any("/queue" in message.text for message in self.bot.messages))

    async def test_application_processes_updates_serially(self):
        self.assertEqual(self.bridge.build_application().concurrent_updates, 1)

    async def test_new_voice_starts_while_existing_worker_is_transcribing(self):
        self.bridge._schedule_attachment_queue = Bridge._schedule_attachment_queue.__get__(self.bridge)
        entered, release = self.gated_recognition(1, 3)
        try:
            await self.bridge.voice(self.voice_update(), self.application)
            await asyncio.wait_for(entered[1].wait(), 1)
            await self.text(2, "between voices")
            await self.bridge.voice(self.voice_update(3), self.application)
            await asyncio.wait_for(entered[3].wait(), 1)
            release[3].set()
            self.assertFalse(release[1].is_set())
            self.assertFalse(self.starling.calls)
            release[1].set()
            await asyncio.wait_for(asyncio.gather(*self.bridge.attachment_tasks.values()), 2)
            self.assertEqual("\n\n".join(call[1] for call in self.starling.calls),
                             "voice 1\n\nbetween voices\n\nvoice 3")
        finally:
            for event in release.values():
                event.set()
            await self.bridge._stop_attachment_tasks()

    async def test_actual_timeout_covers_download_and_cleans_partial_file(self):
        await self.bridge.voice(self.voice_update(), self.application)
        entered = asyncio.Event()

        async def stalled_download(bot, file_id, path):
            path.write_bytes(b"partial")
            entered.set()
            await asyncio.Event().wait()

        self.bridge._save_telegram_file = stalled_download
        with patch("starling.bot.VOICE_DOWNLOAD_TIMEOUT", 0.01), patch("starling.bot.VOICE_RETRY_WINDOW", 0):
            for _ in range(3):
                await self.drain()
        self.assertTrue(entered.is_set())
        self.assertEqual(self.items()[0]["status"], "failed")
        self.assertFalse(Path(self.items()[0]["path"]).exists())
        self.assertFalse(self.starling.calls)

    async def test_temporary_failure_keeps_retrying_inside_the_window_then_fails(self):
        from starling.voice import TemporaryTranscriptionError
        await self.bridge.voice(self.voice_update(), self.application)
        await self.text(2, "later text")
        self.bridge.whisper.transcribe = AsyncMock(side_effect=TemporaryTranscriptionError("provider is down"))
        row = self.items()[0]
        for attempt in range(5):
            await self.bridge._download_attachment(self.bot, row)
            current = self.bridge.state.attachment_for_message(1)
            # More than the old two retries, and the voice keeps its place.
            self.assertEqual((current["status"], current["download_attempts"]), ("pending", attempt + 1))
            self.assertIsNone(self.bridge.state.prepare_attachment_delivery("s-one", force=True))
        with patch("starling.bot.time.time", return_value=time.time() + 181):
            await self.bridge._download_attachment(self.bot, row)
        self.assertEqual(self.bridge.state.attachment_for_message(1)["status"], "failed")
        self.assertIsNone(self.bridge.state.attachment_for_message(1)["voice_retry_started"])
        await self.drain()
        self.assertEqual(self.starling.calls[-1][1], "later text")

    async def test_recovered_provider_delivers_voice_in_its_place(self):
        from starling.voice import TemporaryTranscriptionError
        await self.bridge.voice(self.voice_update(), self.application)
        await self.text(2, "later text")
        self.bridge.whisper.transcribe = AsyncMock(side_effect=[
            TemporaryTranscriptionError("down"), TemporaryTranscriptionError("down"),
            TemporaryTranscriptionError("down"), "finally heard"])
        row = self.items()[0]
        for _ in range(4):
            await self.bridge._download_attachment(self.bot, row)
        await self.drain()
        self.assertEqual(self.starling.calls[-1][1], "finally heard\n\nlater text")

    async def test_audio_file_attached_as_a_file_arrives_as_that_file(self):
        # Owner, 05.12: "Новая запись 40" (m4a, Telegram type audio) was
        # transcribed and the original deleted. A file attached as a file
        # must reach the session as the file, with its name and caption.
        update = self.update(1, caption="о чём это")
        message = update.effective_message
        message.document = None
        message.voice = None
        message.audio = SimpleNamespace(file_id="audio-1", duration=395, file_size=16,
                                        file_name="Новая запись 40.m4a", mime_type="audio/mp4")
        self.bridge.whisper.transcribe = AsyncMock(return_value="must not be used")
        await self.bridge.attachment(update, self.application)
        row = self.items()[0]
        self.assertEqual(row["file_id"], "audio-1")
        self.assertTrue(row["path"].endswith("Новая запись 40.m4a"))
        await self.drain()
        sent = self.starling.calls[-1][1]
        self.assertIn("о чём это", sent)
        self.assertIn("Новая запись 40.m4a", sent)
        self.bridge.whisper.transcribe.assert_not_called()
        self.assertTrue(Path(row["path"]).exists())

    async def test_unnamed_audio_file_keeps_its_declared_type(self):
        update = self.update(1)
        message = update.effective_message
        message.document = None
        message.voice = None
        message.audio = SimpleNamespace(file_id="audio-2", duration=2, file_size=16,
                                        file_name=None, mime_type="audio/mpeg")
        await self.bridge.attachment(update, self.application)
        self.assertEqual(Path(self.items()[0]["path"]).suffix, ".mp3")

    async def test_voice_that_waited_long_still_gets_its_retry_window(self):
        from starling.voice import TemporaryTranscriptionError
        await self.bridge.voice(self.voice_update(), self.application)
        self.bridge.whisper.transcribe = AsyncMock(side_effect=TemporaryTranscriptionError("down"))
        row = self.items()[0]
        with patch("starling.bot.time.time", return_value=time.time() + 3600):  # an hour in the queue
            for attempt in range(4):
                await self.bridge._download_attachment(self.bot, row)
                self.assertEqual(self.bridge.state.attachment_for_message(1)["status"], "pending")

    async def test_file_without_live_session_waits_in_queue_and_moves_later(self):
        self.bridge._live_target = AsyncMock(return_value=None)
        for number in (1, 2):  # one album
            update = self.update(number, caption="album file")
            update.effective_message.media_group_id = "album"
            await self.bridge.attachment(update, self.application)
        rows = self.bridge.state.attachment_items(session_id="")
        self.assertEqual([(row["status"], row["download_status"], row["inbox_only"]) for row in rows],
                         [("pending", "pending", 1)] * 2)
        notices = [message.text for message in self.bot.messages if "сохранён в /queue" in message.text]
        self.assertEqual(len(notices), 1)
        self.assertFalse(self.starling.calls)
        self.bridge.state.reassign_attachments("", "s-one", title="One")
        await self.drain()
        await self.drain()
        moved = self.bridge.state.attachment_items(session_id="s-one")
        self.assertTrue(all(row["status"] == "delivered" and Path(row["path"]).is_file() for row in moved))
        sent = "\n".join(call[1] for call in self.starling.calls)
        self.assertTrue(all(row["path"] in sent for row in moved))

    async def test_transient_recognition_error_recovers_without_duplicating_notes(self):
        update = self.voice_update()
        update.effective_message.forward_origin = SimpleNamespace(sender_user_name="Author")
        await self.bridge.voice(update, self.application)
        self.bridge.whisper.transcribe = AsyncMock(side_effect=[TranscriptionError("temporary"), "retry succeeded"])
        await self.drain()
        self.assertFalse(self.starling.calls)
        await self.drain()
        self.assertEqual(self.starling.calls[0][1], "[переслано от: Author]\nretry succeeded")
        self.assertEqual(self.items()[0]["download_attempts"], 2)

    async def test_limit_and_empty_recognition_never_paste_a_path(self):
        for number, field, value in ((1, "duration", self.config.max_voice_seconds + 1),
                                     (2, "file_size", self.config.max_voice_bytes + 1)):
            update = self.voice_update(number)
            setattr(update.effective_message.voice, field, value)
            await self.bridge.voice(update, self.application)
        await self.bridge.voice(self.voice_update(3), self.application)
        self.bridge.whisper.transcribe = AsyncMock(return_value="   ")
        for _ in range(3):
            await self.drain()
        self.assertEqual([row["status"] for row in self.items()], ["failed"] * 3)
        self.assertFalse(self.starling.calls)
        self.assertEqual(self.bridge.whisper.transcribe.await_count, 3)

    async def test_ambiguous_question_needs_recipient_and_stale_reply_retains_original_session(self):
        first = {"event_id": "q1", "session_id": "s-one", "index": 0,
                 "expires_at": time.time() + 300}
        second = {**first, "event_id": "q2", "session_id": "s-two"}
        self.bridge.state.set_pending_question(first)
        self.bridge.state.set_pending_question(second, activate=False)
        await self.bridge.voice(self.voice_update(1), self.application)
        self.assertIn("Какому вопросу", self.bot.messages[-1].text)
        self.bridge._remember_question_route(900, first)
        self.bridge.state.clear_pending_question("q1")
        self.bridge.state.set_pending_question({**first, "event_id": "new-question"}, activate=False)
        await self.bridge.voice(self.voice_update(2, reply_to=SimpleNamespace(message_id=900)), self.application)
        self.assertEqual(len(self.items()), 1)
        self.assertEqual(self.items()[0]["session_id"], "s-one")
        self.assertEqual(self.items()[0]["status"], "pending")
        self.bridge.whisper.transcribe.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
