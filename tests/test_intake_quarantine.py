"""Poison updates remain inspectable without holding Telegram polling forever."""
import asyncio
import errno
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from telegram import Update
from telegram.error import BadRequest, Forbidden, InvalidToken, NetworkError, RetryAfter, TimedOut

from starling.bot import Bridge
from starling.intake import AdmissionJournal, AdmissionQueue
from starling.state import StateStore


class IntakeQuarantineTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / "state.sqlite3"
        self.state = StateStore(self.path)
        self.admitted = set()
        self.notify = AsyncMock()
        self.queue = self.make_queue()

    def make_queue(self):
        return AdmissionQueue(lambda update: update.update_id in self.admitted,
                              journal=AdmissionJournal(self.state), notify=self.notify)

    async def asyncTearDown(self):
        await self.queue.close()
        self.state.close()
        self.tmp.cleanup()

    def update(self, number, *, button=False):
        body = {"message_id": number, "date": 1,
                "chat": {"id": 100, "type": "private"}, "text": "original retained text"}
        if button:
            return Update.de_json({"update_id": number, "callback_query": {
                "id": "callback", "chat_instance": "chat", "data": "select:s-two",
                "from": {"id": 100, "is_bot": False, "first_name": "Owner"},
                "message": body}}, None)
        return Update.de_json({"update_id": number, "message": body}, None)

    async def dispatch(self, update, success=False, error=None):
        put = asyncio.create_task(self.queue.put(update))
        self.assertIs(await self.queue.get(), update)
        if success:
            self.admitted.add(update.update_id)
        else:
            self.queue.record_error(update, error or ValueError("deterministic failure"))
        self.queue.task_done()
        await put

    def test_transient_error_allowlist_excludes_permanent_subclasses(self):
        class RejectedMessage(BadRequest):
            pass

        for error in (BadRequest("message is too long"), RejectedMessage("bad entities"),
                      Forbidden("forbidden"), InvalidToken("invalid token"),
                      PermissionError(errno.EACCES, "permission denied"),
                      IsADirectoryError(errno.EISDIR, "directory"),
                      FileNotFoundError(errno.ENOENT, "missing"),
                      NotADirectoryError(errno.ENOTDIR, "not directory"),
                      sqlite3.OperationalError("no such table")):
            with self.subTest(error=error):
                self.assertFalse(self.queue.transient(error))
        for error in (TimedOut(), NetworkError("network unavailable"), RetryAfter(10),
                      sqlite3.OperationalError("database is busy"),
                      sqlite3.OperationalError("database is locked"),
                      *(OSError(code, "temporary") for code in
                        (errno.EAGAIN, errno.EINTR, errno.EIO, errno.ENOSPC, errno.EBUSY,
                        errno.ENOMEM, errno.EMFILE, errno.ENFILE, errno.ECONNRESET, errno.EPIPE)),
                      TimeoutError(), OSError("unknown")):
            with self.subTest(error=error):
                self.assertTrue(self.queue.transient(error))

    async def test_bad_request_and_permission_error_quarantine_then_intake_advances(self):
        for number, error in ((40, BadRequest("message is too long")),
                              (42, PermissionError(errno.EACCES, "permission denied"))):
            with self.subTest(error=error):
                update = self.update(number)
                with patch("starling.intake.asyncio.sleep", new_callable=AsyncMock) as sleep:
                    for _ in range(2):
                        with self.assertRaises(NetworkError):
                            await self.dispatch(update, error=error)
                    await self.dispatch(update, error=error)
                    sleep.assert_not_awaited()
                await self.queue.put(update)
                await self.dispatch(self.update(number + 1), success=True)
                self.assertEqual(self.queue.journal.record(number)["status"], "quarantined")
                self.assertEqual(self.queue.journal.record(number)["update"], json.loads(update.to_json()))
        await self.queue.close()
        self.assertEqual([call.args[0] for call in self.notify.await_args_list], [40, 42])

    async def test_retry_after_uses_telegram_pause_then_delivers(self):
        from datetime import timedelta
        for number, pause in ((44, 45), (45, timedelta(seconds=45))):
            with patch("starling.intake.asyncio.sleep", new_callable=AsyncMock) as sleep:
                with self.assertRaises(NetworkError):
                    await self.dispatch(self.update(number), error=RetryAfter(pause))
                sleep.assert_awaited_once_with(45)
            await self.dispatch(self.update(number), success=True)
            self.assertNotEqual(self.queue.journal.record(number).get("status"), "quarantined")
        self.notify.assert_not_awaited()

    async def test_transient_deadline_survives_restart_and_notifies_once(self):
        update = self.update(46)
        with patch("starling.intake.time.time", return_value=1000), patch(
                "starling.intake.asyncio.sleep", new_callable=AsyncMock):
            with self.assertRaises(NetworkError):
                await self.dispatch(update, error=NetworkError("offline"))
        await self.queue.close()
        self.state.close()
        self.state = StateStore(self.path)
        self.queue = self.make_queue()
        with patch("starling.intake.time.time", return_value=1601), patch(
                "starling.intake.asyncio.sleep", new_callable=AsyncMock) as sleep:
            await self.dispatch(update, error=TimedOut())
            sleep.assert_not_awaited()
        self.assertEqual(self.queue.journal.record(46)["status"], "quarantined")
        await self.queue.put(update)
        await self.dispatch(self.update(47), success=True)
        await self.queue.close()
        self.notify.assert_awaited_once_with(46)

    async def test_retry_after_longer_than_budget_quarantines_at_deadline(self):
        now = [1000]
        async def advance(seconds):
            now[0] += seconds
        with patch("starling.intake.time.time", side_effect=lambda: now[0]), patch(
                "starling.intake.asyncio.sleep", side_effect=advance) as sleep:
            await self.dispatch(self.update(48), error=RetryAfter(3600))
            sleep.assert_awaited_once_with(600)
        self.assertEqual(self.queue.journal.record(48)["status"], "quarantined")
        await self.queue.close()
        self.notify.assert_awaited_once_with(48)

    async def test_poison_is_bounded_durable_and_notified_once_then_button_passes(self):
        poison = self.update(1)
        for _ in range(2):
            with self.assertRaises(NetworkError):
                await self.dispatch(poison)
        await self.dispatch(poison)
        await asyncio.sleep(0)
        await self.queue.close()
        record = self.queue.journal.record(1)
        self.assertEqual(record["attempts"], 3)
        self.assertEqual(record["status"], "quarantined")
        self.assertEqual(record["update"], json.loads(poison.to_json()))
        self.assertEqual(record["error"], "ValueError")
        self.notify.assert_awaited_once_with(1)
        await self.queue.put(poison)  # Batch replay does not redispatch or notify.
        self.assertTrue(self.queue.empty())
        await self.dispatch(self.update(2, button=True), success=True)
        self.notify.assert_awaited_once()

    async def test_attempts_and_quarantine_survive_restart(self):
        poison = self.update(3)
        for _ in range(2):
            with self.assertRaises(NetworkError):
                await self.dispatch(poison)
            await self.queue.close()
            self.state.close()
            self.state = StateStore(self.path)
            self.queue = self.make_queue()
        await self.dispatch(poison)
        await self.queue.close()
        self.state.close()
        self.state = StateStore(self.path)
        self.queue = self.make_queue()
        self.queue.resume_notices()
        await asyncio.wait_for(self.queue.put(poison), .1)
        self.assertEqual(self.queue.journal.record(3)["attempts"], 3)
        self.notify.assert_awaited_once()

    async def test_slow_notice_does_not_hold_following_button(self):
        entered, release = asyncio.Event(), asyncio.Event()
        async def notify(number):
            entered.set()
            await release.wait()
        self.queue.notify = notify
        try:
            for _ in range(2):
                with self.assertRaises(NetworkError):
                    await self.dispatch(self.update(4))
            await self.dispatch(self.update(4))
            await entered.wait()
            await asyncio.wait_for(self.dispatch(self.update(5, button=True), success=True), .1)
        finally:
            release.set()
            await self.queue.close()

    async def test_failed_quarantine_commit_never_acknowledges(self):
        for _ in range(2):
            with self.assertRaises(NetworkError):
                await self.dispatch(self.update(6))
        original = self.state.set_setting
        def fail_quarantine(key, value):
            if '"quarantined"' in value:
                raise OSError("disk unavailable")
            return original(key, value)
        self.state.set_setting = fail_quarantine
        with self.assertRaises(NetworkError):
            await self.dispatch(self.update(6))
        self.notify.assert_not_awaited()
        self.state.set_setting = original
        await self.dispatch(self.update(6))

    async def test_ambiguous_notice_is_recorded_without_repeated_sends(self):
        self.notify.side_effect = NetworkError("response lost")
        for _ in range(2):
            with self.assertRaises(NetworkError):
                await self.dispatch(self.update(7))
        await self.dispatch(self.update(7))
        await self.queue.close()
        self.assertEqual(self.queue.journal.record(7)["notice"], "unknown")
        self.queue.resume_notices()
        await self.queue.put(self.update(7))
        await self.dispatch(self.update(8, button=True), success=True)
        self.notify.assert_awaited_once()

    async def test_restart_recovers_notice_pending_after_quarantine_commit(self):
        update = self.update(9)
        self.queue.journal.save(9, {"attempts": 3, "status": "quarantined",
                                   "update": json.loads(update.to_json()), "notice": "pending"})
        # Crash after quarantine commit but before indexing/scheduling its alert.
        self.state.close()
        self.state = StateStore(self.path)
        self.queue = self.make_queue()
        await self.queue.put(update)
        await self.queue.close()
        self.notify.assert_awaited_once_with(9)
        self.assertEqual(self.queue.journal.record(9)["notice"], "sent")

    async def test_restart_does_not_resend_ambiguous_inflight_notice(self):
        self.queue.journal.save(10, {"attempts": 3, "status": "quarantined", "notice": "sending"})
        self.queue.journal.queue_notice(10)
        self.state.close()
        self.state = StateStore(self.path)
        self.queue = self.make_queue()
        self.queue.resume_notices()
        await self.queue.put(self.update(10))
        self.notify.assert_not_awaited()
        self.assertEqual(self.queue.journal.record(10)["notice"], "unknown")

    async def test_definite_rejection_retries_after_restart_without_blocking_buttons(self):
        self.notify.side_effect = RetryAfter(30)
        for _ in range(2):
            with self.assertRaises(NetworkError):
                await self.dispatch(self.update(11))
        await self.dispatch(self.update(11))
        await self.queue.close()
        self.assertEqual(self.queue.journal.record(11)["notice"], "pending")
        await self.dispatch(self.update(12, button=True), success=True)
        self.state.close()
        self.state = StateStore(self.path)
        self.queue = self.make_queue()
        record = self.queue.journal.record(11)
        record["notice_retry_at"] = 0  # Backoff has elapsed during restart.
        self.queue.journal.save(11, record)
        self.notify.side_effect = None
        self.queue.resume_notices()
        await self.queue.close()
        self.assertEqual(self.notify.await_count, 2)
        self.assertEqual(self.queue.journal.record(11)["notice"], "sent")
        self.queue.resume_notices()
        await self.queue.put(self.update(11))
        self.assertEqual(self.notify.await_count, 2)


    async def test_transient_failures_wait_past_poison_limit_then_admit_once(self):
        for number, failure in enumerate((sqlite3.OperationalError("database is locked"),
                        sqlite3.OperationalError("database table is locked"),
                        OSError(errno.EIO, "inbox unavailable")), start=20):
            update = self.update(number)
            with patch("starling.intake.asyncio.sleep", new_callable=AsyncMock) as sleep:
                for _ in range(5):
                    put = asyncio.create_task(self.queue.put(update))
                    self.assertIs(await self.queue.get(), update)
                    self.queue.record_error(update, failure)
                    self.queue.task_done()
                    with self.assertRaises(NetworkError):
                        await put
                delays = [call.args[0] for call in sleep.await_args_list]
                self.assertEqual(len(delays), 5)
                self.assertGreater(delays[-1], delays[0])
                self.assertNotEqual(self.queue.journal.record(number).get("status"), "quarantined")
                self.assertEqual(self.queue.journal.record(number).get("attempts", 0), 0)
            self.notify.assert_not_awaited()
        await self.dispatch(update, success=True)
        self.assertTrue(self.queue.empty())

    async def test_explicit_retry_survives_restart_with_original_payload(self):
        update = self.update(21)
        self.queue.journal.save(21, {"attempts": 3, "status": "quarantined",
                                    "update": json.loads(update.to_json()), "notice": "sent"})
        self.queue.request_retry(21, None)
        await self.queue.close()  # Process stops before dispatch.
        self.state.close()
        self.state = StateStore(self.path)
        self.queue = self.make_queue()
        self.queue.resume_retries(None)
        replay = await asyncio.wait_for(self.queue.get(), .2)
        self.assertEqual(json.loads(replay.to_json()), json.loads(update.to_json()))
        self.admitted.add(21)
        self.queue.task_done()
        await asyncio.wait_for(self.queue.join(), .2)
        await asyncio.sleep(0)
        self.assertFalse(self.queue.journal.record(21).get("retry_requested"))
        self.assertEqual(self.queue.journal.record(21)["status"], "admitted")
        self.assertFalse(self.queue.request_retry(21, None))


    async def test_database_busy_before_failure_record_waits_without_dispatch(self):
        original = self.queue.journal.record
        with patch.object(self.queue.journal, "record", side_effect=sqlite3.OperationalError("database is busy")):
            with patch("starling.intake.asyncio.sleep", new_callable=AsyncMock) as sleep:
                for _ in range(5):
                    with self.assertRaises(NetworkError):
                        await self.queue.put(self.update(30))
                self.assertEqual([call.args[0] for call in sleep.await_args_list], [1, 2, 4, 8, 16])
        self.assertEqual(original(30), {})
        self.assertTrue(self.queue.empty())
        self.notify.assert_not_awaited()
        await self.dispatch(self.update(30), success=True)

    async def test_queue_exposes_complete_payload_and_accepts_explicit_retry(self):
        payload = json.loads(self.update(31).to_json())
        payload["message"]["text"] = "Сохранить целиком: " + "текст " * 2000
        payload["message"]["reply_to_message"] = {"message_id": 99, "text": "quoted target", "date": 1,
                                                        "chat": {"id": 100, "type": "private"}}
        self.queue.journal.save(31, {"attempts": 3, "status": "quarantined",
                                    "update": payload, "notice": "sent"})
        bridge = Bridge.__new__(Bridge)
        bridge.state = self.state
        bridge.allowed = lambda update: True
        bridge.remember_chat = lambda update: None
        message = SimpleNamespace(reply_text=AsyncMock(), reply_document=AsyncMock())
        update = SimpleNamespace(effective_message=message)
        context = SimpleNamespace(args=[], bot=None, application=SimpleNamespace(update_queue=self.queue))
        await bridge.queue(update, context)
        self.assertIn("/queue retry 31", message.reply_text.await_args_list[0].args[0])
        self.assertIn("Сохранить целиком", message.reply_text.await_args_list[0].args[0])
        document = message.reply_document.await_args.kwargs["document"]
        self.assertEqual(json.loads(document.getvalue()), payload)
        context.args = ["retry", "31"]
        await bridge.queue(update, context)
        replay = await asyncio.wait_for(self.queue.get(), .2)
        self.assertEqual(replay.update_id, 31)
        self.assertEqual(replay.effective_message.text, payload["message"]["text"])
        self.admitted.add(31)
        self.queue.task_done()
        await asyncio.sleep(0)

    async def test_error_handler_records_transient_even_when_admission_lookup_fails(self):
        from telegram.ext import ApplicationHandlerStop
        bridge = Bridge.__new__(Bridge)
        bridge.state = self.state
        update = self.update(32)
        context = SimpleNamespace(error=OSError(errno.EIO, "temporary inbox failure"),
                                  application=SimpleNamespace(update_queue=self.queue))
        with patch.object(self.state, "update_processed", side_effect=sqlite3.OperationalError("database is locked")):
            with self.assertRaises(ApplicationHandlerStop):
                await bridge.error_handler(update, context)
        self.assertTrue(self.queue.transient(self.queue._errors[32]))


    async def test_missing_or_different_errors_are_not_a_deterministic_poison_streak(self):
        update = self.update(33)
        with patch("starling.intake.asyncio.sleep", new_callable=AsyncMock):
            for failure in (ValueError("first"), RuntimeError("second"), ValueError("third"), None):
                put = asyncio.create_task(self.queue.put(update))
                self.assertIs(await self.queue.get(), update)
                if failure is not None:
                    self.queue.record_error(update, failure)
                self.queue.task_done()
                with self.assertRaises(NetworkError):
                    await put
                self.assertNotEqual(self.queue.journal.record(33).get("status"), "quarantined")
        self.notify.assert_not_awaited()


    async def test_rejected_inflight_notice_preserves_explicit_retry(self):
        update = self.update(34)
        self.queue.journal.save(34, {"attempts": 3, "status": "quarantined",
                                    "update": json.loads(update.to_json()), "notice": "pending"})
        entered, reject = asyncio.Event(), asyncio.Event()
        async def notify(update_id):
            entered.set()
            await reject.wait()
            raise RetryAfter(30)
        self.queue.notify = notify
        self.queue.journal.queue_notice(34)
        self.queue.resume_notices()
        notice = self.queue._notices[34]
        await entered.wait()
        try:
            self.assertTrue(self.queue.request_retry(34, None))
            replay = await asyncio.wait_for(self.queue.get(), .2)
            reject.set()
            await notice
            record = self.queue.journal.record(34)
            self.assertTrue(record["retry_requested"])
            self.assertEqual(record["status"], "retrying")
            self.assertEqual(record["attempts"], 0)
            self.admitted.add(replay.update_id)
            self.queue.task_done()
            await self.queue.join()
            await asyncio.sleep(0)
            final = self.queue.journal.record(34)
            self.assertEqual(final["status"], "admitted")
            self.assertEqual(final["notice"], "pending")
            self.assertIn("notice_retry_at", final)
        finally:
            reject.set()

    async def test_admission_commit_preserves_notice_completed_during_dispatch(self):
        update = self.update(35)
        self.queue.journal.save(35, {"attempts": 3, "status": "quarantined",
                                    "update": json.loads(update.to_json()), "notice": "pending"})
        entered, deliver = asyncio.Event(), asyncio.Event()
        async def notify(update_id):
            entered.set()
            await deliver.wait()
        self.queue.notify = notify
        self.queue.journal.queue_notice(35)
        self.queue.resume_notices()
        notice = self.queue._notices[35]
        await entered.wait()
        try:
            self.assertTrue(self.queue.request_retry(35, None))
            replay = await asyncio.wait_for(self.queue.get(), .2)
            deliver.set()
            await notice
            self.admitted.add(replay.update_id)
            self.queue.task_done()
            await self.queue.join()
            await asyncio.sleep(0)
            self.assertEqual(self.queue.journal.record(35)["notice"], "sent")
            self.assertEqual(self.queue.journal.record(35)["status"], "admitted")
        finally:
            deliver.set()


    async def test_old_notice_cannot_complete_a_new_quarantine_cycle(self):
        update = self.update(36)
        self.queue.max_attempts = 1
        self.queue.journal.save(36, {"attempts": 3, "status": "quarantined",
                                    "update": json.loads(update.to_json()), "notice": "pending",
                                    "notice_generation": 1})
        entered, deliver = asyncio.Event(), asyncio.Event()
        calls = []
        async def notify(update_id):
            calls.append(update_id)
            if len(calls) == 1:
                entered.set()
                await deliver.wait()
        self.queue.notify = notify
        self.queue.journal.queue_notice(36)
        self.queue.resume_notices()
        notice = self.queue._notices[36]
        await entered.wait()
        try:
            self.assertTrue(self.queue.request_retry(36, None))
            replay = await asyncio.wait_for(self.queue.get(), .2)
            self.queue.record_error(replay, ValueError("still deterministic"))
            self.queue.task_done()
            await self.queue.join()
            await asyncio.sleep(0)
            self.assertEqual(self.queue.journal.record(36)["status"], "quarantined")
            deliver.set()
            await notice
            await self.queue.close()
            self.assertEqual(calls, [36, 36])
            self.assertEqual(self.queue.journal.record(36)["notice"], "sent")
        finally:
            deliver.set()
