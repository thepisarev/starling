"""Keep polling acknowledgement behind durable admission or poison quarantine."""
from __future__ import annotations

import asyncio
import errno
import json
import logging
import sqlite3
import time
from typing import Awaitable, Callable

from telegram import Update
from telegram.error import BadRequest, Forbidden, InvalidToken, NetworkError, RetryAfter, TimedOut

logger = logging.getLogger(__name__)


class AdmissionJournal:
    """Sparse failure records in the existing FULL-synchronous bridge database."""

    def __init__(self, state) -> None:
        self.state = state

    def record(self, update_id: int) -> dict:
        return json.loads(self.state.get_setting(f"intake_failure:{update_id}") or "{}")

    def save(self, update_id: int, record: dict) -> None:
        self.state.set_setting(f"intake_failure:{update_id}", json.dumps(record))

    def records(self) -> list[tuple[int, dict]]:
        return [(int(key.split(":", 1)[1]), json.loads(value))
                for key, value in self.state.settings_with_prefix("intake_failure:")]

    def pending(self) -> list[int]:
        return json.loads(self.state.get_setting("intake_pending_notices") or "[]")

    def queue_notice(self, update_id: int) -> None:
        pending = self.pending()
        if update_id not in pending:
            self.state.set_setting("intake_pending_notices", json.dumps([*pending, update_id]))

    def finish_notice(self, update_id: int, status: str, *, generation: int | None = None) -> bool:
        record = self.record(update_id)
        if generation is not None and record.get("notice_generation", 0) != generation:
            return False
        record["notice"] = status
        self.save(update_id, record)
        self.state.set_setting("intake_pending_notices",
                               json.dumps([item for item in self.pending() if item != update_id]))
        return True


class AdmissionQueue(asyncio.Queue):
    def __init__(self, admitted: Callable[[Update], bool], *, journal: AdmissionJournal,
                 notify: Callable[[int], Awaitable[None]], max_attempts: int = 3) -> None:
        super().__init__()
        if max_attempts < 1:
            raise ValueError("max_attempts must be positive")
        self.admitted = admitted
        self.journal = journal
        self.notify = notify
        self.max_attempts = max_attempts
        self.transient_retry_seconds = 600
        self._errors: dict[int, object] = {}
        self._transient_attempts: dict[int, int] = {}
        self._retries: dict[int, asyncio.Task] = {}
        self._notices: dict[int, asyncio.Task] = {}
        self._notice_timers: dict[int, asyncio.TimerHandle] = {}
        self._closing = False

    def record_error(self, update: Update, error: object) -> None:
        # Exception text can contain secrets. The original update is retained
        # only in the owner-private database; the public log gets IDs/classes.
        self._errors[update.update_id] = error

    @staticmethod
    def transient(error: object) -> bool:
        if isinstance(error, (BadRequest, Forbidden, InvalidToken)):
            return False
        if isinstance(error, (TimedOut, NetworkError, RetryAfter)):
            return True
        if isinstance(error, OSError):
            # Resource pressure (ENOMEM, EMFILE, ENFILE), dropped pipes and
            # timeouts (TimeoutError has no errno) pass on a 4 GB host: wait.
            # Only errors a retry cannot change go straight to quarantine.
            return error.errno not in {
                errno.ENOENT, errno.EACCES, errno.EPERM, errno.EISDIR, errno.ENOTDIR,
                errno.EROFS, errno.ENAMETOOLONG, errno.EINVAL, errno.ELOOP,
            }
        if isinstance(error, sqlite3.OperationalError):
            code = getattr(error, "sqlite_errorcode", 0)
            return (code & 0xff) in {sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED} or any(
                word in str(error).lower() for word in ("busy", "locked"))
        return False

    async def _wait_transient(self, update_id: int, error: object = None,
                              *, remaining: float | None = None) -> None:
        attempt = min(self._transient_attempts.get(update_id, 0) + 1, 7)
        self._transient_attempts[update_id] = attempt
        delay = min(60, 2 ** (attempt - 1))
        if isinstance(error, RetryAfter):
            delay = error.retry_after
            if hasattr(delay, "total_seconds"):
                delay = delay.total_seconds()
            delay = max(0, float(delay))
        await asyncio.sleep(delay if remaining is None else min(delay, remaining))

    def request_retry(self, update_id: int, bot) -> bool:
        record = self.journal.record(update_id)
        if record.get("status") != "quarantined" or not record.get("update"):
            return False
        # One durable flag survives the gap between the owner's command and
        # dispatch. Replaying the original update preserves its dedupe identity.
        record.update(status="retrying", attempts=0, retry_requested=True)
        record.pop("transient_since", None)
        self._transient_attempts.pop(update_id, None)
        self.journal.save(update_id, record)
        self.resume_retries(bot)
        return True

    def resume_retries(self, bot) -> None:
        if self._closing:
            return
        for update_id, record in self.journal.records():
            if record.get("retry_requested") and update_id not in self._retries:
                self._retries[update_id] = asyncio.create_task(self._retry(update_id, bot))

    async def _retry(self, update_id: int, bot) -> None:
        try:
            while not self._closing:
                try:
                    record = self.journal.record(update_id)
                    if not record.get("retry_requested"):
                        return
                    await self.put(Update.de_json(record["update"], bot))
                    return
                except NetworkError:
                    # put already applies backoff for transient admission errors.
                    await asyncio.sleep(1)
                except (OSError, sqlite3.Error):
                    # The journal lookup above can fail before put is reached.
                    await self._wait_transient(update_id)
        finally:
            self._retries.pop(update_id, None)

    def resume_notices(self) -> None:
        if self._closing:
            return
        for update_id in self.journal.pending():
            if update_id in self._notices or update_id in self._notice_timers:
                continue
            record = self.journal.record(update_id)
            if record.get("notice") == "sending":
                # Telegram sendMessage has no idempotency key. Never duplicate
                # an alert whose acceptance was interrupted by process death.
                self.journal.finish_notice(update_id, "unknown")
                logger.error("Intake quarantine %s notification outcome unknown", update_id)
            elif record.get("notice") == "pending":
                delay = max(0, float(record.get("notice_retry_at", 0)) - time.time())
                if delay:
                    self._notice_timers[update_id] = asyncio.get_running_loop().call_later(
                        delay, self._resume_notice, update_id)
                else:
                    self._notices[update_id] = asyncio.create_task(self._notify(update_id))

    def _resume_notice(self, update_id: int) -> None:
        self._notice_timers.pop(update_id, None)
        self.resume_notices()

    async def _notify(self, update_id: int) -> None:
        retry = False
        try:
            record = self.journal.record(update_id)
            generation = record.get("notice_generation", 0)
            record["notice"] = "sending"
            self.journal.save(update_id, record)
            try:
                await asyncio.wait_for(self.notify(update_id), timeout=10)
            except (RetryAfter, Forbidden, BadRequest) as exc:
                # Telegram explicitly rejected this request, so retrying cannot
                # duplicate a delivered alert. Backoff is durable and detached.
                retry_after = exc.retry_after if isinstance(exc, RetryAfter) else 60
                if hasattr(retry_after, "total_seconds"):
                    retry_after = retry_after.total_seconds()
                # The owner may have requested replay while sendMessage was
                # in flight. Change only notice fields on the current record.
                record = self.journal.record(update_id)
                if record.get("notice_generation", 0) == generation:
                    record.update(notice="pending", notice_retry_at=time.time() + max(1, float(retry_after)))
                    self.journal.save(update_id, record)
                retry = True
            except BaseException:
                retry = not self.journal.finish_notice(update_id, "unknown", generation=generation)
                raise
            else:
                retry = not self.journal.finish_notice(update_id, "sent", generation=generation)
        except asyncio.CancelledError:
            raise
        except Exception:
            # Quarantine is already durable. Notification errors must neither
            # drop it nor place all later Telegram updates behind this alert.
            logger.exception("Unable to notify owner of quarantined update %s", update_id)
        finally:
            self._notices.pop(update_id, None)
            if retry:
                self.resume_notices()

    async def close(self) -> None:
        self._closing = True
        for timer in self._notice_timers.values():
            timer.cancel()
        self._notice_timers.clear()
        retries = list(self._retries.values())
        for task in retries:
            task.cancel()
        if retries:
            await asyncio.gather(*retries, return_exceptions=True)
        if self._notices:
            await asyncio.gather(*list(self._notices.values()), return_exceptions=True)

    async def put(self, item: object) -> None:
        if not isinstance(item, Update):
            await super().put(item)
            return
        try:
            record = self.journal.record(item.update_id)
            if record.get("status") == "quarantined":
                # A failed batch can replay earlier members after quarantine.
                # Complete the notice index before allowing offset advancement.
                if record.get("notice") == "pending":
                    self.journal.queue_notice(item.update_id)
                self.resume_notices()
                return
            await super().put(item)
            # PTB dispatch is serial; task_done follows all handlers. Updater
            # advances offset only once every put in this batch has succeeded.
            await self.join()
            # Notice completion and owner retry can commit while dispatch runs.
            # Never overwrite their fields with the pre-dispatch snapshot.
            record = self.journal.record(item.update_id)
            if self.admitted(item):
                self._errors.pop(item.update_id, None)
                self._transient_attempts.pop(item.update_id, None)
                if record:
                    record.update(status="admitted", retry_requested=False)
                    record.pop("transient_since", None)
                    self.journal.save(item.update_id, record)
                return
            error = self._errors.pop(item.update_id, None)
            transient_expired = False
            if error is None or self.transient(error):
                # Keep the retry budget durable: a restart must not silently
                # give a failing update another ten minutes at the FIFO head.
                started = float(record.setdefault("transient_since", time.time()))
                self.journal.save(item.update_id, record)
                remaining = self.transient_retry_seconds - (time.time() - started)
                if remaining > 0:
                    await self._wait_transient(item.update_id, error, remaining=remaining)
                if time.time() - started < self.transient_retry_seconds:
                    raise NetworkError("Telegram admission temporarily unavailable")
                transient_expired = True
                record = self.journal.record(item.update_id)
            error_name = type(error).__name__ if error is not None else "MissingAdmission"
            attempts = (int(record.get("attempts", 0)) + 1
                        if record.get("error") == error_name else 1)
            quarantined = transient_expired or attempts >= self.max_attempts
            record.update(attempts=attempts, update=json.loads(item.to_json()), error=error_name,
                          status="quarantined" if quarantined else "retrying",
                          retry_requested=bool(record.get("retry_requested")) and not quarantined)
            if quarantined:
                self._transient_attempts.pop(item.update_id, None)
                # A newly failed replay is a new quarantine cycle; its alert
                # starts fresh, while intermediate failures keep the old result.
                record.update(notice="pending", notice_retry_at=0,
                              notice_generation=int(record.get("notice_generation", 0)) + 1)
            self.journal.save(item.update_id, record)
            if record["status"] == "quarantined":
                self.journal.queue_notice(item.update_id)
                self.resume_notices()
                return
        except (OSError, ValueError, RuntimeError, sqlite3.Error) as exc:
            if self.transient(exc):
                await self._wait_transient(item.update_id)
            raise NetworkError("Unable to durably quarantine Telegram update") from exc
        raise NetworkError("Telegram update has not been durably admitted")
