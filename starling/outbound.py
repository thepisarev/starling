"""One Telegram transport budget, including PTB shortcuts and raw rich sends."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from contextvars import ContextVar
import math
import logging
import time
from datetime import timedelta
from typing import Any, Awaitable, Callable, TypeVar

from telegram.error import BadRequest, Forbidden, InvalidToken, RetryAfter, TelegramError
from telegram.ext import BaseRateLimiter

T = TypeVar("T")


class ActivityFrameSkipped(TelegramError):
    """No spare transport capacity for an optional card or draft."""


def _retry_seconds(exc: RetryAfter) -> float:
    delay = exc.retry_after
    return delay.total_seconds() if isinstance(delay, timedelta) else float(delay)


class OutboundLimiter(BaseRateLimiter[None]):
    """Budget bursts without dropping requests or replaying an unknown outcome.

    PTB invokes this at its transport boundary, so Message/CallbackQuery
    shortcuts and new API endpoints share it. Cloud rich-message calls
    use ``call`` with the same instance. The existing durable background pause
    is an admission policy; this budget also covers immediate owner signals.

    Telegram recommends at most one message per second in a single chat:
    https://core.telegram.org/bots/faq#my-bot-is-hitting-limits-how-do-i-avoid-this
    The same guidance permits short bursts. This owner-only bridge allows 20
    calls up front (five four-call receipt/reaction cycles), then refills at
    one per second. Twenty is our burst allowance, not a guaranteed Telegram
    quota; RetryAfter still governs actual flood limits. Edits and reactions
    share the bucket; callback acknowledgements and file lookup bypass it.
    """

    def __init__(
        self,
        interval: float = 1.0,
        *,
        capacity: int = 20,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        observe_result: Callable[[str, dict[str, Any], Any], None] | None = None,
        message_ledger: Any = None,
    ) -> None:
        if not math.isfinite(interval) or interval <= 0:
            raise ValueError("outbound interval must be finite and positive")
        if not math.isfinite(capacity) or capacity < 1:
            raise ValueError("outbound capacity must be finite and at least one")
        self._interval = interval
        self._capacity = capacity
        self._tokens = float(capacity)
        self._updated_at: float | None = None
        self._clock = clock
        self._sleep = sleep
        self._lock = asyncio.Lock()
        self._waiting = 0
        self._blocked_until = 0.0
        self._activity_until = 0.0
        self._activity = ContextVar("outbound_activity_slot", default=False)
        self._observe_result = observe_result
        self._ledger = message_ledger
        self._nested = ContextVar("outbound_reserved", default=False)

    async def initialize(self) -> None:
        pass

    async def shutdown(self) -> None:
        pass

    async def call(self, callback: Callable[..., Awaitable[T]], *args: Any, **kwargs: Any) -> T:
        return await self._call(callback, args, kwargs)

    def _refill(self) -> float:
        now = self._clock()
        if self._updated_at is not None:
            self._tokens = min(self._capacity,
                               self._tokens + (now - self._updated_at) / self._interval)
        self._updated_at = now
        return now

    def activity_available(self) -> bool:
        now = self._refill()
        return (self._waiting == 0 and self._tokens >= 2
                and now >= max(self._blocked_until, self._activity_until))

    @contextmanager
    def activity_slot(self, *, consume: bool = True):
        """Skip optional calls when busy. Typing can use spare capacity without charging a reply."""
        if not self.activity_available():
            raise ActivityFrameSkipped("No spare outbound slot")
        if consume:
            self._tokens -= 1
        token = self._activity.set(True)
        try:
            yield
        except RetryAfter as exc:
            self._activity_until = max(self._activity_until, self._clock() + _retry_seconds(exc))
            raise
        finally:
            self._activity.reset(token)

    async def _reserve(self) -> None:
        async with self._lock:
            while True:
                now = self._refill()
                delay = max(self._blocked_until - now, (1 - self._tokens) * self._interval)
                if delay <= 0:
                    self._tokens -= 1
                    return
                # RetryAfter can extend the deadline while this task sleeps.
                # Fractional refill can leave a sub-ULP deficit; always wait
                # long enough for the monotonic timestamp to advance.
                await self._sleep(max(delay, math.ulp(now)))

    async def _call(
        self, callback: Callable[..., Awaitable[T]], args: Any, kwargs: dict[str, Any],
        *, bypass_bucket: bool = False,
    ) -> T:
        if self._activity.get():
            return await callback(*args, **kwargs)
        if bypass_bucket:
            # Do not queue behind a reservation waiting for a token. A server
            # cooldown still applies, including 429s from exempt endpoints.
            while (delay := self._blocked_until - self._clock()) > 0:
                await self._sleep(delay)
        else:
            self._waiting += 1
            try:
                await self._reserve()
            finally:
                self._waiting -= 1
        try:
            return await callback(*args, **kwargs)
        except RetryAfter as exc:
            # No await here: the event loop cannot interleave this update with
            # a reservation. Do not wait behind a sleeping reservation's lock.
            self._blocked_until = max(self._blocked_until, self._clock() + _retry_seconds(exc))
            raise

    async def process_request(
        self,
        callback: Callable[..., Awaitable[Any]],
        args: Any,
        kwargs: dict[str, Any],
        endpoint: str,
        data: dict[str, Any],
        rate_limit_args: None,
    ) -> Any:
        return await self._dispatch(callback, args, kwargs, endpoint, data)

    async def guarded_call(self, callback, *, endpoint, data, guard):
        """Revalidate after quota/cooldown, then reuse that slot in nested PTB.

        The callback and guard run without an intervening await before entering
        the real transport. None means the guard cancelled an obsolete notice.
        """
        return await self._dispatch(callback, (), {}, endpoint, data, guard=guard)

    async def _dispatch(self, callback, args, kwargs, endpoint, data, *, guard=None):
        if self._nested.get():
            return await callback(*args, **kwargs)

        async def invoke():
            if guard is not None:
                if self._ledger is not None and self._ledger._history is None:
                    await self._ledger.run(self._ledger.pending)
                valid = self._ledger.check_guard(None, guard) if self._ledger is not None else guard()
                if not valid:
                    return None
            attempt = await self._ledger.start_send(endpoint, data) if self._ledger is not None else None
            if guard is not None and self._ledger is not None and not self._ledger.check_guard(attempt, guard):
                await self._ledger.run(self._ledger.finish_send, attempt, rejected=True)
                return None
            token = self._nested.set(True)
            try:
                result = await callback(*args, **kwargs)
            except BaseException as exc:
                if self._ledger is not None:
                    await self._ledger.run(self._ledger.finish_send, attempt,
                        rejected=isinstance(exc, (RetryAfter, BadRequest, Forbidden, InvalidToken)),
                        endpoint=endpoint, data=data, unbounded=True)
                raise
            else:
                if self._ledger is not None:
                    await self._ledger.run(self._ledger.finish_send, attempt, result=result, endpoint=endpoint, data=data)
                elif self._observe_result is not None:
                    try:
                        self._observe_result(endpoint, data, result)
                    except Exception as exc:
                        logging.getLogger(__name__).error("Outbound observation failed: %s", type(exc).__name__)
                return result
            finally:
                self._nested.reset(token)

        return await self._call(invoke, (), {},
                                bypass_bucket=endpoint in {"answerCallbackQuery", "getFile"})
