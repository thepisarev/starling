import asyncio
import tempfile
import unittest
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from telegram import Bot
from telegram.error import RetryAfter, TimedOut

from starling.bot import Bridge
from starling.config import Config


class Clock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def __call__(self):
        return self.now

    async def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class OutboundTests(unittest.IsolatedAsyncioTestCase):
    async def test_normal_message_signals_do_not_wait_for_budget(self):
        from starling.outbound import OutboundLimiter
        clock = Clock()
        limiter = OutboundLimiter(clock=clock, sleep=clock.sleep)
        signals = []

        async def dispatch(signal):
            signals.append((signal, clock()))

        for endpoint, signal in (("setMessageReaction", "👀"), ("sendMessage", "receipt"),
                                 ("setMessageReaction", "👌"), ("editMessageText", "edit")):
            await limiter.process_request(dispatch, (signal,), {}, endpoint, {}, None)
        self.assertEqual(signals, [(signal, 0.0) for signal in ("👀", "receipt", "👌", "edit")])
        self.assertEqual(clock.sleeps, [])

    async def test_clearing_reaction_serializes_empty_list(self):
        with tempfile.TemporaryDirectory() as root:
            config = Config("123:test", 1, Path("/bin/false"), Path(root),
                            "test", "https://example.invalid", "test", 1200, 1024, 1)
            bridge = Bridge(config)
            application = bridge.build_application()
            requests = []

            async def dispatch(_bot, endpoint, data, **kwargs):
                requests.append((endpoint, data))
                return True

            try:
                with patch.object(Bot, "_do_post", dispatch):
                    self.assertTrue(await bridge._set_delivery_reaction(application.bot, 1, 2, ""))
                self.assertEqual(requests[0][0], "setMessageReaction")
                self.assertEqual(requests[0][1]["reaction"], [])
            finally:
                await application.update_queue.close()
                bridge.state.close()

    async def test_bridge_cloud_send_uses_telegram_transport_budget(self):
        with tempfile.TemporaryDirectory() as root:
            config = Config("123:test", 1, Path("/bin/false"), Path(root),
                            "test", "https://example.invalid", "test", 1200, 1024, 1,
                            telegram_api_base="http://127.0.0.1:8081")
            bridge = Bridge(config)
            clock = Clock()
            try:
                bridge.outbound._clock, bridge.outbound._sleep = clock, clock.sleep
                calls = []

                async def preceding_output():
                    calls.append(clock())

                class Client:
                    async def post(self, url, json):
                        calls.append(clock())
                        return SimpleNamespace(status_code=200, json=lambda: {
                            "ok": True, "result": {"message_id": 77}})

                bridge.rich_send_client = Client()
                for _ in range(20):
                    await bridge.outbound.call(preceding_output)
                ids = await bridge._send_rich_markdown(SimpleNamespace(), 1, "**Body**")
                self.assertEqual(ids, [77])
                self.assertEqual(calls, [0.0] * 20 + [1.0])
            finally:
                bridge.state.close()

    async def test_application_routes_messages_edits_reactions_through_same_limiter(self):
        with tempfile.TemporaryDirectory() as root:
            config = Config("123:test", 1, Path("/bin/false"), Path(root),
                            "test", "https://example.invalid", "test", 1200, 1024, 1)
            bridge = Bridge(config)
            application = bridge.build_application()
            try:
                limiter = application.bot.rate_limiter
                self.assertIsNotNone(limiter, "outgoing edits and reactions bypass the limiter")
                self.assertIs(limiter, bridge.outbound)
                clock = Clock()
                limiter._clock, limiter._sleep = clock, clock.sleep
                calls = []

                async def dispatch(_bot, endpoint, data, **kwargs):
                    calls.append((endpoint, clock()))
                    return True

                with patch.object(Bot, "_do_post", dispatch):
                    for endpoint in ("sendMessage", "editMessageText", "setMessageReaction",
                                     "editMessageReplyMarkup", "deleteMessage", "sendRichMessage") * 4:
                        await application.bot._post(endpoint, {"chat_id": 1})
                self.assertEqual([stamp for _, stamp in calls], [0.0] * 20 + [1.0, 2.0, 3.0, 4.0])
            finally:
                await application.update_queue.close()
                bridge.state.close()

    async def test_concurrent_outputs_and_cloud_share_one_budget(self):
        from starling.outbound import OutboundLimiter
        clock = Clock()
        limiter = OutboundLimiter(interval=0.1, capacity=1, clock=clock, sleep=clock.sleep)
        calls = []

        async def dispatch(endpoint):
            calls.append((endpoint, clock()))
            return endpoint

        results = await asyncio.gather(
            limiter.process_request(dispatch, ("sendMessage",), {}, "sendMessage", {}, None),
            limiter.call(dispatch, "cloud sendRichMessage"),
            limiter.process_request(dispatch, ("setMessageReaction",), {}, "setMessageReaction", {}, None),
        )
        self.assertEqual(results, ["sendMessage", "cloud sendRichMessage", "setMessageReaction"])
        self.assertEqual([stamp for _, stamp in calls], [0.0, 0.1, 0.2])

    async def test_retry_after_from_cloud_delays_next_telegram_output_without_replaying(self):
        from starling.outbound import OutboundLimiter
        for retry_after in (3, timedelta(seconds=3)):
            with self.subTest(retry_after=retry_after):
                clock = Clock()
                limiter = OutboundLimiter(clock=clock, sleep=clock.sleep)
                calls = []

                async def limited():
                    calls.append(clock())
                    raise RetryAfter(retry_after)

                with self.assertRaises(RetryAfter):
                    await limiter.call(limited)

                async def success():
                    return clock()

                self.assertEqual(await limiter.call(success), 3.0)
                self.assertEqual(calls, [0.0])

    async def test_timeout_is_not_replayed_and_still_consumes_slot(self):
        from starling.outbound import OutboundLimiter
        clock = Clock()
        limiter = OutboundLimiter(interval=0.1, capacity=1, clock=clock, sleep=clock.sleep)
        calls = []

        async def unknown():
            calls.append(clock())
            raise TimedOut()

        with self.assertRaises(TimedOut):
            await limiter.call(unknown)

        async def next_output():
            return clock()

        self.assertEqual(await limiter.call(next_output), 0.1)
        self.assertEqual(calls, [0.0])

    async def test_cancellation_while_waiting_never_dispatches(self):
        from starling.outbound import OutboundLimiter
        waiting = asyncio.Event()

        async def sleep(_seconds):
            waiting.set()
            await asyncio.Event().wait()

        limiter = OutboundLimiter(capacity=1, clock=lambda: 0, sleep=sleep)
        calls = []

        async def dispatch():
            calls.append("sent")

        await limiter.call(dispatch)
        pending = asyncio.create_task(limiter.call(dispatch))
        await waiting.wait()
        pending.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await pending
        self.assertEqual(calls, ["sent"])
        self.assertFalse(limiter._lock.locked())

    async def test_refill_is_fractional_and_capped_after_idle(self):
        from starling.outbound import OutboundLimiter
        clock = Clock()
        limiter = OutboundLimiter(clock=clock, sleep=clock.sleep)

        async def dispatch():
            return clock()

        self.assertEqual([await limiter.call(dispatch) for _ in range(20)], [0.0] * 20)
        clock.now += 0.25
        self.assertEqual(await limiter.call(dispatch), 1.0)
        self.assertEqual(clock.sleeps, [0.75])
        clock.now += 100
        self.assertEqual([await limiter.call(dispatch) for _ in range(20)], [101.0] * 20)
        self.assertEqual(await limiter.call(dispatch), 102.0)

    async def test_fractional_interval_keeps_progressing_at_large_timestamps(self):
        from starling.outbound import OutboundLimiter
        for start in (0.0, 1_000_000.123456):
            with self.subTest(start=start):
                clock = Clock()
                clock.now = start

                async def sleep(seconds):
                    self.assertLess(len(clock.sleeps), 300, "refill stopped advancing the clock")
                    await clock.sleep(seconds)

                async def dispatch():
                    return clock()

                limiter = OutboundLimiter(interval=0.1, capacity=1, clock=clock, sleep=sleep)
                starts = [await limiter.call(dispatch) for _ in range(100)]
                self.assertTrue(all(right > left for left, right in zip(starts, starts[1:])))
                self.assertAlmostEqual(starts[-1] - start, 9.9, places=6)

    async def test_callbacks_and_file_lookup_do_not_consume_tokens(self):
        from starling.outbound import OutboundLimiter
        clock = Clock()
        limiter = OutboundLimiter(clock=clock, sleep=clock.sleep)

        async def dispatch():
            return clock()

        for endpoint in ("answerCallbackQuery", "getFile") * 20:
            self.assertEqual(await limiter.process_request(dispatch, (), {}, endpoint, {}, None), 0.0)
        self.assertEqual([await limiter.call(dispatch) for _ in range(20)], [0.0] * 20)
        self.assertEqual(await limiter.call(dispatch), 1.0)

    async def test_callbacks_and_file_lookup_bypass_sleeping_token_reservation(self):
        from starling.outbound import OutboundLimiter
        waiting = asyncio.Event()

        async def sleep(_seconds):
            waiting.set()
            await asyncio.Event().wait()

        limiter = OutboundLimiter(capacity=1, clock=lambda: 0, sleep=sleep)

        async def dispatch():
            return "sent"

        await limiter.call(dispatch)
        pending = asyncio.create_task(limiter.call(dispatch))
        try:
            await waiting.wait()
            for endpoint in ("answerCallbackQuery", "getFile"):
                result = await asyncio.wait_for(
                    limiter.process_request(dispatch, (), {}, endpoint, {}, None), timeout=1)
                self.assertEqual(result, "sent")
        finally:
            pending.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await pending

    async def test_exempt_endpoints_observe_and_establish_retry_after(self):
        from starling.outbound import OutboundLimiter
        clock = Clock()
        limiter = OutboundLimiter(clock=clock, sleep=clock.sleep)
        starts = []

        async def limited():
            starts.append(clock())
            raise RetryAfter(3)

        async def dispatch():
            return clock()

        for endpoint in ("answerCallbackQuery", "getFile"):
            with self.assertRaises(RetryAfter):
                await limiter.process_request(limited, (), {}, endpoint, {}, None)
        self.assertEqual(starts, [0.0, 3.0])
        self.assertEqual(await limiter.call(dispatch), 6.0)

    async def test_inflight_retry_after_extends_sleeping_reservation(self):
        from starling.outbound import OutboundLimiter
        clock = Clock()
        waiting = asyncio.Event()
        failed = asyncio.Event()

        async def sleep(seconds):
            waiting.set()
            await failed.wait()
            await clock.sleep(seconds)

        limiter = OutboundLimiter(capacity=1, clock=clock, sleep=sleep)

        async def limited():
            await waiting.wait()
            raise RetryAfter(3)

        async def dispatch():
            return clock()

        inflight = asyncio.create_task(limiter.call(limited))
        await asyncio.sleep(0)
        pending = asyncio.create_task(limiter.call(dispatch))
        with self.assertRaises(RetryAfter):
            await inflight
        failed.set()
        self.assertEqual(await pending, 3.0)
        self.assertEqual(clock.sleeps, [1.0, 2.0])


if __name__ == "__main__":
    unittest.main()
