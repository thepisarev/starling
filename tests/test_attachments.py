import asyncio
import errno
import os
import tempfile
import unittest
import unittest.mock
from pathlib import Path
from types import SimpleNamespace

from test_attachment_queue import FakeBot as QueueBot, FakeStarling as QueueStarling
from telegram.error import BadRequest, RetryAfter, TelegramError, TimedOut

from starling.bot import Bridge, _copy_local_telegram_file, _redact_secrets
from starling.config import (
    CLOUD_ATTACHMENT_BYTES,
    LOCAL_ATTACHMENT_BYTES,
    Config,
    local_telegram_api_base,
)
from starling.delivery import BLOCKED_CARD_ATTEMPTS


class FakeStarling:
    async def inspect(self, session_id: str):
        return {"id": session_id, "active": True}


class FakeTelegramFile:
    async def download_to_drive(self, custom_path: Path) -> None:
        custom_path.write_bytes(b"document body")


class FakeBot:
    async def get_file(self, file_id: str) -> FakeTelegramFile:
        self.file_id = file_id
        return FakeTelegramFile()


async def receive_and_download(bridge, update, context):
    """Wait for download in tests about files; admission itself returns sooner."""
    await bridge.attachment(update, context)
    message_id = getattr(update.effective_message, "message_id", None)
    rows = bridge.state.attachment_items()
    item = bridge.state.attachment_for_message(message_id) if message_id is not None else (rows[-1] if rows else None)
    if item is not None:
        await bridge._download_attachment(context.bot, item)
        await bridge._update_attachment_summaries(context.bot, batch_id=item["batch_id"],
            reply_message=update.effective_message, initial_only=True)


class AttachmentTests(unittest.IsolatedAsyncioTestCase):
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
        )

    async def test_document_is_stored_privately_and_routed_to_selected_session(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            routed: list[tuple[str, str, bool]] = []

            async def route(update, session_id, prompt, *, switch_active=True, ack_label=None):
                del update, ack_label
                routed.append((session_id, prompt, switch_active))

            bridge._route_prompt = route  # type: ignore[method-assign]
            replies: list[str] = []

            async def reply_text(text, **kwargs):
                del kwargs
                replies.append(text)
                return SimpleNamespace(message_id=len(replies))

            message = SimpleNamespace(
                document=SimpleNamespace(
                    file_id="document-id",
                    file_name="brief.md",
                    file_size=13,
                ),
                photo=[],
                caption="Прочитай бриф\nНичего не меняй",
                reply_to_message=None,
                reply_text=reply_text,
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=message,
            )
            bot = FakeBot()
            await receive_and_download(bridge, update, SimpleNamespace(bot=bot))

            self.assertEqual(bot.file_id, "document-id")
            self.assertEqual(routed, [])
            queued = bridge.state.attachment_items()
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["session_id"], "s-one")
            self.assertEqual(queued[0]["caption"], "Прочитай бриф\nНичего не меняй")
            self.assertEqual(queued[0]["status"], "pending")
            prompt = bridge.state.prepare_attachment_delivery("s-one", force=True)["prompt"]
            stored = next((bridge.config.inbox_dir / "attachments/s-one").iterdir())
            self.assertEqual(prompt, f"Прочитай бриф\nНичего не меняй\nФайл: {stored}")
            self.assertNotIn("Пользователь передал файл", prompt)
            self.assertNotIn("Комментарий пользователя", prompt)
            self.assertNotIn("Изучи файл", prompt)
            self.assertEqual(stored.read_bytes(), b"document body")
            self.assertEqual(stored.stat().st_mode & 0o777, 0o600)
            bridge.state.close()

    async def test_document_without_owner_caption_prepares_prefixed_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            routed: list[str] = []

            async def route(update, session_id, prompt, *, switch_active=True, ack_label=None):
                del update, session_id, switch_active, ack_label
                routed.append(prompt)

            bridge._route_prompt = route  # type: ignore[method-assign]

            async def reply_text(text, **kwargs):
                del text, kwargs
                return SimpleNamespace(message_id=1)

            message = SimpleNamespace(
                document=SimpleNamespace(
                    file_id="document-id",
                    file_name="brief.md",
                    file_size=13,
                ),
                photo=[],
                caption=None,
                reply_to_message=None,
                reply_text=reply_text,
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=message,
            )
            await receive_and_download(bridge, update, SimpleNamespace(bot=FakeBot()))

            stored = next((bridge.config.inbox_dir / "attachments/s-one").iterdir())
            self.assertEqual(routed, [])
            queued = bridge.state.attachment_items()
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["path"], str(stored))
            self.assertEqual(queued[0]["caption"], "")
            self.assertEqual(bridge.state.prepare_attachment_delivery("s-one", force=True)["prompt"],
                             f"Файл: {stored}")
            bridge.state.close()

    async def test_video_is_accepted_like_a_document(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            routed: list[str] = []

            async def route(update, session_id, prompt, *, switch_active=True, ack_label=None):
                del update, session_id, switch_active, ack_label
                routed.append(prompt)

            bridge._route_prompt = route  # type: ignore[method-assign]

            async def reply_text(text, **kwargs):
                del text, kwargs
                return SimpleNamespace(message_id=1)

            message = SimpleNamespace(
                document=None,
                photo=[],
                video=SimpleNamespace(
                    file_id="video-id",
                    file_name="clip.mp4",
                    file_size=2048,
                ),
                animation=None,
                video_note=None,
                caption=None,
                reply_to_message=None,
                reply_text=reply_text,
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=message,
            )
            bot = FakeBot()
            await receive_and_download(bridge, update, SimpleNamespace(bot=bot))
            self.assertEqual(bot.file_id, "video-id")
            stored = next((bridge.config.inbox_dir / "attachments/s-one").iterdir())
            self.assertTrue(stored.name.endswith("-clip.mp4"))
            self.assertEqual(routed, [])
            queued = bridge.state.attachment_items()
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["path"], str(stored))
            self.assertEqual(queued[0]["caption"], "")
            bridge.state.close()

    async def test_oversized_video_is_refused_before_download(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            replies: list[str] = []

            async def reply_text(text, **kwargs):
                del kwargs
                replies.append(text)
                return SimpleNamespace(message_id=1)

            message = SimpleNamespace(
                document=None,
                photo=[],
                video=SimpleNamespace(
                    file_id="huge-video",
                    file_name="huge.mp4",
                    file_size=CLOUD_ATTACHMENT_BYTES + 1,
                ),
                animation=None,
                video_note=None,
                caption=None,
                reply_to_message=None,
                reply_text=reply_text,
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=message,
            )
            await receive_and_download(bridge, update, SimpleNamespace(bot=FakeBot()))
            self.assertTrue(replies and "больше лимита" in replies[0])
            self.assertIn("huge.mp4", replies[0])
            inbox = bridge.config.inbox_dir / "attachments/s-one"
            self.assertFalse(inbox.exists() and any(inbox.iterdir()))
            bridge.state.close()

    async def test_local_api_copies_readable_file_path(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "local-video.mp4"
            source.write_bytes(b"video-bytes")
            cfg = self.config(root)
            object.__setattr__(cfg, "telegram_api_base", "http://127.0.0.1:8081")
            bridge = Bridge(cfg)
            dest = root / "out.mp4"

            class LocalPathFile:
                file_path = str(source)

            class LocalBot:
                async def get_file(self, file_id: str) -> LocalPathFile:
                    self.file_id = file_id
                    return LocalPathFile()

            bot = LocalBot()
            await bridge._save_telegram_file(bot, "video-id", dest)
            self.assertEqual(bot.file_id, "video-id")
            self.assertEqual(dest.read_bytes(), b"video-bytes")
            bridge.state.close()

    async def test_local_api_source_permission_error_still_uses_http_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "root-owned-video.mp4"
            source.write_bytes(b"source")
            config = self.config(root)
            object.__setattr__(config, "telegram_api_base", "http://127.0.0.1:8081")
            bridge = Bridge(config)
            self.addCleanup(bridge.state.close)
            destination = root / "download.mp4"
            bot = SimpleNamespace(get_file=unittest.mock.AsyncMock(
                return_value=SimpleNamespace(file_path=str(source))))
            async def stream(url, dest):
                dest.write_bytes(b"downloaded through local API")
            with unittest.mock.patch("starling.bot._copy_local_telegram_file", side_effect=
                                     PermissionError(errno.EACCES, "source inaccessible", str(source))), \
                 unittest.mock.patch("starling.bot._stream_http_file", side_effect=stream) as fetch, \
                 unittest.mock.patch("starling.bot.asyncio.sleep", new=unittest.mock.AsyncMock()):
                await bridge._save_telegram_file(bot, "video", destination)
            fetch.assert_awaited_once()
            self.assertEqual(destination.read_bytes(), b"downloaded through local API")

    async def test_transient_download_error_keeps_file_name_and_notifies_only_after_retries(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            replies: list[str] = []

            async def reply_text(text, **kwargs):
                del kwargs
                replies.append(text)
                return SimpleNamespace(message_id=1)

            async def boom(*args, **kwargs):
                del args, kwargs
                from telegram.error import TelegramError

                raise TelegramError("Telegram не отдал файл")

            bridge._save_telegram_file = boom  # type: ignore[method-assign]
            message = SimpleNamespace(
                document=None,
                photo=[],
                video=SimpleNamespace(
                    file_id="missing-video",
                    file_name="психолог7.mp4",
                    file_size=2048,
                    duration=12,
                ),
                animation=None,
                video_note=None,
                caption=None,
                reply_to_message=None,
                reply_text=reply_text,
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=message,
            )
            await receive_and_download(bridge, update, SimpleNamespace(bot=FakeBot()))
            self.assertEqual(replies, [])
            item = bridge.state.attachment_items()[0]
            self.assertEqual(item["status"], "pending")
            self.assertIn("психолог7.mp4", item["last_error"])
            for _ in range(7):
                item = bridge.state.attachment_items()[0]
                await bridge._download_attachment(FakeBot(), item)
            due = bridge.state.attachment_batches()[0]["next_summary_at"]
            with unittest.mock.patch("starling.bot.time.time", return_value=due):
                await bridge._update_attachment_summaries(FakeBot(), batch_id=item["batch_id"],
                    reply_message=message, initial_only=True)
            self.assertEqual(len(replies), 1)
            self.assertIn("психолог7.mp4", replies[0])
            self.assertIn("12с", replies[0])
            self.assertNotIn("Дошлю сам", replies[0])
            self.assertEqual(len(bridge.state.attachment_items()), 1)
            bridge.state.close()

    async def test_local_copy_retries_until_file_appears(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "late.mp4"
            cfg = self.config(root)
            object.__setattr__(cfg, "telegram_api_base", "http://127.0.0.1:8081")
            bridge = Bridge(cfg)
            dest = root / "out.mp4"
            calls = {"n": 0}

            class LateFile:
                file_path = str(source)

            class LateBot:
                async def get_file(self, file_id: str) -> LateFile:
                    calls["n"] += 1
                    if calls["n"] == 3:
                        source.write_bytes(b"late-bytes")
                    return LateFile()

            with unittest.mock.patch("starling.bot.asyncio.sleep", new=unittest.mock.AsyncMock()), \
                 unittest.mock.patch("starling.bot._stream_http_file", new=unittest.mock.AsyncMock(side_effect=TelegramError("file not ready"))) as fallback:
                await bridge._save_telegram_file(LateBot(), "video-id", dest)
            fallback.assert_awaited_once()
            self.assertGreaterEqual(calls["n"], 3)
            self.assertEqual(dest.read_bytes(), b"late-bytes")
            bridge.state.close()

    async def test_inbox_mode_stores_file_without_routing_to_claude(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            bridge._set_inbox_only("s-one", True)
            routed: list[str] = []

            async def route(update, session_id, prompt, *, switch_active=True, ack_label=None):
                del update, session_id, switch_active, ack_label
                routed.append(prompt)

            bridge._route_prompt = route  # type: ignore[method-assign]
            replies: list[str] = []

            async def reply_text(text, **kwargs):
                del kwargs
                replies.append(text)
                return SimpleNamespace(message_id=1)

            message = SimpleNamespace(
                document=SimpleNamespace(
                    file_id="document-id",
                    file_name="pack.zip",
                    file_size=13,
                ),
                photo=[],
                caption=None,
                reply_to_message=None,
                reply_text=reply_text,
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=message,
            )
            await receive_and_download(bridge, update, SimpleNamespace(bot=FakeBot()))
            stored = next(bridge._drop_inbox("s-one").iterdir())
            self.assertEqual(stored.read_bytes(), b"document body")
            self.assertTrue(stored.parent.name.startswith("drop-"))
            self.assertEqual(routed, [])
            self.assertFalse(replies)  # Stored files have no routine action card.
            item = bridge.state.attachment_items()[0]
            self.assertIn("pack.zip", item["label"])
            self.assertEqual(item["status"], "stored")
            bridge.state.close()

    async def test_inbox_send_routes_folder_once(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            leftover = bridge._session_inbox("s-one")
            leftover.mkdir(parents=True)
            (leftover / "old.mp4").write_bytes(b"old")
            bridge._set_inbox_only("s-one", True)
            folder = bridge._drop_inbox("s-one")
            (folder / "a.mp4").write_bytes(b"one")
            (folder / "b.mp4").write_bytes(b"two")
            routed: list[str] = []

            async def route(update, session_id, prompt, *, switch_active=True, ack_label=None):
                del update, session_id, switch_active
                routed.append(f"{ack_label}:{prompt}")

            bridge._route_prompt = route  # type: ignore[method-assign]
            update = SimpleNamespace(effective_message=SimpleNamespace())
            await bridge._inbox_send(update, "s-one")
            self.assertEqual(routed, [f"2 файлов:{folder}"])
            bridge.state.close()

    async def test_inbox_send_without_batch_refuses_session_root(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            leftover = bridge._session_inbox("s-one")
            leftover.mkdir(parents=True)
            (leftover / "old.mp4").write_bytes(b"old")
            replies: list[str] = []

            async def reply_text(text, **kwargs):
                del kwargs
                replies.append(text)
                return SimpleNamespace(message_id=1)

            routed: list[str] = []

            async def route(update, session_id, prompt, *, switch_active=True, ack_label=None):
                del update, session_id, switch_active, ack_label
                routed.append(prompt)

            bridge._route_prompt = route  # type: ignore[method-assign]
            update = SimpleNamespace(effective_message=SimpleNamespace(reply_text=reply_text))
            await bridge._inbox_send(update, "s-one")
            self.assertEqual(routed, [])
            self.assertTrue(replies and "Нет активной пачки" in replies[0])
            bridge.state.close()

    async def test_missing_file_size_still_downloads(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            bridge = Bridge(self.config(root))
            bridge.starling = FakeStarling()
            bridge.state.set_active_session("s-one")
            routed: list[str] = []

            async def route(update, session_id, prompt, *, switch_active=True, ack_label=None):
                del update, session_id, switch_active, ack_label
                routed.append(prompt)

            bridge._route_prompt = route  # type: ignore[method-assign]

            async def reply_text(text, **kwargs):
                del text, kwargs
                return SimpleNamespace(message_id=1)

            message = SimpleNamespace(
                document=SimpleNamespace(
                    file_id="document-id",
                    file_name="unknown.bin",
                    file_size=None,
                ),
                photo=[],
                caption=None,
                reply_to_message=None,
                reply_text=reply_text,
            )
            update = SimpleNamespace(
                effective_user=SimpleNamespace(id=1),
                effective_chat=SimpleNamespace(id=100, type="private"),
                effective_message=message,
            )
            await receive_and_download(bridge, update, SimpleNamespace(bot=FakeBot()))
            stored = next((bridge.config.inbox_dir / "attachments/s-one").iterdir())
            self.assertEqual(stored.read_bytes(), b"document body")
            self.assertEqual(routed, [])
            self.assertEqual(len(bridge.state.attachment_items()), 1)
            bridge.state.close()


class DurableAttachmentTests(unittest.IsolatedAsyncioTestCase):
    """Exercise intake crash boundaries through the actual Telegram handlers."""

    async def asyncSetUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.config = AttachmentTests.config(self, self.root)
        self.bridge = Bridge(self.config)
        self.starling = QueueStarling(self.root / "transcript.jsonl")
        self.bot = QueueBot()
        self.application = SimpleNamespace(bot=self.bot)
        self.bridge.starling = self.starling
        self.bridge.state.set_active_session("s-one")

    async def asyncTearDown(self):
        await self.bridge._stop_voice_task()
        if hasattr(self.bridge, "_stop_attachment_tasks"):
            await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()

    def update(self, number=1, *, caption=None):
        async def reply_text(text, **kwargs):
            return await self.bot.send_message(chat_id=100, text=text, **kwargs)

        message = SimpleNamespace(
            message_id=number,
            document=SimpleNamespace(file_id=f"file-{number}",
                                     file_name=f"file-{number:03}.txt", file_size=16),
            photo=[], caption=caption, media_group_id="album",
            reply_to_message=None, reply_text=reply_text,
            get_bot=lambda: self.bot,
        )
        return SimpleNamespace(
            update_id=10000 + number,
            effective_user=SimpleNamespace(id=1),
            effective_chat=SimpleNamespace(id=100, type="private"),
            effective_message=message, get_bot=lambda: self.bot,
        )

    async def receive(self, number=1, *, at=1000, caption=None):
        update = self.update(number, caption=caption)
        with unittest.mock.patch("starling.bot.time.time", return_value=at):
            await self.bridge.guard(update, self.application)
            await receive_and_download(self.bridge, update, self.application)
        return update

    async def drain(self, at=1100, **kwargs):
        with unittest.mock.patch("starling.bot.time.time", return_value=at):
            await self.bridge._process_attachment_queue(self.application, now=at, **kwargs)

    async def restart(self):
        await self.bridge._stop_attachment_tasks()
        self.bridge.state.close()
        self.bridge = Bridge(self.config)
        self.bridge.starling = self.starling

    async def test_crash_before_and_after_download_recovers_exact_persisted_intent(self):
        caption = "  е\u0301 😀\r\n\tkeep every byte  \n"
        for number, write_first in enumerate((False, True), 1):
            update = self.update(number, caption=caption)
            async def interrupted(bot, file_id, path):
                rows = self.bridge.state.attachment_items()
                item = rows[-1]
                self.assertEqual(item["file_id"], f"file-{number}")
                self.assertEqual(item["caption"].encode(), caption.encode())
                self.assertEqual(item["session_id"], "s-one")
                self.assertEqual(item["media_group_id"], "album")
                self.assertFalse(self.bridge.state.claim_update(update.update_id))
                if write_first:
                    path.write_bytes(b"complete before process crash")
                raise asyncio.CancelledError()

            self.bridge._save_telegram_file = interrupted
            with unittest.mock.patch("starling.bot.time.time", return_value=1000):
                await self.bridge.guard(update, self.application)
                with self.assertRaises(asyncio.CancelledError):
                    await receive_and_download(self.bridge, update, self.application)
            await self.restart()
            # Redelivery is harmless even when Telegram considers the update handled.
            await self.bridge.attachment(update, self.application)
            await self.drain(at=1100 + number * 100, force=True)
            item = self.bridge.state.attachment_items()[-1]
            self.assertEqual(item["status"], "delivered")
            self.assertEqual(item["caption"], caption)
            self.assertTrue(Path(item["path"]).is_file())
        self.assertEqual(len(self.bridge.state.attachment_items()), 2)
        self.assertEqual(len(self.starling.calls), 2)

    async def test_one_hundred_files_retry_intermittent_download_failures_without_loss(self):
        original = self.bot.get_file
        attempts = {}
        async def intermittent(file_id):
            attempts[file_id] = attempts.get(file_id, 0) + 1
            if int(file_id.split("-")[1]) % 4 == 0 and attempts[file_id] == 1:
                return SimpleNamespace(download_to_drive=unittest.mock.AsyncMock(
                    side_effect=TelegramError("temporary download outage")))
            return await original(file_id)

        self.bot.get_file = intermittent
        for number in range(1, 101):
            await self.receive(number, caption=f"exact caption {number}\n")
        items = self.bridge.state.attachment_items()
        self.assertEqual(len(items), 100)
        self.assertEqual(len({item["telegram_message_id"] for item in items}), 100)
        self.assertTrue(any(item["last_error"] for item in items))
        await self.restart()
        for at in range(1100, 2100, 100):
            await self.drain(at=at, force=True)
        items = self.bridge.state.attachment_items()
        self.assertTrue(all(item["status"] == "delivered" for item in items))
        self.assertTrue(all(Path(item["path"]).is_file() for item in items))
        payloads = "\n".join(call[1] for call in self.starling.calls)
        for number, item in enumerate(items, 1):
            self.assertEqual(item["caption"], f"exact caption {number}\n")
            self.assertEqual(payloads.count(item["path"]), 1)
        self.assertTrue(all(attempts[f"file-{number}"] == 2
                            for number in range(4, 101, 4)))
        summaries = [message.text for message in self.bot.messages if "Получено" in message.text]
        self.assertFalse(summaries)  # Successful files have receipts, not counter cards.

    async def test_inbox_download_failure_survives_restart_without_claude_turn(self):
        self.bridge._set_inbox_only("s-one", True)
        original = self.bot.get_file
        self.bot.get_file = unittest.mock.AsyncMock(return_value=SimpleNamespace(
            download_to_drive=unittest.mock.AsyncMock(side_effect=TelegramError("offline"))))
        await self.receive(caption=" inbox caption\r\n ")
        self.assertEqual(len(self.bridge.state.attachment_items()), 1)
        item = self.bridge.state.attachment_items()[0]
        self.assertEqual(item["status"], "pending")
        self.assertIn("file-001.txt", item["last_error"])
        self.assertFalse(any(message.reply_markup for message in self.bot.messages))
        await self.restart()
        self.bot.get_file = original
        await self.drain(force=True)
        item = self.bridge.state.attachment_items()[0]
        self.assertEqual(item["caption"], " inbox caption\r\n ")
        self.assertTrue(Path(item["path"]).is_file())
        self.assertFalse(self.starling.calls)
        self.assertFalse(self.bridge.state.attachment_batches(pending_only=True))

    async def test_live_recipient_keeps_attachment_while_question_blocks_delivery(self):
        self.bridge.state.set_pending_question({
            "event_id": "question", "session_id": "s-one", "expires_at": 9999999999,
        })
        await self.receive(caption="keep while question waits")
        item = self.bridge.state.attachment_items()[0]
        self.assertTrue(Path(item["path"]).is_file())
        await self.drain(force=True)
        self.assertFalse(self.starling.calls)
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "blocked")
        self.bridge.state.clear_pending_question("question")
        await self.drain(at=1200, force=True)
        self.assertEqual(len(self.starling.calls), 1)
        self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "delivered")

    async def test_text_and_voice_wait_after_files_and_survive_restart(self):
        self.bridge._schedule_attachment_queue = lambda *args, **kwargs: None
        await self.receive()
        text = self.update(2)
        text.effective_message.document = None
        text.effective_message.text = "разбери этот файл"
        self.bridge._session_key_pressed = unittest.mock.AsyncMock(return_value=False)
        with unittest.mock.patch("starling.bot.time.time", return_value=1000.1):
            await self.bridge.text(text, self.application)
        voice = self.update(3)
        voice.effective_message.document = None
        voice.effective_message.voice = SimpleNamespace(file_id="voice", duration=1, file_size=16)
        voice.effective_message.chat = SimpleNamespace(send_action=unittest.mock.AsyncMock())
        self.bridge.whisper = SimpleNamespace(transcribe=unittest.mock.AsyncMock(return_value="и кратко перескажи"))
        with unittest.mock.patch("starling.bot.time.time", return_value=1000.2):
            await self.bridge.voice(voice, self.application)
        self.assertEqual(self.bridge.state.attachment_items()[-1]["download_status"], "pending")
        self.assertFalse(self.starling.calls)
        await asyncio.gather(*self.bridge.receipt_tasks)
        self.assertEqual(sum(message.text.startswith("👀 → ")
                             for message in self.bot.messages), 1)
        self.assertEqual(self.bot.reactions, [(1, "👀"), (2, "👀"), (3, "👀")])
        await self.restart()
        self.bridge.whisper = SimpleNamespace(transcribe=unittest.mock.AsyncMock(return_value="и кратко перескажи"))
        for at in (1100, 1200, 1300):
            await self.drain(at=at, force=True)
        prompts = [call[1] for call in self.starling.calls]
        items = self.bridge.state.attachment_items()
        self.assertEqual("\n\n".join(prompts), "Файл: " + items[0]["path"] + "\n\nразбери этот файл\n\nи кратко перескажи")
        self.assertEqual([item["status"] for item in items], ["delivered"] * 3)

    async def test_watcher_continues_while_send_waits_and_shutdown_cancels_delivery(self):
        await self.receive()
        started, cancelled, watched = asyncio.Event(), asyncio.Event(), asyncio.Event()
        async def slow_send(*args, **kwargs):
            started.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()
        self.starling.send = slow_send
        for name in ("_watch_hook_drift", "_process_outbox", "_process_events",
                     "_ensure_question_popups", "_watch_tui_gates", "_watch_once",
                     "_watch_context_thresholds", "_send_typing_status", "_sync_session_keyboard"):
            setattr(self.bridge, name, unittest.mock.AsyncMock())
        async def observe(*args):
            # Response delivery precedes scheduling attachments. Observe the
            # following poll without blocking that scheduling phase ourselves.
            if started.is_set():
                watched.set()
        self.bridge._watch_once = observe
        watcher = asyncio.create_task(self.bridge.watch(self.application))
        try:
            await asyncio.wait_for(watched.wait(), timeout=3)
            self.assertFalse(cancelled.is_set())
            await self.bridge._stop_attachment_tasks()
            self.assertTrue(cancelled.is_set())
            self.assertEqual(self.bridge.state.attachment_items()[0]["status"], "inserting")
        finally:
            watcher.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await watcher

    async def test_download_retry_after_pauses_new_files_and_survives_restart(self):
        original = self.bot.get_file
        attempts = []
        async def limited(file_id):
            attempts.append(file_id)
            if len(attempts) == 1:
                raise RetryAfter(30)
            return await original(file_id)
        self.bot.get_file = limited
        await self.receive(1, at=1000)
        await self.receive(2, at=1001)
        self.assertEqual(attempts, ["file-1"])
        self.assertEqual(len(self.bridge.state.attachment_items()), 2)
        await self.restart()
        await self.drain(at=1029, force=True)
        self.assertEqual(attempts, ["file-1"])
        await self.drain(at=1031, force=True)
        self.assertEqual(attempts, ["file-1", "file-1", "file-2"])
        self.assertTrue(all(item["status"] == "delivered"
                            for item in self.bridge.state.attachment_items()))

    async def test_concurrent_download_limits_keep_longest_retry_deadline(self):
        original = self.bot.get_file
        entered, release_short = asyncio.Event(), asyncio.Event()
        calls = []
        async def limited(file_id):
            calls.append(file_id)
            if len(calls) == 2:
                entered.set()
            await entered.wait()
            if file_id == "file-1":
                raise RetryAfter(60)
            await release_short.wait()
            raise RetryAfter(10)
        self.bot.get_file = limited
        with unittest.mock.patch("starling.bot.time.time", return_value=1000):
            first = asyncio.create_task(receive_and_download(self.bridge, self.update(1), self.application))
            second = asyncio.create_task(receive_and_download(self.bridge, self.update(2), self.application))
            try:
                await asyncio.wait_for(first, timeout=2)
            finally:
                release_short.set()
                await second
        self.bot.get_file = unittest.mock.AsyncMock(side_effect=original)
        await self.drain(at=1020, force=True)
        self.assertEqual(self.bot.get_file.await_count, 0)
        await self.drain(at=1061, force=True)
        self.assertEqual(self.bot.get_file.await_count, 2)
        self.assertTrue(all(item["status"] == "delivered"
                            for item in self.bridge.state.attachment_items()))

    def problem(self, reason="поле ввода занято", *, attempts=BLOCKED_CARD_ATTEMPTS):
        self.bridge.state.set_owner_chat(100)
        if not self.bridge.state.attachment_items():
            self.bridge.state.enqueue_attachment_text("s-one", "held message", telegram_message_id=1, now=1000)
        for _ in range(attempts):
            delivery = self.bridge.state.prepare_attachment_delivery("s-one", force=True)
            self.assertIsNotNone(delivery)
            self.assertTrue(self.bridge.state.start_attachment_delivery(delivery["id"]))
            self.bridge.state.finish_attachment_delivery(delivery["id"], reason, blocked=True)

    async def test_card_waits_for_consecutive_equal_failures_across_restart(self):
        self.problem("first reason", attempts=2)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertFalse(self.bot.messages)
        self.problem("new reason", attempts=2)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertFalse(self.bot.messages)
        await self.restart()
        self.problem("new reason", attempts=1)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn("new reason", self.bot.messages[0].text)
        self.problem("first reason", attempts=1)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertFalse(self.bot.edits)
        self.assertFalse(self.bot.deleted)
        self.problem("first reason", attempts=2)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(len(self.bot.edits), 1)

    async def test_retry_after_coalesces_problem_card_across_restart(self):
        self.problem()
        original = self.bot.send_message
        limited = unittest.mock.AsyncMock(side_effect=RetryAfter(30))
        self.bot.send_message = limited
        with unittest.mock.patch("starling.bot.time.time", return_value=1000):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(limited.await_count, 1)
        await self.restart()
        with unittest.mock.patch("starling.bot.time.time", return_value=1029):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(limited.await_count, 1)
        self.bot.send_message = original
        with unittest.mock.patch("starling.bot.time.time", return_value=1031):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertIn("поле ввода занято", self.bot.messages[0].text)

    async def test_problem_card_accepted_before_timeout_is_not_reposted(self):
        self.problem()
        original = self.bot.send_message

        async def response_lost(**kwargs):
            await original(**kwargs)
            raise TimedOut()

        self.bot.send_message = response_lost
        await self.bridge._update_attachment_summaries(self.bot)
        await self.restart()
        self.bot.send_message = original
        self.problem(attempts=1)
        await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), 1)

    async def test_edit_retry_after_coalesces_problem_reason_and_reuses_buttons(self):
        self.problem("first obstruction")
        await self.bridge._update_attachment_summaries(self.bot)
        markup = self.bot.messages[0].reply_markup
        self.problem("second obstruction")
        original_edit = self.bot.edit_message_text
        limited = unittest.mock.AsyncMock(side_effect=RetryAfter(30))
        self.bot.edit_message_text = limited
        with unittest.mock.patch("starling.bot.time.time", return_value=1010):
            await self.bridge._update_attachment_summaries(self.bot)
        self.problem("latest obstruction")
        with unittest.mock.patch("starling.bot.time.time", return_value=1039):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(limited.await_count, 1)
        self.bot.edit_message_text = original_edit
        with unittest.mock.patch("starling.bot.time.time", return_value=1041):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.edits), 1)
        self.assertIn("latest obstruction", self.bot.edits[0][1])
        self.assertEqual(self.bot.edits[0][2], markup)

    async def test_original_name_is_preserved_separately_from_safe_filename(self):
        update = self.update()
        original_name = "../" + "длинное-имя-" * 20 + "\r\noriginal.txt"
        update.effective_message.document.file_name = original_name
        await receive_and_download(self.bridge, update, self.application)
        item = self.bridge.state.attachment_items()[0]
        self.assertEqual(item["original_name"], original_name)
        self.assertEqual(Path(item["path"]).parent, self.bridge._session_inbox("s-one"))
        self.assertNotIn("\n", Path(item["path"]).name)
        self.assertTrue(Path(item["path"]).is_file())

    async def test_deleted_problem_card_is_recreated_without_new_intake(self):
        self.problem("first obstruction")
        await self.bridge._update_attachment_summaries(self.bot)
        self.problem("changed obstruction")
        self.bot.edit_message_text = unittest.mock.AsyncMock(
            side_effect=BadRequest("Message to edit not found"))
        await self.bridge._update_attachment_summaries(self.bot)
        due = self.bridge.state.attachment_batches()[0]["next_summary_at"]
        with unittest.mock.patch("starling.bot.time.time", return_value=due):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertEqual(len(self.bot.messages), 2)
        self.assertIn("changed obstruction", self.bot.messages[-1].text)
        self.assertEqual(self.bridge.state.attachment_batches()[0]["summary_message_id"],
                         self.bot.messages[-1].message_id)

    async def test_slow_problem_edit_does_not_hide_concurrent_resolution(self):
        self.problem("first obstruction")
        await self.bridge._update_attachment_summaries(self.bot)
        self.problem("changed obstruction")
        started, release = asyncio.Event(), asyncio.Event()
        original_edit = self.bot.edit_message_text
        async def slow_edit(**kwargs):
            started.set()
            await release.wait()
            return await original_edit(**kwargs)
        self.bot.edit_message_text = slow_edit
        summary = asyncio.create_task(self.bridge._update_attachment_summaries(self.bot))
        try:
            await asyncio.wait_for(started.wait(), timeout=2)
            self.bridge.state.clear_attachments("s-one", item_ids=[self.bridge.state.attachment_items()[0]["id"]])
        finally:
            release.set()
            await summary
        due = self.bridge.state.attachment_batches()[0]["next_summary_at"]
        with unittest.mock.patch("starling.bot.time.time", return_value=due):
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertIn(self.bot.messages[0].message_id, self.bot.deleted)
        self.assertFalse(self.bridge.state.attachment_batches(dirty_only=True))

    async def test_unchanged_problem_does_not_repeat_edits_or_replace_buttons(self):
        self.problem("stable obstruction")
        await self.bridge._update_attachment_summaries(self.bot)
        markup = self.bot.messages[0].reply_markup
        for _ in range(10):
            self.problem("stable obstruction")
            await self.bridge._update_attachment_summaries(self.bot)
        self.assertFalse(self.bot.edits)
        self.assertEqual(len(self.bot.messages), 1)
        self.assertEqual(self.bot.messages[0].reply_markup, markup)



class LocalApiConfigTests(unittest.TestCase):
    def test_only_loopback_telegram_api_is_accepted(self) -> None:
        self.assertEqual(
            local_telegram_api_base("http://127.0.0.1:8081"),
            "http://127.0.0.1:8081",
        )
        self.assertEqual(
            local_telegram_api_base("http://localhost:8081"),
            "http://localhost:8081",
        )
        with self.assertRaises(ValueError):
            local_telegram_api_base("https://api.telegram.org")
        with self.assertRaises(ValueError):
            local_telegram_api_base("http://evil.example:8081")
        with self.assertRaises(ValueError):
            local_telegram_api_base("http://127.0.0.1:8081/bot")

    def test_local_api_raises_default_attachment_limit(self) -> None:
        required = {
            "TELEGRAM_BOT_TOKEN": "test-token",
            "ALLOWED_USER_ID": "1",
            "GROQ_API_KEY": "test-groq",
        }
        with unittest.mock.patch.dict(os.environ, required, clear=False):
            os.environ.pop("MAX_ATTACHMENT_BYTES", None)
            os.environ.pop("TELEGRAM_API_BASE", None)
            cloud = Config.from_env()
            os.environ["TELEGRAM_API_BASE"] = "http://127.0.0.1:8081"
            local = Config.from_env()
            os.environ["MAX_ATTACHMENT_BYTES"] = "1048576"
            overridden = Config.from_env()
        self.assertIsNone(cloud.telegram_api_base)
        self.assertEqual(cloud.max_attachment_bytes, CLOUD_ATTACHMENT_BYTES)
        self.assertEqual(local.telegram_api_base, "http://127.0.0.1:8081")
        self.assertEqual(local.max_attachment_bytes, LOCAL_ATTACHMENT_BYTES)
        self.assertEqual(overridden.max_attachment_bytes, 1048576)

    def test_secret_paths_are_redacted(self) -> None:
        token = "123456789:" + ("A" * 35)
        leaked = f"/var/lib/telegram-bot-api/{token}/videos/file_1.mp4 {token}"
        redacted = _redact_secrets(leaked, token)
        self.assertNotIn(token, redacted)
        self.assertNotIn("/var/lib/telegram-bot-api/", redacted)
        self.assertIn("<local-api-file>", redacted)

    def test_incomplete_local_copy_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "src.bin"
            dest = root / "dst.bin"
            source.write_bytes(b"12345")
            with self.assertRaises(OSError):
                _copy_local_telegram_file(source, dest, expected_size=99)
            self.assertFalse(dest.exists())
            self.assertFalse((root / "dst.bin.part").exists())


if __name__ == "__main__":
    unittest.main()
