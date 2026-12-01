"""Rollout changes only file attempts proven not to have begun inserting."""
import json
import fcntl
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from starling.state import StateStore


class AttachmentPromptMigrationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.starling_root = self.root / "starling"
        self.state = StateStore(self.root / "state.sqlite3")
        self.addCleanup(self.state.close)

    def frozen(self, *, status="pending", with_text=False):
        if with_text:
            self.state.enqueue_attachment_text("s-test", "before", now=1)
        self.state.enqueue_attachment("s-test", "/saved/photo.jpg", "photo", "  подпись\n", now=2)
        self.state.enqueue_attachment("s-test", "/saved/file.pdf", "file", "", now=3)
        delivery = self.state.prepare_attachment_delivery("s-test", force=True)
        legacy = ("before\n\n" if with_text else "") + "  подпись\n\n/saved/photo.jpg\n\n/saved/file.pdf"
        with self.state._db:
            self.state._db.execute("UPDATE attachment_deliveries SET prompt=? WHERE id=?", (legacy, delivery["id"]))
            self.state._db.execute("UPDATE attachment_queue SET status=? WHERE delivery_id=?", (status, delivery["id"]))
        return dict(delivery, prompt=legacy)

    def receipt(self, delivery, value):
        path = self.starling_root / "sessions" / "deliveries" / "s-test" / (delivery["id"] + ".json")
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(value))
        return path

    def migrate(self):
        return self.state.migrate_pending_attachment_prompts(self.starling_root)

    def assert_unchanged(self, delivery):
        rows = self.state._attachment_rows("SELECT * FROM attachment_deliveries WHERE id=?", (delivery["id"],))
        self.assertEqual(rows[0]["prompt"], delivery["prompt"])
        self.assertTrue(all(item["delivery_id"] == delivery["id"] for item in self.state.attachment_items()))

    def test_pending_files_and_text_get_new_id_exact_order_and_idempotent_restart(self):
        old = self.frozen(with_text=True)
        self.assertEqual(self.migrate(), 1)
        fresh = self.state.prepare_attachment_delivery("s-test", force=True)
        self.assertNotEqual(fresh["id"], old["id"])
        self.assertEqual(fresh["prompt"], "before\n\n  подпись\n\nФайл: /saved/photo.jpg\n\nФайл: /saved/file.pdf")
        historical = self.state._attachment_rows("SELECT * FROM attachment_deliveries WHERE id=?", (old["id"],))[0]
        self.assertEqual((historical["prompt"], historical["status"]), (old["prompt"], "superseded"))
        self.state.close()
        self.state = StateStore(self.root / "state.sqlite3")
        self.addCleanup(self.state.close)
        self.assertEqual(self.migrate(), 0)
        self.assertEqual(self.state.prepare_attachment_delivery("s-test", force=True)["id"], fresh["id"])
        self.assertFalse(self.state.start_attachment_delivery(old["id"]))

    def test_blocked_prepared_receipt_can_migrate_without_rewriting_receipt(self):
        old = self.frozen(status="blocked")
        path = self.receipt(old, {"phase": "prepared", "accepted": False})
        before = path.read_bytes()
        self.assertEqual(self.migrate(), 1)
        self.assertEqual(path.read_bytes(), before)
        self.assertNotEqual(self.state.prepare_attachment_delivery("s-test", force=True)["id"], old["id"])

    def test_pasting_accepted_and_legacy_accepted_receipts_are_immutable(self):
        old = self.frozen()
        for value in ({"phase": "pasting"}, {"phase": "accepted"}, {"accepted": True},
                      {"phase": "prepared", "accepted": True}, {"phase": "unknown"}):
            with self.subTest(receipt=value):
                self.receipt(old, value)
                self.assertEqual(self.migrate(), 0)
                self.assert_unchanged(old)

    def test_inserting_or_uncertain_queue_is_immutable_without_receipt(self):
        old = self.frozen(status="inserting")
        self.assertEqual(self.migrate(), 0)
        self.assert_unchanged(old)
        self.state.recover_attachment_insertions()
        self.assertEqual(self.migrate(), 0)
        self.assert_unchanged(old)

    def test_unreadable_malformed_or_symlink_receipt_is_not_absence(self):
        old = self.frozen()
        path = self.receipt(old, {})
        for contents in ("not json", "[]", "{}"):
            path.write_text(contents)
            with self.subTest(contents=contents):
                self.assertEqual(self.migrate(), 0)
                self.assert_unchanged(old)
        path.unlink()
        path.symlink_to(self.root / "missing")
        self.assertEqual(self.migrate(), 0)
        self.assert_unchanged(old)

    def test_current_file_format_and_plain_text_keep_id(self):
        self.state.enqueue_attachment("s-test", "/new", "file", "", now=1)
        current = self.state.prepare_attachment_delivery("s-test", force=True)
        self.assertEqual(self.migrate(), 0)
        self.assert_unchanged(current)
        self.state.enqueue_attachment_text("s-text", "plain text", now=2)
        text = self.state.prepare_attachment_delivery("s-text", force=True)
        self.assertEqual(self.migrate(), 0)
        self.assertEqual(self.state.prepare_attachment_delivery("s-text", force=True)["id"], text["id"])

    def test_active_sender_lock_defers_migration_until_safe(self):
        old = self.frozen()
        sessions = self.starling_root / "sessions"
        sessions.mkdir(parents=True)
        with (sessions / ".send-s-test.lock").open("w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertEqual(self.migrate(), 0)
            self.assert_unchanged(old)
        self.assertEqual(self.migrate(), 1)

    def test_receipt_permission_failure_preserves_id(self):
        old = self.frozen()
        self.receipt(old, {"phase": "prepared", "accepted": False})
        with patch("starling.state.os.open", side_effect=PermissionError):
            self.assertEqual(self.migrate(), 0)
        self.assert_unchanged(old)

    def test_bridge_startup_uses_configured_receipt_root_before_recovery(self):
        from starling.bot import Bridge
        from starling.config import Config

        old = self.frozen()
        receipt = self.receipt(old, {"phase": "pasting", "accepted": False})
        config = Config(
            telegram_bot_token="test", allowed_user_id=1, starling_bin=Path("/bin/false"),
            data_dir=self.root, groq_api_key="test", groq_base_url="https://example.invalid",
            groq_model="test", max_voice_seconds=1200, max_voice_bytes=1024,
            poll_seconds=1, claude_projects_dir=self.root / "projects", status_dir=self.root / "status")
        self.state.close()
        with patch.dict("os.environ", {"STARLING_STATE_DIR": str(self.starling_root)}):
            bridge = Bridge(config)
            self.state = bridge.state
            self.assert_unchanged(old)
            self.state.close()
            receipt.unlink()
            bridge = Bridge(config)
            self.state = bridge.state
            self.addCleanup(self.state.close)
            fresh = self.state.prepare_attachment_delivery("s-test", force=True)
            self.assertNotEqual(fresh["id"], old["id"])
            self.assertIn("Файл: /saved/photo.jpg", fresh["prompt"])
