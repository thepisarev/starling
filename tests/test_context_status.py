from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

from starling.context_status import (
    context_band,
    context_percentage,
    context_tokens,
    effort_level,
    format_context,
    load_snapshot,
    model_name,
)


class ContextStatusTests(unittest.TestCase):
    def snapshot(self) -> dict[str, object]:
        return {
            "model": {"id": "claude-fable-5", "display_name": "Fable 5"},
            "context_window": {
                "context_window_size": 200000,
                "current_usage": {
                    "input_tokens": 80000,
                    "cache_creation_input_tokens": 20000,
                    "cache_read_input_tokens": 10000,
                },
            },
            "_starling_snapshot": {
                "captured_at": time.time(),
                "context_used_percentage": 55,
                "effort": "max",
                "five_hour_used_percentage": 42,
                "seven_day_used_percentage": 7,
            },
        }

    def test_reads_normalized_statusline_fields(self) -> None:
        snapshot = self.snapshot()
        self.assertEqual(context_percentage(snapshot), 55)
        self.assertEqual(model_name(snapshot), "Fable 5")
        self.assertEqual(effort_level(snapshot), "max")
        text = format_context(snapshot, "Project")
        self.assertIn("Контекст: 110 000 / 200 000", text)
        self.assertIn("Лимит 5 часов: 42%", text)

    def test_threshold_bands(self) -> None:
        self.assertEqual(context_band(69), 0)
        self.assertEqual(context_band(70), 70)
        self.assertEqual(context_band(89), 85)
        self.assertEqual(context_band(99), 95)

    def test_absent_measurement_does_not_claim_empty_context(self) -> None:
        for usage in (None, {}, {"input_tokens": None}):
            with self.subTest(usage=usage):
                snapshot = {"context_window": {
                    "context_window_size": 200000, "current_usage": usage,
                }}
                self.assertIsNone(context_percentage(snapshot))
                self.assertEqual(context_tokens(snapshot), (None, 200000))
                self.assertIn("данные ещё не получены", format_context(snapshot, "Project"))
                self.assertNotIn("100%", format_context(snapshot, "Project"))

    def test_measured_zero_is_valid_and_not_replaced_by_normalized_tokens(self) -> None:
        snapshot = {
            "context_window": {
                "context_window_size": 200000, "current_usage": {"input_tokens": 0},
            },
            "_starling_snapshot": {"context_used_tokens": 100},
        }
        self.assertEqual(context_percentage(snapshot), 0)
        self.assertEqual(context_tokens(snapshot), (0, 200000))

    def test_load_rejects_unsafe_session_id(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "safe-id.json").write_text(
                json.dumps(self.snapshot()), encoding="utf-8"
            )
            self.assertIsNotNone(load_snapshot(root, "safe-id"))
            self.assertIsNone(load_snapshot(root, "../safe-id"))


if __name__ == "__main__":
    unittest.main()
