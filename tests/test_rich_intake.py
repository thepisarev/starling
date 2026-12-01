"""Rich messages are read block by block; inline runs stay on one line."""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from starling.bot import _flatten_rich  # noqa: E402


def test_bold_inside_a_paragraph_does_not_break_the_line() -> None:
    blocks = [
        {"type": "heading", "size": 1, "text": "Мост"},
        {"type": "paragraph", "text": {"type": "concat", "texts": [
            "Сообщение пришло и ", {"type": "bold", "text": "вставилось дважды"}, ". Дальше."]}},
    ]
    assert _flatten_rich(blocks) == "Мост\nСообщение пришло и вставилось дважды. Дальше."


def test_plain_string_paragraphs_and_lists() -> None:
    blocks = [
        {"type": "paragraph", "text": "Первый абзац"},
        {"type": "list", "items": [{"text": "раз"}, {"text": [{"type": "code", "text": "два"}, " три"]}]},
        {"type": "ordered_list", "items": [{"blocks": [{"type": "paragraph", "text": "пункт"}]}]},
    ]
    assert _flatten_rich(blocks) == "Первый абзац\n• раз\n• два три\n1. пункт"


def test_link_keeps_its_text_not_its_url() -> None:
    blocks = [{"type": "paragraph", "text": [
        "см. ", {"type": "url", "url": "https://example.org", "text": "отчёт"}]}]
    assert _flatten_rich(blocks) == "см. отчёт"


def test_unknown_block_still_yields_text() -> None:
    assert _flatten_rich([{"type": "future_block", "body": {"text": "новое"}}]) == "новое"
