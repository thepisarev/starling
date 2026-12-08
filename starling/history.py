from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

from .i18n import tr
from .transcript import visible_narration

UUID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
INTERNAL_WRAPPER_RE = re.compile(
    r"<(?:system-reminder|task-notification)>.*?</(?:system-reminder|task-notification)>",
    flags=re.DOTALL,
)


def unwrap_prompt(text: str) -> str:
    """Keep a human prompt enclosed in a reminder; remove mixed internal blocks."""
    match = re.fullmatch(r"\s*<system-reminder>\s*(.*?)\s*</system-reminder>\s*", text, re.DOTALL)
    if match:
        return match.group(1)
    return INTERNAL_WRAPPER_RE.sub("", text).strip()


@dataclass(frozen=True)
class HistoryItem:
    session_id: str
    modified: float
    summary: str


@dataclass(frozen=True)
class ConversationEntry:
    role: str
    text: str


@dataclass(frozen=True)
class ConversationPage:
    entries: tuple[ConversationEntry, ...]
    page: int
    has_older: bool
    has_newer: bool


def encoded_project_dir(claude_projects: Path, workdir: Path) -> Path:
    encoded = str(workdir.resolve()).replace("/", "-")
    return claude_projects / encoded


def list_history(
    claude_projects: Path, workdir: Path, *, limit: int = 12
) -> list[HistoryItem]:
    project_dir = encoded_project_dir(claude_projects, workdir)
    if not project_dir.is_dir():
        return []
    candidates = sorted(
        project_dir.glob("*.jsonl"),
        key=lambda path: path.stat().st_mtime,
        reverse=True,
    )
    items: list[HistoryItem] = []
    for path in candidates:
        if not UUID_RE.fullmatch(path.stem):
            continue
        items.append(
            HistoryItem(
                session_id=path.stem,
                modified=path.stat().st_mtime,
                summary=_first_user_text(path),
            )
        )
        if len(items) >= limit:
            break
    return items


def _first_user_text(path: Path) -> str:
    try:
        with path.open("rb") as stream:
            for _ in range(300):
                line = stream.readline()
                if not line:
                    break
                try:
                    event = visible_narration(json.loads(line))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue
                if event.get("type") != "user":
                    continue
                message = event.get("message") or {}
                content = message.get("content") or ""
                if isinstance(content, str):
                    text = content
                elif isinstance(content, list):
                    text = " ".join(
                        str(block.get("text") or "")
                        for block in content
                        if isinstance(block, dict) and block.get("type") == "text"
                    )
                else:
                    continue
                text = INTERNAL_WRAPPER_RE.sub("", text)
                text = " ".join(text.split())
                if text:
                    return text[:120]
    except OSError:
        return ""
    return tr('history_untitled')


def conversation_page(
    path: Path,
    *,
    page: int = 0,
    page_size: int = 6,
    full: bool = False,
) -> ConversationPage:
    if page < 0 or page_size < 1 or page_size > 20:
        raise ValueError("invalid conversation page")
    offsets: list[tuple[int, int]] = []
    try:
        with path.open("rb") as stream:
            while True:
                offset = stream.tell()
                line = stream.readline()
                if not line:
                    break
                if len(line) > 2 * 1024 * 1024:
                    continue
                try:
                    event = visible_narration(json.loads(line))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue
                text = _event_text(event, full=full)
                if text:
                    # Full history pages count bounded chunks, so navigation
                    # reaches every character of even a single very long reply.
                    count = (len(text) + 3199) // 3200 if full else 1
                    offsets.extend((offset, part) for part in range(count))
    except OSError:
        return ConversationPage((), page, False, page > 0)

    end = max(0, len(offsets) - page * page_size)
    start = max(0, end - page_size)
    selected = offsets[start:end]
    entries: list[ConversationEntry] = []
    try:
        with path.open("rb") as stream:
            for offset, part in selected:
                stream.seek(offset)
                line = stream.readline()
                if len(line) > 2 * 1024 * 1024:
                    continue
                try:
                    event = visible_narration(json.loads(line))
                except (UnicodeDecodeError, json.JSONDecodeError):
                    continue
                text = _event_text(event, full=full)
                if text:
                    entries.append(
                        ConversationEntry(
                            str(event.get("type") or ""),
                            text[part * 3200:(part + 1) * 3200] if full else (
                                tr("history_truncated", text=text[:3150])
                                if len(text) > 3200 else text
                            ),
                        )
                    )
    except OSError:
        entries = []
    return ConversationPage(
        tuple(entries),
        page,
        has_older=start > 0,
        has_newer=page > 0,
    )


def _event_text(event: object, *, full: bool) -> str:
    if not isinstance(event, dict):
        return ""
    role = str(event.get("type") or "")
    if role not in {"user", "assistant"}:
        return ""
    message = event.get("message") or {}
    if not isinstance(message, dict):
        return ""
    content = message.get("content") or ""
    parts: list[str] = []
    if isinstance(content, str):
        parts.append(content)
    elif isinstance(content, list):
        for block in content:
            if not isinstance(block, dict):
                continue
            block_type = str(block.get("type") or "")
            if block_type == "text" and block.get("text"):
                parts.append(str(block["text"]))
            elif full and role == "assistant" and block_type == "tool_use":
                parts.append(tr('history_tool', tool=block.get('name') or 'unknown'))
            elif full and role == "user" and block_type == "tool_result":
                parts.append(tr('history_result'))
    text = "\n".join(
        part if full else part.strip() for part in parts if part.strip()
    )
    # Internal wrappers can share one record with the real human prompt. Strip
    # the wrappers instead of dropping the complete record.
    if not full and role == "user":
        text = unwrap_prompt(text)
    return text
