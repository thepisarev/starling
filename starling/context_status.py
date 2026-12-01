from __future__ import annotations

import json
import re
import time
from pathlib import Path
from typing import Any

from .i18n import tr


SESSION_ID_RE = re.compile(r"^[A-Za-z0-9-]{1,80}$")
CONTEXT_THRESHOLDS = (70, 85, 95)


def load_snapshot(status_dir: Path, claude_session_id: str) -> dict[str, Any] | None:
    if not SESSION_ID_RE.fullmatch(claude_session_id):
        return None
    path = status_dir / f"{claude_session_id}.json"
    try:
        if path.stat().st_size > 256 * 1024:
            return None
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) else None


def context_percentage(snapshot: dict[str, Any]) -> int | None:
    normalized = snapshot.get("_starling_snapshot") or {}
    if isinstance(normalized, dict):
        value = _number(normalized.get("context_used_percentage"))
        if value is not None:
            return _clamp_percentage(value)
    window = snapshot.get("context_window") or {}
    if not isinstance(window, dict):
        return None
    value = _number(window.get("used_percentage"))
    if value is not None:
        return _clamp_percentage(value)
    size = _number(window.get("context_window_size"))
    usage = window.get("current_usage")
    if not size or not isinstance(usage, dict):
        return None
    counters = [
        _number(usage.get(field))
        for field in (
            "input_tokens",
            "cache_creation_input_tokens",
            "cache_read_input_tokens",
        )
    ]
    if all(value is None for value in counters):
        return None
    used = sum(value or 0 for value in counters)
    return _clamp_percentage(used * 100 / size)


def context_tokens(snapshot: dict[str, Any]) -> tuple[int | None, int | None]:
    window = snapshot.get("context_window") or {}
    normalized = snapshot.get("_starling_snapshot") or {}
    if not isinstance(window, dict):
        window = {}
    if not isinstance(normalized, dict):
        normalized = {}
    size = _integer(window.get("context_window_size"))
    usage = window.get("current_usage")
    used: int | None = None
    if isinstance(usage, dict):
        counters = [
            _integer(usage.get(field))
            for field in (
                "input_tokens",
                "cache_creation_input_tokens",
                "cache_read_input_tokens",
            )
        ]
        if any(value is not None for value in counters):
            used = sum(value or 0 for value in counters)
    if used is None:
        used = _integer(normalized.get("context_used_tokens"))
    return used, size


def model_name(snapshot: dict[str, Any]) -> str:
    model = snapshot.get("model") or {}
    if isinstance(model, dict):
        return str(model.get("display_name") or model.get("id") or tr('model_unknown'))
    return tr('model_unknown')


def effort_level(snapshot: dict[str, Any]) -> str:
    normalized = snapshot.get("_starling_snapshot") or {}
    if isinstance(normalized, dict) and normalized.get("effort"):
        return str(normalized["effort"])
    effort = snapshot.get("effort") or {}
    if isinstance(effort, dict) and effort.get("level"):
        return str(effort["level"])
    return tr('effort_unknown')


def captured_at(snapshot: dict[str, Any]) -> float | None:
    normalized = snapshot.get("_starling_snapshot") or {}
    if not isinstance(normalized, dict):
        return None
    return _number(normalized.get("captured_at"))


def context_band(percentage: int | None) -> int:
    if percentage is None:
        return 0
    return max((value for value in CONTEXT_THRESHOLDS if percentage >= value), default=0)


def format_context(snapshot: dict[str, Any], title: str) -> str:
    percentage = context_percentage(snapshot)
    used, size = context_tokens(snapshot)
    lines = [title, "", tr('context_model', model=model_name(snapshot)), tr('context_effort', effort=effort_level(snapshot))]
    if percentage is None:
        lines.append(tr('context_empty'))
    elif used is not None and size:
        lines.append(tr('context_size', used=used, size=size).replace(",", " "))
        lines.append(tr('context_used', used=percentage, remaining=max(0, 100 - percentage)))
    else:
        lines.append(tr('context_percent', used=percentage, remaining=max(0, 100 - percentage)))
    normalized = snapshot.get("_starling_snapshot") or {}
    if isinstance(normalized, dict):
        five = _integer(normalized.get("five_hour_used_percentage"))
        week = _integer(normalized.get("seven_day_used_percentage"))
        if five is not None:
            lines.append(tr('context_five', used=five))
        if week is not None:
            lines.append(tr('context_week', used=week))
    timestamp = captured_at(snapshot)
    if timestamp is not None and time.time() - timestamp > 180:
        lines.append(tr('context_stale'))
    return "\n".join(lines)


def _number(value: object) -> float | None:
    try:
        return float(value) if value is not None and value != "" else None
    except (TypeError, ValueError):
        return None


def _integer(value: object) -> int | None:
    number = _number(value)
    return None if number is None else int(number)


def _clamp_percentage(value: float) -> int:
    return max(0, min(100, int(value)))
