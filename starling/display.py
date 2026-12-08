"""Collect complete MessageDisplay batches from the hook's bounded activity spool."""
from __future__ import annotations

import hashlib
import json
import math
import re
from collections import defaultdict
from pathlib import Path

DISPLAY_GRACE = 3
ACTIVITY_MAX_AGE = 30 * 60  # Matches the standalone hook's retention window.


def discard_old_activity(directory: Path, cutoff: float) -> None:
    """Both hook formats prefix published filenames with invocation time in nanoseconds."""
    for path in directory.glob("*.json"):
        prefix = path.name.partition("-")[0]
        if len(prefix) == 20 and prefix.isascii() and prefix.isdigit() and int(prefix) <= cutoff * 1e9:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                # A surviving or late-published file is fenced again at consumption.
                continue


def expire_activity(directory: Path, now: float) -> None:
    """Also expire the tail of an idle session when no producer is running."""
    for path in directory.glob("*"):
        if path.suffix not in {".json", ".tmp"}:
            continue
        try:
            if path.lstat().st_mtime < now - ACTIVITY_MAX_AGE:
                path.unlink(missing_ok=True)
        except OSError:
            continue


_MEMORY_TAG = re.compile(r"</?(?:cc-memory|cc_memory|ccmemory|CC-MEMORY|CC_MEMORY|CCMEMORY)(?=[\s/>])[^>]{0,1024}>")


def normalize_reply(text: str) -> str:
    return "".join(_MEMORY_TAG.sub("", text).split())


def text_digest(text: str) -> str:
    return hashlib.sha256(normalize_reply(text).encode()).hexdigest()


class OrderedReplyMatcher:
    """Consume evidence left to right, so each occurrence covers at most one display span."""

    def __init__(self, replies):
        self.replies = list(replies)
        self.text = "".join(self.replies)
        self.ends = []
        end = 0
        for reply in self.replies:
            end += len(reply)
            self.ends.append(end)
        self.offset = 0

    def __call__(self, display_text: str) -> bool:
        if not display_text:
            return False
        at = self.text.find(display_text, self.offset)
        # Prefer the earliest unconsumed evidence. An earlier, shorter transcript
        # row can belong to this display even if a later row matches exactly.
        pos = 0
        for end, reply in zip(self.ends, self.replies):
            if end <= self.offset:
                continue
            start = max(self.offset, end - len(reply))
            if start == self.offset:
                reply = self.text[start:end]
            found = display_text.find(reply, pos)
            if not pos and 0 <= at < end and (at == start or found < 0):
                self.offset = at + len(display_text)
                return True
            if found < 0:
                if pos:
                    break
                continue
            self.offset = end
            pos = found + len(reply)
        return pos > 0


def _display_frames(directory, session, generation, turn, stopped, since, *, paths=None):
    session_key = hashlib.sha256(session.encode()).hexdigest()[:16]
    frames = []
    for path in (paths if paths is not None else sorted(directory.glob(f"*-{session_key}-*.json"))):
        try:
            if path.stat().st_size > 65536:
                continue
            event = json.loads(path.read_bytes())
            if not isinstance(event, dict):
                continue
            stamp = float(event["_created_at"])
            if (not math.isfinite(stamp) or stamp <= since or not stopped - ACTIVITY_MAX_AGE <= stamp <= stopped
                    or event.get("_starling_id") != session or event.get("session_id") != generation
                    or event.get("hook_event_name") != "MessageDisplay" or event.get("agent_id")
                    or not isinstance(event.get("turn_id"), str) or not event["turn_id"]
                    or (turn and event["turn_id"] != turn)):
                continue
            index, message = event.get("index"), event.get("message_id")
            if (not isinstance(message, str) or not 0 < len(message) <= 256
                    or type(index) is not int or not 0 <= index < 256
                    or not isinstance(event.get("delta"), str) or type(event.get("final")) is not bool):
                continue
            frames.append((stamp, path, event))
        except (OSError, ValueError, KeyError, TypeError, OverflowError, RecursionError):
            continue
    return frames


def stopped_display(directory: Path, session: str, generation: str, turn: str, stopped: float, since: float):
    """Return one turn's ordered complete messages and their consumed paths."""
    frames = _display_frames(directory, session, generation, turn, stopped, since)
    if not frames:
        return [], []
    # Older Stop hooks omit turn_id. The last displayed turn before the hook's
    # own timestamp belongs to this Stop, even if another turn is now visible.
    if not turn:
        turn = max(frames, key=lambda frame: frame[0])[2]["turn_id"]
    messages = defaultdict(dict)
    paths = []
    started = min(stamp for stamp, _, event in frames if event["turn_id"] == turn)
    for _, path, event in sorted(frames, key=lambda frame: (frame[0], frame[1])):
        if event["turn_id"] != turn:
            continue
        paths.append(path)
        messages[event["message_id"]][event["index"]] = (event["delta"], event["final"])

    complete = []
    for message, batches in messages.items():
        last = max(batches)
        if (len(batches) == last + 1 and batches[last][1]
                and sum(final for _, final in batches.values()) == 1):
            body = "".join(batches[i][0] for i in range(last + 1))
            if body.strip():
                complete.append((turn, message, body, started))
    return complete, paths
