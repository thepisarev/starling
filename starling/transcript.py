from __future__ import annotations

import fcntl
import hashlib
import heapq
import json
import math
import os
import time
from contextlib import contextmanager
from datetime import datetime
import logging
from dataclasses import dataclass, field
from pathlib import Path

from .display import text_digest

MAX_SEND_USER_FILES = 10
logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class TranscriptRead:
    text: str
    new_offset: int


@dataclass(frozen=True)
class AssistantFile:
    path: str
    caption: str
    cwd: str
    tool_use_id: str
    index: int


@dataclass(frozen=True)
class AssistantRecord:
    text: str
    files: tuple[AssistantFile, ...]
    start_offset: int
    new_offset: int
    record_id: str = ""
    created_at: float = 0.0
    order: int = 0
    result_created_at: float = 0.0
    timestamp_present: bool = False
    result_timestamp_present: bool = False
    result_record_id: str = ""
    claude_session_id: str = ""
    prompt_end: int | None = None
    row_text_hash: str = ""
    normalized_row_hash: str = ""
    turn_id: str = ""
    claude_version: str = ""


@dataclass(frozen=True)
class AssistantRecordsRead:
    records: tuple[AssistantRecord, ...]
    new_offset: int
    # Changed absolute counts only; persist atomically with the cursor.
    occurrences: dict[str, int] = field(default_factory=dict)
    scan_offset: int | None = None
    partial_start: int | None = None
    pending_tools: dict = field(default_factory=dict)
    deferred_records: tuple[AssistantRecord, ...] = ()
    observed_timestamp: float = 0.0
    prompt_end: int | None = None
    baseline_floor: float = 0.0
    baseline_uncertain: bool = False
    baseline_prefix_skipped: bool = False
    # Latest tool-bearing turns for schema drift detection, independent of delivery.
    tool_turns: tuple = ()


class PendingTools:
    """Indexed durable tool origins; updates are applied only after checkpoint."""

    def __init__(self, values=None):
        self.values: dict = {}
        self.origins: dict[str, set[str]] = {}
        self.starts: list[tuple[int, str]] = []
        self.apply(values or {})

    def apply(self, changes: dict) -> None:
        for tool_id, value in changes.items():
            old = self.values.pop(tool_id, None)
            if old is not None:
                group = self.origins[old[3]]
                group.discard(tool_id)
                if not group:
                    del self.origins[old[3]]
            if value is not None:
                self.values[tool_id] = value
                self.origins.setdefault(value[3], set()).add(tool_id)
                heapq.heappush(self.starts, (value[2], tool_id))
        while self.starts:
            start, tool_id = self.starts[0]
            current = self.values.get(tool_id)
            if current is not None and current[2] == start:
                break
            heapq.heappop(self.starts)


class _PendingDelta:
    """Overlay avoids copying all unresolved tools on each appended row."""

    def __init__(self, base):
        self.base = base if isinstance(base, PendingTools) else PendingTools(base)
        self.changes: dict = {}
        self.origins: dict[str, set[str]] = {}

    def get(self, key):
        return self.changes.get(key) if key in self.changes else self.base.values.get(key)

    def pop(self, key, default=None):
        value = self.get(key)
        if value is None:
            return default
        self[key] = None
        return value

    def __setitem__(self, key, value):
        previous = self.changes.get(key)
        if previous is not None:
            group = self.origins[previous[3]]
            group.discard(key)
            if not group:
                del self.origins[previous[3]]
        self.changes[key] = value
        if value is not None:
            self.origins.setdefault(value[3], set()).add(key)

    def other_origins(self, message_id):
        for origin, keys in self.base.origins.items():
            if origin and origin == message_id:
                continue
            for key in keys:
                if key not in self.changes:
                    yield key, self.base.values[key]
        for origin in tuple(self.origins):
            if origin and origin == message_id:
                continue
            for key in tuple(self.origins[origin]):
                yield key, self.changes[key]

    def minimum_start(self):
        # Traverse only deleted/replaced heap heads, not the entire pending set.
        heap = self.base.starts
        candidates = [(heap[0][0], 0)] if heap else []
        minimum = None
        while candidates:
            start, index = heapq.heappop(candidates)
            _, key = heap[index]
            value = self.base.values.get(key)
            if key not in self.changes and value is not None and value[2] == start:
                minimum = start
                break
            for child in (2 * index + 1, 2 * index + 2):
                if child < len(heap):
                    heapq.heappush(candidates, (heap[child][0], child))
        for value in self.changes.values():
            if value is not None:
                minimum = value[2] if minimum is None else min(minimum, value[2])
        return minimum


FINGERPRINT_WINDOW = 8192
RECOVERY_WINDOW = 256 * 1024
BASELINE_IDENTITY_WINDOW = 1024 * 1024


def bounded_tail_start(path: Path, end: int | None = None, *, window: int = RECOVERY_WINDOW) -> int:
    """First complete row in the bounded recovery window (never an unbounded readline)."""
    with path.open("rb") as stream:
        size = os.fstat(stream.fileno()).st_size
        end = size if end is None else min(max(0, end), size)
        start = max(0, end - window)
        if not start:
            return 0
        stream.seek(start - 1)
        if stream.read(1) == b"\n":
            return start
        tail = stream.read(end - start)
        newline = tail.find(b"\n")
        return end if newline < 0 else start + newline + 1


def transcript_recovery_window(path: Path, cutoff: float, now: float, end: int) -> tuple[int, bool]:
    """Find a timestamp recovery window with bounded uncertainty and linear reads.

    Incomplete rows cannot authorize recovery. Complete oversized rows are read
    once in chunks, so a recent answer larger than the normal tail is retained.
    Untimed complete history has one recovery-window uncertainty budget.
    """
    with path.open("rb") as stream:
        end = min(end, os.fstat(stream.fileno()).st_size)
        position = max(0, end - RECOVERY_WINDOW)
        stream.seek(position)
        buffer = stream.read(end - position)
        newline = buffer.rfind(b"\n")
        if newline < 0:
            return end, True
        buffer = buffer[:newline + 1]
        earliest = end
        seen_recent = False
        uncertain = 0
        while True:
            rows = buffer.split(b"\n")
            carry = rows[0] if position else b""
            row_end = position + len(buffer)
            for line in reversed(rows[1:-1] if position else rows[:-1]):
                row_start = row_end - len(line) - 1
                row_end = row_start
                try:
                    event = visible_narration(json.loads(line))
                    stamp = _record_time(event) if isinstance(event, dict) else 0.0
                except (ValueError, UnicodeDecodeError):
                    stamp = 0.0
                if not math.isfinite(stamp) or stamp > now + 120:
                    stamp = 0.0
                if stamp and stamp <= cutoff:
                    return earliest, False
                if cutoff < stamp <= now + 120:
                    seen_recent = True
                    earliest = row_start
                    uncertain = 0
                else:
                    uncertain += len(line) + 1
                    if uncertain >= RECOVERY_WINDOW:
                        return earliest, True
            if not position:
                return earliest, False
            if not seen_recent and uncertain and end - position >= RECOVERY_WINDOW:
                return end, True
            # A row may span several chunks. Retain fragments separately and
            # join exactly once when its beginning is found; never copy the
            # growing row on every backwards read.
            fragments = [carry + b"\n"]
            while position:
                size = min(position, RECOVERY_WINDOW)
                position -= size
                stream.seek(position)
                chunk = stream.read(size)
                if b"\n" not in chunk and position:
                    fragments.append(chunk)
                    continue
                buffer = chunk + b"".join(reversed(fragments))
                break


def recent_recovery_start(path: Path, cutoff: float, now: float, end: int) -> int:
    return transcript_recovery_window(path, cutoff, now, end)[0]


def transcript_fingerprint(path: Path, offset: int) -> str:
    """Bounded identity/stat checkpoint plus windows at head and cursor.

    Sampling cannot distinguish an arbitrary interior rewrite combined with
    growth from an append. Replacement, truncation and same-size writes are
    detected, including same-size changes outside the sampled windows.
    """
    with path.open("rb") as stream:
        stat = os.fstat(stream.fileno())
        digest = hashlib.sha256()
        limit = max(0, offset)
        digest.update(stream.read(min(limit, FINGERPRINT_WINDOW)))
        stream.seek(max(0, limit - FINGERPRINT_WINDOW))
        digest.update(stream.read(min(limit, FINGERPRINT_WINDOW)))
    return json.dumps([
        "v2", stat.st_dev, stat.st_ino, offset, stat.st_size,
        stat.st_mtime_ns, stat.st_ctime_ns, digest.hexdigest(),
    ], separators=(",", ":"))


def transcript_fingerprint_matches(saved: str, current: str) -> bool:
    """Compare checkpoints without treating a pure append as rewrite."""
    try:
        before, after = json.loads(saved), json.loads(current)
        if (not isinstance(before, list) or not isinstance(after, list)
                or len(before) != 8 or len(after) != 8
                or before[0] != "v2" or after[0] != "v2"):
            return False
        if before[:4] != after[:4] or before[7] != after[7]:
            return False
        if after[4] < before[4] or after[4] < after[3]:
            return False
        return after[4] != before[4] or after[5:7] == before[5:7]
    except (ValueError, TypeError):
        return False


def legacy_transcript_fingerprint(path: Path, offset: int) -> str:
    """Fingerprint the consumed prefix; appends do not change this value.

    Check at the *saved* offset before reading, and save a fresh fingerprint at
    the newly committed offset. This detects inode replacement and in-place
    rewrites, including a replacement that is larger than the previous file.
    """
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        stat = os.fstat(stream.fileno())
        digest.update(f"{stat.st_dev}:{stat.st_ino}:{offset}:".encode())
        remaining = max(0, offset)
        while remaining:
            chunk = stream.read(min(remaining, 65536))
            if not chunk:
                break
            digest.update(chunk)
            remaining -= len(chunk)
        digest.update(f":remaining={remaining}".encode())
    return digest.hexdigest()


@contextmanager
def outbox_sequence(outbox_dir: Path, session_id: str):
    """Reserve a sequence while holding the publication lock for this session.

    Producers publish the pending JSON before leaving this context. The
    standalone starling-telegram-send uses the same lock/counter protocol.
    """
    sequences = outbox_dir / "sequences"
    sequences.mkdir(parents=True, exist_ok=True, mode=0o700)
    key = hashlib.sha256(session_id.encode()).hexdigest()
    with (sequences / f"{key}.sequence").open("a+", encoding="ascii") as counter:
        os.chmod(counter.name, 0o600)
        fcntl.flock(counter, fcntl.LOCK_EX)
        counter.seek(0)
        previous = counter.read().strip()
        sequence = max(int(previous or "0") + 1, time.time_ns())
        counter.seek(0)
        counter.truncate()
        counter.write(str(sequence))
        counter.flush()
        os.fsync(counter.fileno())
        yield sequence


def allocate_outbox_sequence(outbox_dir: Path, session_id: str) -> int:
    with outbox_sequence(outbox_dir, session_id) as sequence:
        return sequence


def _record_identity(event: dict, occurrence: int) -> str:
    # Claude can emit several assistant rows with the same message.id. Bind the
    # payload too; the outer UUID remains the primary identity across rewrites.
    if event.get("uuid"):
        return "uuid:" + str(event["uuid"])
    canonical = json.dumps(event, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return "sha256:" + hashlib.sha256(canonical.encode()).hexdigest() + f":{occurrence}"


def _record_time(event: dict) -> float:
    if "timestamp" not in event:
        return 0.0
    value = event.get("timestamp")
    if isinstance(value, (float, int)):
        return float(value) if math.isfinite(value) else float("nan")
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).timestamp()
    except (ValueError, OverflowError, OSError):
        return float("nan")


def visible_narration(event: object) -> object:
    """Show the narration Claude Code shows in the terminal.

    08.12: text written between tool calls is stored as a thinking block of an
    entry with thinkingDisplay "updates" (the terminal shows it as "· summary").
    The bridge read only text blocks, so these lines never reached Telegram.
    Other thinking stays private.
    """
    if (not isinstance(event, dict) or event.get("type") != "assistant"
            or event.get("thinkingDisplay") != "updates"):
        return event
    message = event.get("message")
    content = message.get("content") if isinstance(message, dict) else None
    if not isinstance(content, list):
        return event
    for index, block in enumerate(content):
        if (isinstance(block, dict) and block.get("type") == "thinking"
                and str(block.get("thinking") or "").strip()):
            content[index] = {"type": "text", "text": str(block["thinking"]).strip()}
    return event


def sendable_event(event: dict) -> bool:
    """Only top-level text and SendUserFile origins own transcript time."""
    if event.get("type") != "assistant" or event.get("isSidechain") is True:
        return False
    content = (event.get("message") or {}).get("content") or []
    if isinstance(content, str):
        return bool(content.strip())
    return any(isinstance(block, dict) and (
        (block.get("type") == "text" and str(block.get("text") or "").strip())
        or (block.get("type") == "tool_use" and block.get("name") == "SendUserFile")
    ) for block in content)


def _is_user_prompt_line(line: bytes) -> bool:
    try:
        event = json.loads(line)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False
    if not isinstance(event, dict) or event.get("type") != "user" or event.get("isSidechain") is True:
        return False
    message = event.get("message")
    if not isinstance(message, dict):
        return False
    content = message.get("content")
    if isinstance(content, str):
        return bool(content.strip())
    if isinstance(content, list):
        return any(
            isinstance(block, dict)
            and block.get("type") == "text"
            and str(block.get("text") or "").strip()
            for block in content
        )
    return False


def turn_started_after(path: Path, generation: str, prompt_end: int | None, cutoff: float,
                       latest_start: float | None = None) -> bool:
    """Require a fresh initial prompt, even when subsequent steering advanced prompt_end."""
    if type(prompt_end) is not int or prompt_end <= 0:
        return False
    with path.open("rb") as stream:
        if prompt_end > os.fstat(stream.fileno()).st_size:
            return False
        start = max(0, prompt_end - RECOVERY_WINDOW)
        stream.seek(start)
        lines = stream.read(prompt_end - start).splitlines(keepends=True)
    if start:
        lines = lines[1:]  # The bounded window may start inside a row.
    if not lines or not lines[-1].endswith(b"\n") or not _is_user_prompt_line(lines[-1]):
        return False
    boundary_known = start == 0
    first_prompt = None
    for line in lines:
        try:
            event = json.loads(line)
        except (ValueError, UnicodeError):
            return False
        if not isinstance(event, dict) or event.get("isSidechain"):
            continue
        if event.get("sessionId") and event["sessionId"] != generation:
            return False
        message = event.get("message")
        if not isinstance(message, dict):
            continue
        if event.get("type") == "assistant" and message.get("stop_reason") == "end_turn":
            boundary_known = True
            first_prompt = None
        elif first_prompt is None and event.get("type") == "user" and _is_user_prompt_line(line):
            first_prompt = _record_time(event)
    upper = time.time() if latest_start is None else min(latest_start, time.time())
    return boundary_known and first_prompt is not None and cutoff < first_prompt <= upper


def latest_user_prompt_end(path: Path, end_offset: int | None = None,
                           *, max_bytes: int | None = None) -> int | None:
    """Return the byte offset just after the latest top-level user prompt.

    Tool results are also stored as ``type=user`` in Claude JSONL; only string
    content or explicit text blocks count as an actual user prompt.

    Scans complete lines backwards from the end, so a long transcript costs
    only the distance to its last prompt instead of a full parse.
    """
    if not path.is_file():
        return None
    block = 1 << 20
    with path.open("rb") as stream:
        size = stream.seek(0, 2)
        limit = size if end_offset is None else min(max(end_offset, 0), size)
        # A line that starts before ``limit`` is considered in full, as the
        # forward reader did; only lines ending with a newline count.
        upper = limit
        if 0 < limit < size:
            stream.seek(limit - 1)
            if stream.read(1) != b"\n":
                while upper < size:
                    stream.seek(upper)
                    chunk = stream.read(block)
                    if not chunk:
                        break
                    cut = chunk.find(b"\n")
                    if cut >= 0:
                        upper += cut + 1
                        break
                    upper += len(chunk)
                else:
                    upper = size
        # ``buf`` always holds exactly the bytes [pos, end_abs) of the file.
        pos = end_abs = upper
        lower = max(0, upper - max_bytes) if max_bytes is not None else 0
        buf = b""
        trimmed = False
        while True:
            if pos > lower:
                step = min(block, pos - lower)
                pos -= step
                stream.seek(pos)
                buf = stream.read(step) + buf
            if not trimmed:
                if not buf or buf.endswith(b"\n"):
                    trimmed = True
                else:
                    cut = buf.rfind(b"\n")
                    if cut >= 0:
                        end_abs = pos + cut + 1
                        buf = buf[:cut + 1]
                        trimmed = True
                    elif pos > lower:
                        continue
                    else:
                        return None
            while buf:
                k = buf.rfind(b"\n", 0, len(buf) - 1)
                if k < 0 and pos > 0:
                    break  # this line starts before ``pos``: read more
                line = buf[k + 1:]
                if _is_user_prompt_line(line):
                    return end_abs
                end_abs -= len(line)
                buf = buf[:k + 1] if k >= 0 else b""
            if pos == lower and (lower > 0 or not buf):
                return None


def read_assistant_records(
    path: Path, offset: int, occurrences: dict[str, int] | None = None,
    *, discard_pending: bool = False, pending_tools: PendingTools | dict | None = None,
    partial_start: int | None = None, skip_pending_before: int = 0,
    end_offset: int | None = None, prompt_end: int | None = None,
) -> AssistantRecordsRead:
    """Return each top-level assistant JSONL record separately.

    The returned cursor advances over every complete record (including tools and
    thinking). File results may arrive out of source order, so persist all
    returned records before committing the aggregate ``new_offset``.
    """
    if not path.is_file():
        return AssistantRecordsRead((), offset)

    records: list[AssistantRecord] = []
    observed_timestamp = 0.0
    tool_turns = {}
    streaming = pending_tools is not None
    pending_files = _PendingDelta(pending_tools or {})
    initial_counts = occurrences if occurrences is not None else {}
    changed_counts: dict[str, int] = {}
    counted: list[tuple[int, str]] = []
    with path.open("rb") as stream:
        size = stream.seek(0, 2)
        if offset < 0:
            offset = 0
        elif offset > size:
            offset = size
        if offset == size and not streaming:
            return AssistantRecordsRead((), offset)
        # Only byte-only callers reconstruct prefix counts. The watcher supplies
        # durable counts and starts exactly at the saved cursor.
        stream.seek(0 if occurrences is None else offset)
        committed = partial_start if partial_start is not None else offset
        while True:
            line_start = stream.tell()
            if end_offset is not None and line_start >= end_offset:
                break
            line = stream.readline(-1 if end_offset is None else end_offset - line_start)
            if not line:
                break
            if partial_start is not None:
                line_start = partial_start
                if line.endswith(b"\n"):
                    # The unfinished row is reread only once, when it becomes
                    # complete; intermediate appends scan only their new bytes.
                    line_end = stream.tell()
                    stream.seek(partial_start)
                    line = stream.read(line_end - partial_start)
                    partial_start = None
            if not line.endswith(b"\n"):
                committed = line_start
                partial_start = line_start
                break
            line_end = stream.tell()
            try:
                event = visible_narration(json.loads(line))
            except (UnicodeDecodeError, json.JSONDecodeError):
                if streaming or line_start >= offset:
                    committed = line_end
                continue
            if streaming or line_start >= offset:
                committed = line_end
            if not isinstance(event, dict):
                continue
            occurrence = 0
            if event.get("type") == "assistant" and not event.get("uuid"):
                identity_base = _record_identity(event, 0)
                occurrence = changed_counts.get(identity_base, initial_counts.get(identity_base, 0))
                changed_counts[identity_base] = occurrence + 1
                if not streaming:
                    counted.append((line_start, identity_base))
            if line_start < offset and not streaming:
                continue
            # Bind byte identity to row content as well: an in-place truncation
            # may reuse an offset for a different answer in the same generation.
            record_id = (_record_identity(event, occurrence) if event.get("uuid")
                         else f"offset:{path.resolve()}:{line_start}:" + _record_identity(event, 0))
            created_at = _record_time(event)
            if created_at > time.time() + 120:
                logger.warning("Ignoring future transcript timestamp %s at %s:%s", created_at, path, line_start)
            if event.get("isSidechain") is True:
                continue
            message = event.get("message") or {}
            content = message.get("content") or []
            if isinstance(content, str):
                content = [{"type": "text", "text": content}]
            if event.get("type") == "user":
                if _is_user_prompt_line(line):
                    prompt_end = line_end
                result = event.get("toolUseResult")
                attachments = result.get("attachments") if isinstance(result, dict) else []
                for block in content:
                    if not isinstance(block, dict) or block.get("type") != "tool_result":
                        continue
                    pending = pending_files.pop(str(block.get("tool_use_id") or ""), None)
                    if pending is None:
                        continue
                    text, files, start, _, origin_id, origin_time, order = pending[:7]
                    origin_present = pending[7] if len(pending) > 7 else bool(origin_time)
                    origin_session = pending[8] if len(pending) > 8 else ""
                    validated = set()
                    for item in attachments or []:
                        if isinstance(item, dict) and item.get("pathValidated") is True:
                            resolved = _resolved(item.get("path"), files[0].cwd)
                            if resolved:
                                validated.add(resolved)
                    confirmed = () if block.get("is_error") is True else tuple(
                        item for item in files
                        if _resolved(item.path, item.cwd) in validated
                    )
                    if text or confirmed:
                        records.append(AssistantRecord(
                            text, confirmed, start, committed, origin_id, origin_time, order,
                            created_at, origin_present, "timestamp" in event,
                            record_id + ":tool_result:" + str(block.get("tool_use_id") or ""),
                            claude_session_id=origin_session,
                            prompt_end=pending[9] if len(pending) > 9 else None))
                continue
            if event.get("type") != "assistant":
                continue
            if sendable_event(event) and math.isfinite(created_at) and created_at <= time.time() + 120:
                observed_timestamp = max(observed_timestamp, created_at)
            message_id = str(message.get("id") or "")
            for tool_id, pending in pending_files.other_origins(message_id):
                pending_text, _, start, origin, origin_id, origin_time, order = pending[:7]
                if pending_text:
                    records.append(AssistantRecord(pending_text, (), start, line_start, origin_id, origin_time, order,
                        timestamp_present=pending[7] if len(pending) > 7 else bool(origin_time),
                        claude_session_id=pending[8] if len(pending) > 8 else "",
                        prompt_end=pending[9] if len(pending) > 9 else None))
                logger.warning("SendUserFile %s never resolved; releasing cursor", tool_id)
                pending_files.pop(tool_id)
            if streaming and prompt_end and isinstance(event.get("version"), str):
                for block in content:
                    if isinstance(block, dict) and block.get("type") == "tool_use":
                        tool_id = block.get("id")
                        if isinstance(tool_id, str) and 0 < len(tool_id) <= 256:
                            tool_turns[prompt_end] = (prompt_end, tool_id, event["version"], created_at,
                                                      event.get("sessionId"))
                            if len(tool_turns) > 4:
                                del tool_turns[next(iter(tool_turns))]
                            break
            row_text = "\n\n".join(str(block.get("text") or "") for block in content
                                     if isinstance(block, dict) and block.get("type") == "text").strip()
            row_text_hash = hashlib.sha256(row_text.encode()).hexdigest() if row_text else ""
            normalized_row_hash = text_digest(row_text) if row_text else ""
            texts: list[str] = []
            text_start = 0

            def flush_text() -> None:
                if not texts:
                    return
                identity = record_id + f":text:{text_start}"
                records.append(AssistantRecord(
                    "\n\n".join(texts), (), line_start, committed, identity, created_at, text_start,
                    timestamp_present="timestamp" in event,
                    claude_session_id=str(event.get("sessionId") or ""),
                    prompt_end=prompt_end, row_text_hash=row_text_hash,
                    normalized_row_hash=normalized_row_hash,
                    claude_version=event["version"] if isinstance(event.get("version"), str) else "",
                ))
                texts.clear()

            remaining = MAX_SEND_USER_FILES
            for block_index, block in enumerate(content):
                if isinstance(block, dict) and block.get("type") == "text":
                    text = str(block.get("text") or "")
                    if text.strip():
                        if not texts:
                            text_start = block_index
                        texts.append(text)
                    continue
                if (
                    not isinstance(block, dict)
                    or block.get("type") != "tool_use"
                    or block.get("name") != "SendUserFile"
                ):
                    continue
                tool_input = block.get("input")
                if not isinstance(tool_input, dict):
                    continue
                raw_files = tool_input.get("files")
                tool_use_id = block.get("id")
                if not isinstance(raw_files, list) or not tool_use_id or remaining <= 0:
                    continue
                caption = str(tool_input.get("caption") or "")
                files: list[AssistantFile] = []
                unique_paths = dict.fromkeys(
                    item for item in raw_files if isinstance(item, str) and item.strip()
                )
                for index, raw_path in enumerate(list(unique_paths)[:remaining]):
                    if isinstance(raw_path, str) and raw_path.strip():
                        files.append(
                            AssistantFile(
                                raw_path,
                                caption,
                                str(event.get("cwd") or ""),
                                str(tool_use_id),
                                index,
                            )
                        )
                if files and line_start >= skip_pending_before:
                    flush_text()
                    pending_files[str(tool_use_id)] = (
                        "", tuple(files), line_start, message_id,
                        record_id + ":tool:" + str(tool_use_id), created_at, block_index, "timestamp" in event,
                        str(event.get("sessionId") or ""), prompt_end,
                    )
                    remaining -= len(files)
            flush_text()
        scan_offset = stream.tell()
        earliest_pending = pending_files.minimum_start()
        if discard_pending:
            # Muted bytes, including incomplete rows, are intentionally skipped.
            committed = scan_offset
            partial_start = None
            pending_files = _PendingDelta(pending_tools or {})
        elif earliest_pending is not None:
            committed = min(committed, earliest_pending)
    records.sort(key=lambda item: (item.start_offset, item.order))
    deferred = tuple(item for item in records if item.new_offset > committed)
    ready = tuple(item for item in records if item.new_offset <= committed)
    if streaming:
        return AssistantRecordsRead(ready, committed, changed_counts, scan_offset,
                                    partial_start, pending_files.changes, deferred, observed_timestamp, prompt_end,
                                    tool_turns=tuple(tool_turns.values()))
    # Legacy callers rewind and reparse unresolved tools. The watcher persists
    # scan position, tool deltas and deferred records instead.
    for start, identity in reversed(counted):
        if start < committed:
            break
        changed_counts[identity] -= 1
        if changed_counts[identity] == initial_counts.get(identity, 0):
            del changed_counts[identity]
    return AssistantRecordsRead(ready, committed, changed_counts, observed_timestamp=observed_timestamp, prompt_end=prompt_end)


def _resolved(path: object, cwd: str) -> str:
    if not isinstance(path, str):
        return ""
    try:
        candidate = Path(path).expanduser()
        return str(
            ((Path(cwd) / candidate) if not candidate.is_absolute() else candidate).resolve()
        )
    except (OSError, RuntimeError, ValueError):
        return ""


def read_assistant_text(path: Path, offset: int) -> TranscriptRead:
    """Read complete JSONL records and collect assistant text after offset."""
    if not path.is_file():
        return TranscriptRead("", offset)

    texts: list[str] = []
    with path.open("rb") as stream:
        size = stream.seek(0, 2)
        if offset < 0:
            offset = 0
        elif offset > size:
            # A truncated/replaced transcript must not replay its entire history.
            # Start at the new EOF; subsequent complete records remain visible.
            offset = size
        stream.seek(offset)
        committed = offset
        while True:
            line_start = stream.tell()
            line = stream.readline()
            if not line:
                break
            if not line.endswith(b"\n"):
                committed = line_start
                break
            committed = stream.tell()
            try:
                event = visible_narration(json.loads(line))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if event.get("type") != "assistant" or event.get("isSidechain") is True:
                continue
            message = event.get("message") or {}
            content = message.get("content") or []
            if isinstance(content, str):
                content = [{"type": "text", "text": content}]
            for block in content:
                if not isinstance(block, dict) or block.get("type") != "text":
                    continue
                text = str(block.get("text") or "").strip()
                if text and (not texts or texts[-1] != text):
                    texts.append(text)
    return TranscriptRead("\n\n".join(texts), committed)
