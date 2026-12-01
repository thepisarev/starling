from __future__ import annotations

import base64
from bisect import bisect_right
import binascii
import fcntl
import hashlib
import heapq
import json
import math
import os
import re
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator
from urllib.parse import unquote

from starling.i18n import tr

EVENT_ID_RE = re.compile(
    r"^[0-9a-f]{8}-[0-9a-f]{4}-[1-5][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$",
    re.IGNORECASE,
)
SECRET_KEY_RE = re.compile(
    r"password|passwd|api[_-]?key|groq[_-]?key|token|secret|authorization|cred|_auth|"
    r"_(?:key|pass|pwd)$|(?:^|[-_])cookie$",
    re.IGNORECASE,
)
# New key families must not shadow a later match that a historical parser
# would have found (for example CREDENTIAL=... TOKEN="secret tail").
LEGACY_SECRET_KEY_RE = re.compile(
    r"password|passwd|api[_-]?key|groq[_-]?key|token|secret|authorization", re.IGNORECASE
)
QUERY_SECRET_KEY_RE = re.compile(
    r"key$|client_secret$|signature$|sig$|auth$|session(?:id)?$", re.IGNORECASE
)
# Quotes and shell punctuation may be literal URL credential bytes. Whitespace
# ends a URL in display text; only & and # end a query value, not a password.
# A scheme-character run has only one candidate start (linear on long runs
# containing hyphens/dots too, unlike a word-boundary start).
URL_RE = re.compile(r"(?<![a-zA-Z0-9+.-])[a-zA-Z][a-zA-Z0-9+.-]*://[^\s]+")
URL_VALUE_END_RE = re.compile(r"[&#]")
# Runs without shell syntax cannot change quote/substitution state. Consume
# them in C instead of checking every grammar branch for every character.
SHELL_PLAIN_RE = re.compile(r"[^\\\"'`$#()<> \t\n;|&]+")
# A complete simple word has no expansion/escape grammar to interpret. This
# includes adjacent quoted/raw fragments; incomplete words still use the
# context-preserving scanner below. No trailing assertion: a failed delimiter
# check must not cause backtracking through a long run of ordinary bytes.
SHELL_SIMPLE_WORD_RE = re.compile(
    r"(?:[^\\\"'`$#()<> \t\n;|&]+|\"[^\"\\`$]*\"|'[^']*')+"
)
# The historical local scanner treats all Unicode whitespace as a separator,
# unlike shell context, which only separates on space, tab and LF.
LOCAL_SIMPLE_WORD_RE = re.compile(
    r"(?:[^\s\\\"'`$#()<>;|&]+|\"[^\"\\`$]*\"|'[^']*')+"
)
# JSON strings, shell assignments/flags and HTTP headers can all carry plain
# secrets with no recognisable provider prefix. Mask values before displaying
# them, including quoted values containing spaces and Authorization schemes.
# Match each key run once, then classify its name (including percent-encoded
# URL keys). A start boundary prevents quadratic retries inside long keys.
SECRET_ASSIGNMENT_PREFIX = (
    r"(?i)(?<![\w%.\[\]-])(?!(?<=\\)u[0-9a-f]{4})"
    r"(?P<prefix>(?P<name>(?:\\u[0-9a-f]{4}|[\w%.\[\]-])+)(?:\\?[\"'])?(?:[ \t]*(?P<operator>\+=|[:=])\s*|[ \t]+))"
)
SECRET_ASSIGNMENT_PREFIX_RE = re.compile(SECRET_ASSIGNMENT_PREFIX)
SECRET_ASSIGNMENT_VALUE = (
    r"(?P<value>\\\"(?:[^\\]|\\(?!\"))*?\\\"|"
    r"\"(?:\\.|[^\"\\])*(?:\"|$)|'[^']*(?:'|$)|"
    r"(?:bearer|basic)\s+(?:\\.|[^\s'\",;}&])+|"
    r"(?:\\.|[^\s'\",;}&])+|[^\s])"
)
SECRET_ASSIGNMENT_RE = re.compile(SECRET_ASSIGNMENT_PREFIX + SECRET_ASSIGNMENT_VALUE)
# Append assignments can contain a later historical header whose value runs
# beyond the shell word. Keep the original traversal independent as well.
LEGACY_ASSIGNMENT_PREFIX = SECRET_ASSIGNMENT_PREFIX.replace(r"\+=|", "").replace(
    r"[\w%.\[\]-]", r"[\w%.-]"
)
LEGACY_ASSIGNMENT_PREFIX_RE = re.compile(LEGACY_ASSIGNMENT_PREFIX)
LEGACY_ASSIGNMENT_RE = re.compile(LEGACY_ASSIGNMENT_PREFIX + SECRET_ASSIGNMENT_VALUE)
SECRET_PATTERNS = (
    re.compile(r"\b\d{6,12}:[A-Za-z0-9_-]{25,}"),
    re.compile(r"\bsk-ant-[A-Za-z0-9_-]{16,}"),
    re.compile(r"\bsk-(?!ant-)[A-Za-z0-9_-]{20,}"),
    re.compile(r"\bgh[opusr]_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bglpat-[A-Za-z0-9_-]{16,}"),
    re.compile(r"\bAIza[A-Za-z0-9_-]{20,}"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{20,}"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(
        r"-----BEGIN [^-\n]*PRIVATE KEY-----.*?"
        r"(?:-----END [^-\n]*PRIVATE KEY-----|\Z)",
        re.DOTALL,
    ),
)


# Each token-character run can begin at most one candidate, and participates
# in at most three adjacent triples. Lookahead permits overlapping triples.
# Searching from every eyJ after a hyphen would repeatedly scan the same run.
JWT_PARTS_RE = re.compile(
    r"(?<![A-Za-z0-9_-])(?=(?P<token>(?P<header>[A-Za-z0-9_-]+)\."
    r"[A-Za-z0-9_-]+\.[A-Za-z0-9_-]*))"
)
JWT_HEADER_RE = re.compile(r"\beyJ[A-Za-z0-9_-]{8,}")
# Compact encryption has five segments; direct key agreement leaves the
# encrypted-key segment empty. Keep this independent of historical JWT masks.
JWE_PARTS_RE = re.compile(
    r"(?<![A-Za-z0-9_-])(?=(?P<token>(?P<header>[A-Za-z0-9_-]+)\."
    r"[A-Za-z0-9_-]*\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+))"
)


def _jwe_masks(text: str) -> list[tuple[int, int, str]]:
    masks: list[tuple[int, int, str]] = []
    for match in JWE_PARTS_RE.finditer(text):
        encoded = match.group("header")
        try:
            header = json.loads(base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4)))
        except (ValueError, UnicodeDecodeError, binascii.Error, RecursionError):
            continue
        if isinstance(header, dict) and "alg" in header and "enc" in header:
            masks.append((match.start("token"), match.end("token"), "[REDACTED]"))
    return masks


def _query_secret_name(name: str) -> bool:
    # Classify both a base key and nested members after percent decoding:
    # key[], user[sessionid], key%5B0%5D all carry the same sensitive names.
    return any(SECRET_KEY_RE.search(part) or QUERY_SECRET_KEY_RE.search(part)
               for part in re.split(r"[\[\]]", name))


def _jwt_masks(text: str) -> list[tuple[int, int, str]]:
    masks: list[tuple[int, int, str]] = []
    for match in JWT_PARTS_RE.finditer(text):
        encoded = match.group("header")
        try:
            decoded = base64.urlsafe_b64decode(encoded + "=" * (-len(encoded) % 4))
            is_object = isinstance(json.loads(decoded), dict)
        except (ValueError, UnicodeDecodeError, binascii.Error, RecursionError):
            is_object = False
        # JSON decoding expands recognition without dropping the historical
        # JWT-shaped strings whose headers were not checked for valid JSON.
        legacy_header = JWT_HEADER_RE.search(encoded)
        if not is_object and legacy_header is None:
            continue
        start = match.start("header") + (0 if is_object else legacy_header.start())
        # The lookahead is zero-width; its captured triple supplies the end.
        end = match.end("token")
        masks.append((start, end, "[REDACTED]"))
    return masks


def load_event(path: Path) -> dict[str, Any] | None:
    if not EVENT_ID_RE.fullmatch(path.stem):
        return None
    try:
        if path.stat().st_size > 1024 * 1024:
            return None
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) else None


def permission_timeout() -> int:
    # Mirror of the standalone hook: leave room for its 15s control barrier
    # inside hooks.json's 330s process limit.
    try:
        return max(1, min(int(os.environ.get("STARLING_PERMISSION_TIMEOUT", "300")), 300))
    except ValueError:
        return 300


def permission_deadline(event: dict[str, Any]) -> float:
    explicit = event.get("_permission_deadline")
    if isinstance(explicit, (int, float)) and math.isfinite(explicit):
        return float(explicit)
    return float(event.get("_created_at") or time.time()) + permission_timeout()


@contextmanager
def decision_lock(decisions_dir: Path, event_id: str):
    """Serialize publication, final hook read and a late exact retry."""
    if not EVENT_ID_RE.fullmatch(event_id):
        raise ValueError("invalid event id")
    decisions_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    with (decisions_dir / f".{event_id}.lock").open("a", encoding="utf-8") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def write_decision(
    decisions_dir: Path,
    event_id: str,
    decision: str,
    *,
    content: dict[str, object] | None = None,
    input_ids: list[int] | None = None,
) -> bool:
    if not EVENT_ID_RE.fullmatch(event_id):
        raise ValueError("invalid event id")
    if decision not in {"allow", "deny"}:
        raise ValueError("invalid permission decision")
    decisions_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    destination = decisions_dir / f"{event_id}.json"
    temporary = decisions_dir / f".{event_id}.{uuid.uuid4().hex}.tmp"
    with temporary.open("x", encoding="utf-8") as stream:
        payload: dict[str, object] = {
            "decision": decision,
            "created_at": time.time(),
            "status": "published",
        }
        if content is not None:
            payload["content"] = content
        if input_ids:
            payload["input_ids"] = input_ids
        json.dump(payload, stream, ensure_ascii=False)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.chmod(0o600)
    try:
        # link() publishes the fully fsynced temporary inode atomically and
        # fails if Telegram/tmux already answered. Never replace a winner.
        with decision_lock(decisions_dir, event_id):
            os.link(temporary, destination)
    except FileExistsError:
        return False
    finally:
        temporary.unlink(missing_ok=True)
    return True


APPROVAL_TTL_SECONDS = 15 * 60


def approval_input(tool_name: object, tool_input: object) -> object:
    """Часть ввода, по которой считается ключ одноразового разрешения.

    Для Bash — только сама команда: описание, таймаут и фон Claude при повторе
    пересказывает своими словами, а классификатор судит по команде. Зеркало
    этой функции живёт в starling-hook; паритет проверяет тест.
    """
    if tool_name == "Bash" and isinstance(tool_input, dict):
        # Отбрасываем только пересказ и тайминг; всё, что меняет ЧТО и КАК
        # исполняется (command, dangerouslyDisableSandbox, …), остаётся в ключе.
        return {k: v for k, v in tool_input.items() if k not in ("description", "timeout")}
    return tool_input


def approval_key(event: dict[str, Any]) -> str:
    tool_input = event.get("tool_input") or {}
    approval_value = {
        "session_id": event.get("session_id"),
        "cwd": event.get("cwd"),
        "tool_name": event.get("tool_name"),
        "tool_input": approval_input(event.get("tool_name"), tool_input),
    }
    canonical_input = json.dumps(
        approval_value, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return hashlib.sha256(canonical_input.encode("utf-8")).hexdigest()


def write_approval(approvals_dir: Path, key: str, ttl: int = APPROVAL_TTL_SECONDS) -> None:
    """Одноразовое разрешение на точный повтор — тот же файл, что пишет starling-hook."""
    approvals_dir.mkdir(parents=True, exist_ok=True, mode=0o700)
    destination = approvals_dir / f"{key}.json"
    temporary = approvals_dir / f".{key}.{uuid.uuid4().hex}.tmp"
    with temporary.open("x", encoding="utf-8") as stream:
        json.dump({"expires_at": time.time() + ttl}, stream)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.chmod(0o600)
    os.replace(temporary, destination)


def retry_instruction(event: dict[str, Any]) -> str:
    """Identify the call without resending complete, possibly secret input."""
    tool = redact(str(event.get("tool_name") or "unknown"))[:80]
    cwd = redact(str(event.get("cwd") or tr('cwd_unknown')))[:240]
    inputs = event.get("tool_input") or {}
    description = inputs.get("command", inputs) if isinstance(inputs, dict) else inputs
    description = redact_value(description)
    if not isinstance(description, str):
        description = json.dumps(description, ensure_ascii=False, sort_keys=True)
    description = " ".join(description.split())
    short = description[:240] + ("…" if len(description) > 240 else "")
    return tr("retry_exact", tool=tool, cwd=cwd, short=short, key=approval_key(event))


def permission_summary(event: dict[str, Any]) -> str:
    tool = str(event.get("tool_name") or "unknown")
    reason = str(event.get("reason") or tr('permission_reason'))
    tool_input = event.get("tool_input") or {}
    raw_input = json.dumps(redact_value(tool_input), ensure_ascii=False, indent=2)
    input_hash = approval_key(event)
    full_visible = tr("permission_details", tool=redact(tool), cwd=redact(str(event.get("cwd") or tr("cwd_unknown"))),
                      reason=redact(reason), inputs=raw_input)
    visible = full_visible[:2900]
    if len(full_visible) > len(visible):
        visible += tr("permission_truncated")
    return tr("permission_hash", details=visible, digest=input_hash)


def redact_value(value: Any) -> Any:
    """Return a display-only copy; exact approval hashes use the original."""
    if isinstance(value, dict):
        return {
            redact(key) if isinstance(key, str) else key:
                "[REDACTED]" if SECRET_KEY_RE.search(str(key)) else redact_value(item)
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [redact_value(item) for item in value]
    if isinstance(value, str):
        return redact(value)
    return value


class _ShellSecretScanner:
    """Advance once through shell display text across ordered secret matches.

    Keep quote/substitution context between values instead of rescanning every
    prefix. Ambiguous expansions and heredocs hide the rest, as before. This
    does not evaluate shell code; callers must request increasing offsets.
    """

    def __init__(self, text: str, *, legacy_context: bool = False):
        self.text = text
        self.legacy_context = legacy_context
        self.position = 0
        self.quote = ""
        self.contexts: list[str] = []
        self.word_start = True
        self.uncertain = False
        self.enclosing_quote_kind = ""

    def boundary(self, start: int) -> tuple[int, str]:
        text = self.text
        enclosing_quote = ""
        self.enclosing_quote_kind = ""
        if self.uncertain:
            return len(text), enclosing_quote
        while self.position < len(text):
            if self.position == start:
                enclosing_quote = self.quote[-1:]
                self.enclosing_quote_kind = self.quote
                if not self.quote:
                    word = SHELL_SIMPLE_WORD_RE.match(text, self.position)
                    if word is not None and (
                        word.end() == len(text) or text[word.end()] in " \t\n;|&<>()"
                    ):
                        self.position = word.end()
                        self.word_start = False
                        return self.position, enclosing_quote
            char = text[self.position]
            if not self.quote and char not in "\\\"'`$#()<> \t\n;|&":
                plain = SHELL_PLAIN_RE.match(text, self.position)
                end = plain.end()
                # Visit the value start even when it falls inside a run, so
                # enclosing-quote capture keeps exactly the same semantics.
                self.position = min(end, start) if self.position < start else end
                self.word_start = False
                continue
            if self.quote == "'":
                if char == self.quote:
                    self.quote = ""
            elif char == "\\":
                if text[self.position:self.position + 2] != "\\\n":
                    self.word_start = False
                self.position += 2
                continue
            elif self.quote == "$'":
                if char == "'":
                    self.quote = ""
            elif (not self.legacy_context or self.position >= start) and (
                char == "`" or text.startswith("${", self.position)
            ):
                # These expansion grammars are deliberately not interpreted.
                # An expansion in the prefix can also change the value's context.
                self.uncertain = True
                return len(text), enclosing_quote
            elif (not self.legacy_context or self.position >= start) and text.startswith("$(", self.position):
                if self.position >= start:
                    self.uncertain = True
                    return len(text), enclosing_quote
                self.contexts.append(self.quote)
                self.quote = ""
                self.word_start = True
                self.position += 2
                continue
            elif self.quote:
                if char == self.quote:
                    self.quote = ""
            elif not self.legacy_context and self.position < start and text.startswith("<<", self.position):
                # Heredoc bodies contain literal, potentially unmatched quotes.
                # Without parsing their delimiters the remaining context is
                # uncertain, so never use it to expose a secret's trailing words.
                self.uncertain = True
                return len(text), enclosing_quote
            elif not self.legacy_context and self.position < start and char == "(":
                self.contexts.append(self.quote)
                self.word_start = True
            elif not self.legacy_context and self.position < start and char == ")" and self.contexts:
                self.quote = self.contexts.pop()
                self.word_start = False
            elif char == "#" and self.word_start and self.position < start:
                # Quotes inside shell comments do not carry into the next line.
                newline = text.find("\n", self.position)
                if newline < 0 or newline >= start:
                    self.uncertain = True
                    return len(text), enclosing_quote
                self.position = newline
                continue
            elif text.startswith("$'", self.position):
                self.quote = "$'"
                self.word_start = False
                self.position += 2
                continue
            elif char in {"'", '"'}:
                self.quote = char
                self.word_start = False
            elif char in " \t\n;|&<>()":
                # NBSP, CR, VT and other Unicode whitespace are shell word data.
                if self.position >= start:
                    break
                self.word_start = True
            else:
                self.word_start = False
            self.position += 1
        return min(self.position, len(text)), enclosing_quote


def _substitution_end(
    text: str, start: int, limit: int | None = None,
    cache: dict[tuple[int, int], int] | None = None,
) -> int:
    """Skip shell substitution syntax; no command or expansion is executed."""
    limit = len(text) if limit is None else limit
    key = (start, limit)
    if cache is not None and key in cache:
        return cache[key]
    if text[start] == "`":
        position = start + 1
        while position < limit:
            if text[position] == "\\":
                position += 2
            elif text[position] == "`":
                if cache is not None:
                    cache[key] = position + 1
                return position + 1
            else:
                position += 1
        if cache is not None:
            cache[key] = limit
        return limit
    contexts = [("", ")" if text.startswith("$(", start) else "}", start)]

    def unfinished() -> int:
        if cache is not None:
            for _, _, nested_start in contexts:
                if nested_start is not None:
                    cache[(nested_start, limit)] = limit
        return limit

    quote = ""
    position = start + 2
    while position < limit:
        char = text[position]
        if char == "\\" and quote != "'":
            position += 2
            continue
        if quote in {"'", "$'"}:
            if char == "'":
                quote = ""
        elif char == "`":
            position = _substitution_end(text, position, limit, cache)
            continue
        elif text.startswith(("$(", "${"), position, limit):
            contexts.append((quote, ")" if text[position + 1] == "(" else "}", position))
            quote = ""
            position += 2
            continue
        elif quote:
            if char == quote:
                quote = ""
        elif (char == "#" or text.startswith(("<<", "[["), position, limit)
              or (text.startswith("case", position, limit)
                  and position + 4 < limit and text[position + 4].isspace())):
            # Comments, heredocs and compound syntax may contain apparent
            # closers (notably case-pattern parentheses).
            # Their grammar is intentionally not inferred for display text.
            return unfinished()
        elif text.startswith("$'", position, limit):
            quote = "$'"
            position += 2
            continue
        elif char in "\"'":
            quote = char
        elif char == "(" and contexts[-1][1] == ")":
            contexts.append((quote, ")", None))
        elif char == contexts[-1][1]:
            quote, _, nested_start = contexts.pop()
            if cache is not None and nested_start is not None:
                cache[(nested_start, limit)] = position + 1
            if not contexts:
                return position + 1
        position += 1
    return unfinished()


def _url_password_span(
    url: str, start: int = 0, end: int | None = None,
    substitution_ends: dict[tuple[int, int], int] | None = None,
    suffix_ends: dict[tuple[int, int], int] | None = None,
) -> tuple[int, int] | None:
    """Return offsets in the source, without copying an enclosing shell word."""
    end = len(url) if end is None else end
    start = url.index("://", start, end) + 3
    if url.startswith("[", start, end):
        # A bracketed IPv6 host cannot be userinfo.
        return None
    colon = url.find(":", start, end)
    if colon < 0 or any(url.find(delimiter, start, colon) >= 0 for delimiter in "/?#"):
        return None
    # Once userinfo ends, query/fragment text cannot extend the password.
    # For malformed multiple-@ passwords, keep masking through the final @
    # within authority for historical secrecy; query/fragment @ never counts.
    at = -1
    position = colon + 1
    numeric_prefix = True
    visited: list[int] = []

    def finish(stop: int) -> tuple[int, int] | None:
        if suffix_ends is not None:
            for visited_position in visited:
                suffix_ends[(visited_position, end)] = stop
        return (colon + 1, stop) if stop >= 0 else None

    while position < end:
        # After a nonnumeric password prefix and before any @, the remaining
        # URL scan is independent of its start. Nested URLs can share both
        # substitution bodies and the tail of closing parentheses after them.
        if not numeric_prefix and at < 0 and suffix_ends is not None:
            key = (position, end)
            if key in suffix_ends:
                return finish(suffix_ends[key])
            visited.append(position)
        char = url[position]
        if char == "`" or url.startswith(("$(", "${"), position, end):
            numeric_prefix = False
            position = _substitution_end(url, position, end, substitution_ends)
            if position == end and at < 0:
                # An ambiguous/incomplete expansion can conceal the @ too.
                return finish(end)
            continue
        if char == "/" or (at >= 0 and char in "?#"):
            break
        if at < 0 and char in "?#" and numeric_prefix and position > colon + 1:
            # A numeric host port followed by query/fragment has no userinfo;
            # an @ in that public suffix must remain visible.
            return finish(-1)
        numeric_prefix = numeric_prefix and char.isdigit()
        if char == "@":
            at = position
        position += 1
    return finish(at)


def _url_password_masks(text: str) -> Iterator[tuple[int, int, str]]:
    """Collect source spans without erasing quote context for other rules."""
    consumed = 0
    scanner = _ShellSecretScanner(text)
    # Cache only within this source traversal, with the exact shell boundary
    # in every key: an incomplete short candidate cannot truncate a later one.
    substitution_ends: dict[tuple[int, int], int] = {}
    suffix_ends: dict[tuple[int, int], int] = {}
    for match in URL_RE.finditer(text):
        if match.start() < consumed:
            continue
        # A shell password may contain spaces inside substitutions or escaped
        # newlines before its @. The whitespace-only URL candidate is shorter.
        shell_end, _ = scanner.boundary(match.start())
        end = max(match.end(), shell_end)
        # Several URLs may share one quoted shell word. Slicing its remaining
        # suffix for every URL would copy quadratic amounts of source text.
        span = _url_password_span(text, match.start(), end,
                                  substitution_ends, suffix_ends)
        if span is None:
            continue
        start, stop = span
        yield start, stop, "[REDACTED]"
        consumed = stop


def _quoted_header_end(text: str, start: int, quote: str, *, ansi_c: bool = False) -> int:
    """Find the header's closing quote without evaluating its substitutions."""
    position = start
    while position < len(text):
        char = text[position]
        if char == "\\" and (quote != "'" or ansi_c):
            position += 2
            continue
        if char == quote:
            # Adjacent raw/quoted fragments are still the same argument.
            tail = _ShellSecretScanner(text)
            tail.position = position + 1
            tail.word_start = False
            end, _ = tail.boundary(position + 1)
            return end
        if quote != "'" and (char == "`" or text.startswith(("$(", "${"), position)):
            position = _substitution_end(text, position)
            continue
        position += 1
    return len(text)


def _local_secret_end(text: str, start: int) -> int:
    """739cdbe parsed each value as a fresh shell word; keep that mask too.

    Its quote interpretation can disagree with the enclosing shell context.
    Taking the maximum endpoint prevents either interpretation exposing bytes
    hidden by the other. Callers consume that maximum, so scans do not overlap.
    """
    word = LOCAL_SIMPLE_WORD_RE.match(text, start)
    if word is not None and (
        word.end() == len(text)
        or text[word.end()].isspace()
        or text[word.end()] in ";|&<>()"
    ):
        return word.end()
    position = start
    quote = ""
    while position < len(text):
        char = text[position]
        if quote == "'":
            if char == quote:
                quote = ""
        elif char == "\\":
            position += 2
            continue
        elif char == "`" or text.startswith(("$(", "${"), position):
            return len(text)
        elif quote:
            if char == quote:
                quote = ""
        elif char in {"'", '"'}:
            quote = char
        elif char.isspace() or char in ";|&<>()":
            break
        position += 1
    return min(position, len(text))


def _json_key_context(text: str, start: int) -> bool:
    """A quoted name is a JSON member only after an object/member delimiter."""
    position = start - 1
    if position < 0 or text[position] != '"':
        return False
    position -= 1
    if position >= 0 and text[position] == "\\":
        position -= 1
    while position >= 0 and text[position].isspace():
        position -= 1
    return position >= 0 and text[position] in "{,"


def _header_line_end(text: str, start: int) -> int:
    """Include HTTP folded lines and shell backslash-newline continuations."""
    position = start
    while position < len(text):
        if text[position] not in "\r\n":
            position += 1
            continue
        end = position + (2 if text.startswith("\r\n", position) else 1)
        if (text[end:end + 1] in (" ", "\t")
                or (position > start and text[position - 1] == "\\")):
            position = end
            continue
        return position
    return len(text)


def redact(text: str) -> str:
    result = text
    jwe_masks = _jwe_masks(text)
    for pattern in SECRET_PATTERNS:
        # A provider-shaped JWE segment must not destroy recognition of the
        # entire token. Carry its offsets through provider substitutions, but
        # defer its mask until assignments have seen the same source too.
        if jwe_masks:
            replacements = [match.span() for match in pattern.finditer(result)]
            jwe_masks = _project_masks(jwe_masks, replacements)
        result = pattern.sub("[REDACTED]", result)
    # Provider patterns must run first: a JWT can be part of an API key, and
    # masking its suffix first would prevent recognition of the whole key.
    # JWT, URL and assignment rules must see the same source. A JWT-shaped
    # name can itself carry a secret value (e30.e30.token=...), and replacing
    # that name first would prevent recognizing its assignment. Replacing a URL
    # password first can erase a quote that encloses a later secret; doing
    # assignments first can erase the @ needed to recognize the password.
    url_masks = list(_url_password_masks(result))
    return _render_masks(result, url_masks, _jwt_masks(result), jwe_masks, _assignment_masks(result),
                         _assignment_masks(result, legacy=True),
                         _assignment_masks(result, legacy=True, local=True),
                         _shell_assignment_masks(result),
                         _shell_assignment_masks(result, ansi_c=True))


def _project_masks(
    masks: list[tuple[int, int, str]], replacements: list[tuple[int, int]],
) -> list[tuple[int, int, str]]:
    """Project source masks through ordered substitutions by [REDACTED]."""
    if not replacements:
        return masks
    starts = [start for start, _ in replacements]
    removed = [0]
    for start, end in replacements:
        removed.append(removed[-1] + end - start - len("[REDACTED]"))

    def project(position: int, *, right: bool = False) -> int:
        index = bisect_right(starts, position) - 1
        if index < 0:
            return position
        start, end = replacements[index]
        if position < end:
            # An intersected replacement belongs wholly to the mask; its
            # synthetic placeholder cannot be split into visible fragments.
            return start - removed[index] + (len("[REDACTED]") if right and position > start else 0)
        return position - removed[index + 1]

    return [(project(start), project(end, right=True), replacement)
            for start, end, replacement in masks]


def _assignment_masks(
    result: str, *, legacy: bool = False, local: bool = False,
) -> list[tuple[int, int, str]]:
    masks: list[tuple[int, int, str]] = []
    consumed = 0
    decoder = json.JSONDecoder()
    scanner = _ShellSecretScanner(result)
    legacy_scanner = _ShellSecretScanner(result, legacy_context=True)
    # 739cdbe used scalar header values and fresh shell context per value.
    # Keep its independent traversal: a broader header mask can otherwise
    # skip a later key whose old mask extends beyond the new header's end.
    urls = iter(()) if local else iter(URL_RE.finditer(result))
    url = next(urls, None)
    userinfo_end = -1
    search_from = 0
    prefix_pattern = LEGACY_ASSIGNMENT_PREFIX_RE if legacy else SECRET_ASSIGNMENT_PREFIX_RE
    assignment_pattern = LEGACY_ASSIGNMENT_RE if legacy else SECRET_ASSIGNMENT_RE
    while prefix := prefix_pattern.search(result, search_from):
        # Classify before scanning a value: x=x=x=... must not repeatedly
        # capture the entire remaining suffix for every public name.
        search_from = prefix.end()
        match = prefix
        while url is not None and url.end() <= match.start():
            url = next(urls, None)
        in_url = (url is not None and url.start() <= match.start()
                  and prefix.end() < url.end())
        name = match.group("name")
        if not legacy and "\\" in name:
            try:
                name = json.loads('"' + name + '"')
            except ValueError:
                pass
        if in_url and not legacy:
            name = unquote(name)
        key_pattern = LEGACY_SECRET_KEY_RE if legacy else SECRET_KEY_RE
        if not (key_pattern.search(name)
                or (not legacy and in_url and _query_secret_name(name))):
            continue
        match = assignment_pattern.match(result, prefix.start())
        if match is None:
            continue
        if in_url:
            # Cache once per URL so many query parameters remain linear.
            # Sensitive userinfo names also had historical assignment masks;
            # keep those, even when they include the host or public suffix.
            if userinfo_end < url.start():
                span = _url_password_span(url.group())
                userinfo_end = url.start() + span[1] + 1 if span else url.start()
            if match.start() < userinfo_end:
                in_url = False
        if match.group("prefix").rstrip().endswith(":"):
            # Colon syntax retained header semantics in every historical
            # parser, including URL paths and incomplete userinfo candidates.
            in_url = False
        value = match.group("value")
        end = match.end()
        quote = '\\"' if value.startswith('\\"') else (
            value[0] if value[:1] in {"'", '"'} else ""
        )
        enclosing_quote = ""
        if local:
            if not match.group("prefix").rstrip().endswith(":"):
                end = max(end, _local_secret_end(result, match.start("value")))
        elif in_url:
            # URL punctuation and shell syntax both describe secret bytes.
            # Neither parser may shorten the other's recognised value.
            boundary = URL_VALUE_END_RE.search(result, match.start("value"), url.end())
            url_end = boundary.start() if boundary else url.end()
            shell_end, enclosing_quote = scanner.boundary(match.start("value"))
            if match.end() > shell_end:
                # A recognised quoted value can span a shell separator. Its
                # final quote may itself join another quoted/raw fragment.
                shell_end, _ = scanner.boundary(match.end() - 1)
            legacy_end, _ = legacy_scanner.boundary(match.start("value"))
            local_end = _local_secret_end(result, match.start("value"))
            end = max(url_end, shell_end, legacy_end, local_end, match.end())
        elif not match.group("prefix").rstrip().endswith(":"):
            # A regex alternative for one quoted string is not a whole shell
            # value: TOKEN=""secret and --token 'first'last are single words.
            # JSON/header colon values retain their separate parsing below.
            shell_end, enclosing_quote = scanner.boundary(match.start("value"))
            # A context estimate must never shorten an already recognised
            # quoted value and reveal its suffix.
            legacy_end, legacy_quote = legacy_scanner.boundary(match.start("value"))
            if legacy:
                enclosing_quote = legacy_quote
            end = max(end, shell_end, legacy_end, _local_secret_end(result, match.start("value")))
        elif not _json_key_context(result, match.start("name")):
            # Quoting a header NAME does not turn a shell argument into JSON.
            # A text header (even with a log prefix) spans the logical line.
            shell_end, enclosing_quote = scanner.boundary(match.start("value"))
            if enclosing_quote:
                header_end = _quoted_header_end(
                    result, match.start("value"), enclosing_quote,
                    ansi_c=scanner.enclosing_quote_kind == "$'",
                )
                end = max(end, header_end, shell_end)
            else:
                end = max(end, shell_end, _header_line_end(result, match.start("value")))
        if value.startswith(("{", "[")) and value != "[REDACTED]":
            # A sensitive JSON key may contain an entire object or array.
            # A scalar regex alone would hide only its first fragment.
            try:
                _, json_end = decoder.raw_decode(result, match.start("value"))
                end = max(end, json_end)
            except (ValueError, RecursionError):
                # Malformed/deep structured values are not safe to show partially.
                end = len(result)
        if "authorization" in name.lower() and not quote:
            # Historical implementations hid every unquoted Authorization
            # value through LF, including lone CR and a shell closing quote.
            # Logical header folding may extend that old endpoint further.
            newline = result.find("\n", match.start("value"))
            historical_end = newline if newline >= 0 else len(result)
            if local:
                # 739cdbe replaced even a longer scalar/JSON endpoint with
                # LF. Its following assignments must still contribute masks.
                end = historical_end
            else:
                end = max(end, historical_end,
                          _header_line_end(result, match.start("value")))
        if (scanner.enclosing_quote_kind == "$'" and enclosing_quote
                and result.find("\\'", match.start("value"), end) >= 0):
            # In ANSI-C quoting an apostrophe can itself be secret data.
            # Do not synthesize an ambiguous copy after hiding its escape.
            enclosing_quote = ""
        if in_url:
            # Restore an enclosing shell delimiter, never query parameters
            # which any historical shell parser included in the secret word.
            replacement = "[REDACTED]" + (enclosing_quote if end == shell_end else "")
        else:
            replacement = ("[REDACTED]" + enclosing_quote if enclosing_quote
                           else quote + "[REDACTED]" + quote)
        masks.append((match.start("value"), end, replacement))
        consumed = end
        search_from = consumed
    return masks


SHELL_NAME_SYNTAX_RE = re.compile(r"\\\n|\\(.)|\$?['\"]", re.DOTALL)
ANSI_C_WORD_RE = re.compile(r"\$'((?:\\[\s\S]|[^'\\])*(?:\\(?=\Z))?)(?:'|\Z)")
ANSI_C_ESCAPE_RE = re.compile(
    r"\\(?:[0-7]{1,3}|x[0-9a-fA-F]{1,2}|u[0-9a-fA-F]{1,4}|"
    r"U[0-9a-fA-F]{1,8}|c[\s\S]|[\s\S])"
)
ANSI_C_ESCAPES = {
    "a": "\a", "b": "\b", "e": "\x1b", "E": "\x1b", "f": "\f",
    "n": "\n", "r": "\r", "t": "\t", "v": "\v",
    "\\": "\\", "'": "'", '"': '"', "?": "?",
}


def _ansi_c_name_source(text: str) -> tuple[str, list[int]]:
    """Decode literal ANSI-C fragments for name recognition, never execution.

    Every decoded character points to its original escape. Unknown escapes
    retain their spelling for the existing conservative shell normalization.
    The ordinary normalization pass also runs independently, so decoding can
    only add masks, including for malformed/incomplete display snippets.
    """
    pieces: list[str] = []
    offsets: list[int] = []
    consumed = 0
    for word in ANSI_C_WORD_RE.finditer(text):
        pieces.append(text[consumed:word.start()])
        offsets.extend(range(consumed, word.start()))
        body_start, body_end = word.span(1)
        position = body_start
        for escape in ANSI_C_ESCAPE_RE.finditer(text, body_start, body_end):
            pieces.append(text[position:escape.start()])
            offsets.extend(range(position, escape.start()))
            spelling = escape.group()[1:]
            decoded = ANSI_C_ESCAPES.get(spelling)
            if spelling[0] in "01234567":
                decoded = chr(int(spelling, 8) % 256)
            elif spelling[0] in "xuU" and len(spelling) > 1:
                codepoint = int(spelling[1:], 16)
                if codepoint <= 0x10ffff:
                    decoded = chr(codepoint)
            elif spelling[0] == "c" and len(spelling) == 2:
                decoded = chr(127 if spelling[1] == "?" else ord(spelling[1].upper()[0]) & 31)
            if decoded == "\0":
                # Bash truncates this ANSI-C fragment at NUL, including its
                # unprocessed tail. Adjacent quoted/raw fragments still join.
                position = body_end
                break
            if decoded is None:
                pieces.append(escape.group())
                offsets.extend(range(escape.start(), escape.end()))
            else:
                pieces.append(decoded)
                offsets.append(escape.start())
            position = escape.end()
        pieces.append(text[position:body_end])
        offsets.extend(range(position, body_end))
        consumed = word.end()
    pieces.append(text[consumed:])
    offsets.extend(range(consumed, len(text)))
    return "".join(pieces), offsets


def _shell_normalized_source(text: str) -> tuple[str, list[int]]:
    """Build a conservative shell-name view with exact original offsets.

    Remove quotes and escapes even when they might be literal inside another
    quote. Display snippets can omit their enclosing shell/context, so this
    ambiguity deliberately adds masks. Values are always scanned in the raw
    source, and no substitutions are evaluated.
    """
    pieces: list[str] = []
    offsets: list[int] = []
    consumed = 0
    for match in SHELL_NAME_SYNTAX_RE.finditer(text):
        pieces.append(text[consumed:match.start()])
        offsets.extend(range(consumed, match.start()))
        if match.group(1) is not None:
            pieces.append(match.group(1))
            offsets.append(match.start(1))
        consumed = match.end()
    pieces.append(text[consumed:])
    offsets.extend(range(consumed, len(text)))
    return "".join(pieces), offsets


def _shell_assignment_masks(text: str, *, ansi_c: bool = False) -> list[tuple[int, int, str]]:
    """Recognize assembled field names without losing their original context."""
    if not SHELL_NAME_SYNTAX_RE.search(text):
        return []
    if ansi_c:
        if "$'" not in text:
            return []
        decoded, original_offsets = _ansi_c_name_source(text)
        normalized, offsets = _shell_normalized_source(decoded)
        offsets = [original_offsets[position] for position in offsets]
    else:
        normalized, offsets = _shell_normalized_source(text)

    def source_end(end: int) -> int:
        # The next surviving source offset includes every byte of a decoded
        # escape and any removed closing quotes, even at the end of a value.
        return offsets[end] if end < len(offsets) else len(text)

    masks: list[tuple[int, int, str]] = []
    scanner = _ShellSecretScanner(text)
    legacy_scanner = _ShellSecretScanner(text, legacy_context=True)
    urls = iter(URL_RE.finditer(text))
    url = next(urls, None)
    search_from = consumed = 0
    while prefix := SECRET_ASSIGNMENT_PREFIX_RE.search(normalized, search_from):
        search_from = prefix.end()
        name = prefix.group("name")
        raw_name_start = offsets[prefix.start()]
        while url is not None and url.end() <= raw_name_start:
            url = next(urls, None)
        in_url = (url is not None and url.start() <= raw_name_start < url.end())
        classified_name = unquote(name) if in_url else name
        if (not (SECRET_KEY_RE.search(classified_name)
                 or (in_url and _query_secret_name(classified_name)))
                or (prefix.end() == len(normalized) and not ansi_c)):
            continue
        raw_prefix = SECRET_ASSIGNMENT_PREFIX_RE.match(text, offsets[prefix.start()])
        if raw_prefix is not None and raw_prefix.group("name") == name:
            # Raw recognition already covers this name, including a JSON
            # member's closing quote. Its value must keep JSON boundaries;
            # interpreting that quote as shell syntax would hide public peers.
            continue
        if ansi_c:
            # Decoding value whitespace must not move its start past raw
            # escapes/quotes. Locate the separator in the original source;
            # an encoded separator may be partly masked, conservatively.
            if prefix.group("operator"):
                start = offsets[prefix.end("operator") - 1] + 1
            else:
                start = source_end(prefix.end("name"))
            while start < len(text) and text[start].isspace():
                start += 1
        else:
            start = offsets[prefix.end()]
        if start < consumed:
            continue
        match = SECRET_ASSIGNMENT_RE.match(normalized, prefix.start())
        if match is None and not ansi_c:
            continue
        match_end = match.end() if match is not None else prefix.end()
        shell_end, enclosing_quote = scanner.boundary(start)
        legacy_end, _ = legacy_scanner.boundary(start)
        end = max(source_end(match_end), shell_end, legacy_end,
                  _local_secret_end(text, start))
        if in_url:
            # Normalizing names must not narrow URL values to shell syntax:
            # punctuation such as ; and parentheses can be password bytes.
            boundary = URL_VALUE_END_RE.search(text, start, url.end())
            url_end = boundary.start() if boundary else url.end()
            end = max(end, url_end)
        if prefix.group().rstrip().endswith(":"):
            if enclosing_quote:
                end = max(end, _quoted_header_end(
                    text, start, enclosing_quote,
                    ansi_c=scanner.enclosing_quote_kind == "$'",
                ))
            else:
                end = max(end, _header_line_end(text, start))
        if "authorization" in classified_name.lower():
            end = max(end, _header_line_end(text, start))
        if (scanner.enclosing_quote_kind == "$'" and enclosing_quote
                and text.find("\\'", start, end) >= 0):
            enclosing_quote = ""
        replacement = "[REDACTED]" + (enclosing_quote if end == shell_end else "")
        masks.append((start, end, replacement))
        consumed = end
        search_from = match_end
    return masks


def _render_masks(text: str, *streams: list[tuple[int, int, str]]) -> str:
    """Union ordered source spans; no rule can uncover another rule's bytes."""
    pieces: list[str] = []
    consumed = 0
    pending: tuple[int, int, str] | None = None

    def content_span(mask: tuple[int, int, str]) -> tuple[int, int, str]:
        # A retained delimiter is visible source, not part of a mask. Exclude
        # it before unioning: another parser may hide that very quote, even
        # when both nominal spans are equal. Formatting must not uncover it.
        start, end, replacement = mask
        opening = '\\"' if replacement.startswith('\\"') else (
            replacement[:1] if replacement[:1] in {"'", '"'} else ""
        )
        if opening and text.startswith(opening, start, end):
            start += len(opening)
        closing = '\\"' if replacement.endswith('\\"') else (
            replacement[-1:] if replacement[-1:] in {"'", '"'} else ""
        )
        if closing and text.endswith(closing, start, end):
            end -= len(closing)
        return start, end, "[REDACTED]"

    # Independent historical parsers often yield identical masks. Keep their
    # recognition independent, but avoid trimming/sorting/merging duplicates.
    unique_streams: list[list[tuple[int, int, str]]] = []
    for stream in streams:
        if stream and stream not in unique_streams:
            unique_streams.append(stream)
    # Trimming a leading quote can reorder nearby starts within a stream.
    content_streams = [sorted(map(content_span, stream)) for stream in unique_streams]
    for start, end, replacement in heapq.merge(*content_streams, key=lambda mask: mask[:2]):
        if pending is not None:
            previous_start, previous_end, previous_replacement = pending
            if start < previous_end or (start, end) == (previous_start, previous_end):
                # Duplicate empty values still need only one placeholder.
                pending = (previous_start, max(end, previous_end),
                           replacement if end > previous_end else previous_replacement)
                continue
            pieces.extend((text[consumed:previous_start],
                           previous_replacement))
            consumed = previous_end
        pending = start, end, replacement
    if pending is not None:
        start, end, replacement = pending
        pieces.extend((text[consumed:start], replacement))
        consumed = end
    pieces.append(text[consumed:])
    return "".join(pieces)
