"""Exact prompt delivery inside the bridge process.

`starling send` proves delivery correctly but costs about twenty interpreter
launches and two fixed pauses per message. This module performs the same
protocol without leaving the process: the same per-session writer lock, the
same receipt and recovery files, and the same UserPromptSubmit journal that
the installed hook writes. Anything unusual (a leftover recovery record, a
prior receipt, a control command in flight) is handed back to `starling send`,
which remains the single owner of recovery.
"""

from __future__ import annotations

import fcntl
import hashlib
import importlib.machinery
import importlib.util
import json
import os
import re
import secrets
import stat
import subprocess
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from .delivery import LATE_ACK_SECONDS
from .history import encoded_project_dir
from .i18n import tr


class NotSent(Exception):
    """Nothing was inserted into the terminal; the same delivery may retry."""


class Fallback(Exception):
    """State this path does not own; `starling send` must handle the delivery."""


class Unproven(Exception):
    """The text was inserted and the hook did not acknowledge it in time."""


class _Unreadable(Exception):
    pass


class _Wider(Exception):
    pass


SESSION_ID = re.compile(r"s-[A-Za-z0-9._-]+\Z")
DELIVERY_ID = re.compile(r"[0-9a-f]{64}\Z")
SESSION_SAFE = re.compile(r"[A-Za-z0-9-]+\Z")
CONTROL_LINE = re.compile(r"/(model|effort|compact)(\s.*)?\Z", re.S)
CSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
NUMBERED_CHOICE = re.compile(r"❯[\s ]*[0-9]+\.")
CHIP = "[Pasted text"
MAX_PROMPT_BYTES = 131072
ACCEPT_NS = 12_000_000_000


def _visible_with_dim(line: str) -> tuple[str, list[bool]]:
    visible: list[str] = []
    flags: list[bool] = []
    dim = False
    position = 0
    while position < len(line):
        match = CSI.match(line, position)
        if match:
            sequence = match.group(0)
            if sequence.endswith("m"):
                body = sequence[2:-1]
                for raw in (body.split(";") if body else ["0"]):
                    try:
                        parameter = int(raw.split(":", 1)[0] or "0")
                    except ValueError:
                        continue
                    if parameter in (0, 22):
                        dim = False
                    elif parameter == 2:
                        dim = True
            position = match.end()
            continue
        visible.append("�" if line[position] == "\x1b" else line[position])
        flags.append(False if line[position] == "\x1b" else dim)
        position += 1
    return "".join(visible), flags


def parse_input_text(raw: str, cursor_x: int, *, windowed: bool = False) -> str:
    """Port of `parse_input_text` in starling; a parity test keeps the two equal."""
    lines = raw.splitlines()
    after_prompt = False
    for index in range(len(lines) - 1, -1, -1):
        text = CSI.sub("", lines[index])
        if text.startswith("❯"):
            if after_prompt:
                raise _Unreadable
            if windowed and index == 0:
                raise _Wider
            text, dims = _visible_with_dim(lines[index])
            break
        after_prompt = after_prompt or bool(text.strip())
    else:
        raise _Wider
    start = 1
    while start < len(text) and text[start] in " \t ":
        start += 1
    end = len(text)
    while end > start and text[end - 1] in " \t ":
        end -= 1
    value = text[start:end]
    glyph_dims = [flag for char, flag in zip(value, dims[start:end]) if not char.isspace()]
    ghost = (bool(value) and not value.startswith(CHIP) and cursor_x <= 2
             and bool(glyph_dims) and all(glyph_dims))
    return "" if ghost else value


def is_workspace_trust(pane: str) -> bool:
    flat = pane.replace("\n", "")
    return ("Yes, I trust this folder" in flat and "No, exit" in flat
            and re.search(r"❯[\s ]*1\.", pane) is not None
            and any(marker in flat for marker in (
                "Is this a project you created or one you trust?",
                "Quick safety check", "Enter to confirm")))


def is_other_modal(pane: str) -> bool:
    return not is_workspace_trust(pane) and NUMBERED_CHOICE.search(pane) is not None


class FastSender:
    def __init__(self, state_root: Path, hook_path: Path, *, tmux_timeout: float = 2.0) -> None:
        self.state_root = Path(state_root)
        self.state_dir = self.state_root / "sessions"
        self.hook_path = Path(hook_path)
        # Sends Claude Code queued: (session, delivery, digest, enter wall).
        # Their hook rows come later and belong to them, not to a repeat.
        self._queued: list[tuple[str, str, str, float]] = []
        self._queued_lock = threading.Lock()
        self.tmux_timeout = tmux_timeout
        self.claude_projects = Path("~/.claude/projects").expanduser()
        self._hook: Any = None
        self._hook_identity: tuple | None = None
        self._hook_lock = threading.Lock()
        # Narrow seam for the acceptance stand's "interrupted before Enter"
        # scenario. Production performs no operation here.
        self.before_enter = lambda: None

    # -- collaborators ----------------------------------------------------

    def hook(self) -> Any:
        """The installed hook itself: no second copy of the digest or journal."""
        with self._hook_lock:
            try:
                info = os.stat(self.hook_path)
            except OSError as error:
                raise Fallback(f"hook is unavailable: {error}") from None
            identity = (info.st_ino, info.st_mtime_ns, info.st_size)
            if self._hook is None or identity != self._hook_identity:
                loader = importlib.machinery.SourceFileLoader("starling_hook_inprocess", str(self.hook_path))
                spec = importlib.util.spec_from_loader(loader.name, loader)
                module = importlib.util.module_from_spec(spec)
                try:
                    loader.exec_module(module)
                except Exception as error:
                    raise Fallback(f"hook cannot be loaded: {type(error).__name__}") from None
                if not all(callable(getattr(module, name, None)) for name in (
                        "prompt_digest", "prompt_journal_base", "claim_prompt", "prompt_in_window")):
                    raise Fallback("hook has no exact prompt acknowledgments")
                self._hook, self._hook_identity = module, identity
            return self._hook

    def _tmux(self, socket: Path, *args: str) -> str:
        result = subprocess.run(
            ["tmux", "-S", str(socket), *args], stdin=subprocess.DEVNULL,
            capture_output=True, timeout=self.tmux_timeout, check=False,
        )
        if result.returncode:
            raise OSError(result.stderr.decode("utf-8", "replace").strip() or tr('transport.tmux_failed'))
        return result.stdout.decode("utf-8", "replace")

    def _input_text(self, socket: Path, pane: str, cursor_x: int, cursor_y: int, history: int) -> str:
        def capture(start: str) -> str:
            return self._tmux(socket, "capture-pane", "-p", "-e", "-J", "-t", pane,
                              "-S", start, "-E", str(cursor_y))
        if cursor_y + history <= 128:
            return parse_input_text(capture("-32768"), cursor_x)
        for rows in (128, 512):
            try:
                return parse_input_text(capture(str(cursor_y - rows)), cursor_x, windowed=True)
            except _Wider:
                continue
        return parse_input_text(capture("-32768"), cursor_x)

    def _composer(self, socket: Path, pane: str, *prefix: str) -> tuple[str, str]:
        """(visible screen, input text) of the pinned pane; input may be unreadable."""
        fields = self._tmux(socket, *prefix, "display-message", "-p", "-t", pane,
                            "#{pane_id} #{cursor_x} #{cursor_y} #{history_size}").split()
        if len(fields) != 4 or fields[0] != pane or not all(item.isdigit() for item in fields[1:]):
            raise OSError(tr('transport.cursor_unreadable'))
        screen = self._tmux(socket, "capture-pane", "-p", "-J", "-t", pane)
        return screen, self._input_text(socket, pane, *(int(item) for item in fields[1:]))

    def _require_empty(self, socket: Path, pane: str, *prefix: str) -> None:
        try:
            screen, text = self._composer(socket, pane, *prefix)
        except (_Unreadable, _Wider):
            raise NotSent(tr('transport.input_unavailable')) from None
        if CHIP in screen:
            raise NotSent(tr('transport.paste_chip'))
        if text:
            raise NotSent(tr('transport.input_not_empty'))

    @staticmethod
    def _pin(path: Any, *, dir_fd: int | None = None, create: bool = False) -> int:
        if create:
            try:
                os.mkdir(path, 0o700, dir_fd=dir_fd)
            except FileExistsError:
                pass
        descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_CLOEXEC | os.O_NOFOLLOW,
                             dir_fd=dir_fd)
        try:
            info = os.fstat(descriptor)
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
                raise OSError(tr('transport.directory_unsafe'))
            if create:
                os.fchmod(descriptor, 0o700)
            return descriptor
        except BaseException:
            os.close(descriptor)
            raise

    @staticmethod
    def _persist(directory: int, name: str, document: dict) -> None:
        """Replace atomically; both the file and its directory reach storage."""
        temporary = ".receipt." + secrets.token_hex(12)
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC,
                             0o600, dir_fd=directory)
        try:
            with os.fdopen(descriptor, "w", encoding="utf-8") as output:
                output.write(json.dumps(document, separators=(",", ":")) + "\n")
                output.flush()
                os.fsync(output.fileno())
            os.replace(temporary, name, src_dir_fd=directory, dst_dir_fd=directory)
            os.fsync(directory)
        except BaseException:
            try:
                os.unlink(temporary, dir_fd=directory)
            except OSError:
                pass
            raise

    ADOPT_SECONDS = 600

    def _claim_queued_rows(self, hook: Any, session_id: str) -> None:
        """Give each queued send of ours the late hook row of its own text."""
        now = time.time()
        with self._queued_lock:
            self._queued = [entry for entry in self._queued if now - entry[3] <= self.ADOPT_SECONDS]
            pending = [entry for entry in self._queued if entry[0] == session_id]
        if not pending:
            return
        with hook.prompt_journal(session_id) as (directory, rows):
            claimed = False
            for entry in pending:
                for row in rows:
                    if (row.get("claimed_by") in (None, "") and float(row.get("time") or 0) >= entry[3] - 0.5
                            and entry[2] in (row.get("prompt_sha256"), row.get("content_sha256"))):
                        row["claimed_by"] = entry[1]
                        with self._queued_lock:
                            if entry in self._queued:
                                self._queued.remove(entry)
                        claimed = True
                        break
            if claimed:
                hook.save_prompt_journal(directory, rows)

    def _adopt_earlier_acceptance(self, hook: Any, session_id: str, delivery_id: str,
                                  digest: str) -> int | None:
        """Claim a recent unowned journal row with this exact text, if any.

        18.11 a paste was accepted while its attempt reported nothing, and
        the retry pasted the same message again. A row no delivery has
        claimed, with our exact digest, minutes old, is that lost success.
        """
        now = time.time()
        with hook.prompt_journal(session_id) as (directory, rows):
            for row in reversed(rows):
                if now - float(row.get("time") or 0) > self.ADOPT_SECONDS:
                    break
                if (row.get("claimed_by") in (None, "")
                        and digest in (row.get("prompt_sha256"), row.get("content_sha256"))):
                    row["claimed_by"] = delivery_id
                    hook.save_prompt_journal(directory, rows)
                    return int(row["seq"])
        return None

    LATE_SECONDS = LATE_ACK_SECONDS

    def adopt_late(self, session_id: str, delivery_id: str, text: str, since: float) -> int | None:
        """Claim the hook row of a send whose acknowledgment came late.

        21.11 a paste made during /compact was queued by Claude Code and
        submitted two minutes later, after the acknowledgment window: the
        row stayed unclaimed and the queue waited on the owner's card.
        """
        if not SESSION_ID.match(session_id) or not DELIVERY_ID.match(delivery_id):
            return None
        hook = self.hook()
        digest = hook.prompt_digest(text.replace("\r", "\n"))
        with hook.prompt_journal(session_id) as (directory, rows):
            for row in rows:
                observed = float(row.get("time") or 0)
                if not since - 5 <= observed <= since + self.LATE_SECONDS:
                    continue
                if row.get("claimed_by") == delivery_id:
                    return int(row["seq"])
                if (row.get("claimed_by") in (None, "")
                        and digest in (row.get("prompt_sha256"), row.get("content_sha256"))):
                    row["claimed_by"] = delivery_id
                    hook.save_prompt_journal(directory, rows)
                    return int(row["seq"])
        return None

    def _claude_queued(self, session_id: str, since: float, until: float) -> bool:
        """Claude Code recorded an "enqueue" in its transcript during our Enter.

        A busy Claude queues the paste and submits it at the next tool
        boundary, so UserPromptSubmit fires after our window. Its transcript
        says so the moment it happens; nothing else would explain an enqueue
        in this one-session window, where the bridge pastes alone.
        """
        try:
            info = json.loads((self.state_dir / f"{session_id}.json").read_text())
            claude_id = info.get("claude_session_id")
            if not claude_id:
                # A fresh starling session does not record it; its hook journal does.
                with self.hook().prompt_journal(session_id) as (_, rows):
                    claude_id = rows[-1]["claude_session_id"] if rows else None
            if not isinstance(claude_id, str) or not SESSION_SAFE.fullmatch(claude_id):
                return False
            transcript = (encoded_project_dir(self.claude_projects, Path(info["workdir"]))
                          / f"{claude_id}.jsonl")
            with transcript.open("rb") as stream:
                stream.seek(max(0, transcript.stat().st_size - 4_194_304))
                tail = stream.read().decode("utf-8", "replace").splitlines()
        except (OSError, ValueError, KeyError, TypeError):
            return False
        for line in reversed(tail):
            if '"queue-operation"' not in line:
                continue
            try:
                record = json.loads(line)
                stamp = record["timestamp"].replace("Z", "+00:00")
                wall = datetime.fromisoformat(stamp).timestamp()
            except (ValueError, KeyError, TypeError, AttributeError):
                continue
            if record.get("operation") == "enqueue" and since - 0.5 <= wall <= until:
                return True
        return False

    # -- the delivery -----------------------------------------------------

    def send(self, session_id: str, text: str, delivery_id: str) -> tuple[dict, dict]:
        """Returns the accepted receipt and the measured phase durations."""
        started = time.monotonic()
        payload = text.encode("utf-8")
        if (not SESSION_ID.match(session_id) or not DELIVERY_ID.match(delivery_id)
                or not text.strip() or len(payload) > MAX_PROMPT_BYTES
                or CONTROL_LINE.match(text.split("\n", 1)[0])):
            raise Fallback("request needs the starling validator")
        socket = self.state_root / "tmux" / f"{session_id}.sock"
        try:
            if not (self.state_dir / f"{session_id}.json").is_file() or not stat.S_ISSOCK(os.lstat(socket).st_mode):
                raise Fallback("session is not live")
        except OSError:
            raise Fallback("session is not live") from None
        hook = self.hook()
        marker_name = f".send-recovery-{session_id}.json"
        receipt_name = f"{delivery_id}.json"
        opened: list[int] = []
        try:
            try:
                sessions = self._pin(self.state_dir)
                opened.append(sessions)
                lock = os.open(f".send-{session_id}.lock",
                               os.O_WRONLY | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600, dir_fd=sessions)
                opened.append(lock)
            except OSError as error:
                raise NotSent(tr('transport.lock_unavailable', error=error)) from None
            deadline = time.monotonic() + 1.0
            while True:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= deadline:
                        raise NotSent(tr('transport.lock_timeout')) from None
                    time.sleep(0.02)
            return self._send_locked(hook, session_id, text, payload, delivery_id, socket,
                                     sessions, opened, marker_name, receipt_name, started)
        finally:
            for descriptor in reversed(opened):
                os.close(descriptor)

    def _send_locked(self, hook: Any, session_id: str, text: str, payload: bytes, delivery_id: str,
                     socket: Path, sessions: int, opened: list[int], marker_name: str,
                     receipt_name: str, started: float) -> tuple[dict, dict]:
        def exists(name: str, directory: int) -> bool:
            try:
                os.stat(name, dir_fd=directory, follow_symlinks=False)
                return True
            except FileNotFoundError:
                return False

        if exists(marker_name, sessions):
            raise Fallback("an earlier send awaits recovery")
        try:
            deliveries = self._pin("deliveries", dir_fd=sessions, create=True)
            opened.append(deliveries)
            receipts = self._pin(session_id, dir_fd=deliveries, create=True)
            opened.append(receipts)
        except OSError as error:
            raise NotSent(tr('transport.records_unavailable', error=error)) from None
        if exists(receipt_name, receipts):
            raise Fallback("this delivery already has a receipt")
        try:
            fields = self._tmux(socket, "display-message", "-p", "-t", "main",
                                "#{pane_id} #{window_id} #{pane_input_off} #{@starling_control_operation}").split()
        except (OSError, subprocess.TimeoutExpired) as error:
            raise NotSent(tr('transport.tmux_unavailable', error=error)) from None
        if len(fields) != 3 or fields[2] != "0":
            # A control command owns the pane, or input was left disabled.
            raise Fallback("pane is owned by another operation")
        pane, window = fields[:2]
        if not re.fullmatch(r"%[0-9]+", pane) or not re.fullmatch(r"@[0-9]+", window):
            raise NotSent(tr('transport.pane_unknown'))
        try:
            self._require_empty(socket, pane)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise NotSent(tr('transport.tmux_unavailable', error=error)) from None
        try:
            digest = hook.prompt_digest(text.replace("\r", "\n"))
            self._claim_queued_rows(hook, session_id)
            earlier = self._adopt_earlier_acceptance(hook, session_id, delivery_id, digest)
            base = hook.prompt_journal_base(session_id)
        except Exception:
            raise NotSent(tr('transport.journal_unavailable')) from None
        if earlier is not None:
            # Claude already received this exact text and nobody owns that
            # record: an earlier attempt of ours pasted it. Never paste twice.
            receipt = {"session_id": session_id, "delivery_id": delivery_id,
                       "payload_sha256": hashlib.sha256(payload).hexdigest(), "phase": "accepted",
                       "accepted": True, "pre_marker": {}, "post_marker": {}, "prompt_base": earlier - 1,
                       "prompt_sha256": digest, "claude_session_id": "",
                       "ack_source": "UserPromptSubmit", "ack_seq": earlier, "adopted": True}
            self._persist(receipts, receipt_name, receipt)
            return receipt, {"total": time.monotonic() - started, "prepare": 0.0, "render": 0.0,
                             "ack": 0.0, "extra_enters": 0.0}

        payload_name = ".send." + secrets.token_hex(8)
        buffer = f"starling-{session_id}-{os.getpid()}-{secrets.token_hex(4)}"
        marker = {"session_id": session_id, "operation": buffer,
                  "payload": str(self.state_dir / payload_name), "delivery_id": delivery_id,
                  "pane_id": pane, "pasting": False, "chip_owned": False}
        wall, mono = time.time(), time.monotonic_ns()
        window_proof = {"paste_wall": wall, "paste_mono": mono, "enter_wall": wall, "enter_mono": mono,
                        "until_wall": wall + ACCEPT_NS / 1e9, "until_mono": mono + ACCEPT_NS}
        receipt = {"session_id": session_id, "delivery_id": delivery_id,
                   "payload_sha256": hashlib.sha256(payload).hexdigest(), "phase": "pasting",
                   "accepted": False, "pre_marker": {}, "post_marker": None, "prompt_base": base,
                   "prompt_sha256": digest, "claude_session_id": "", "prompt_window": window_proof}

        def release() -> None:
            """Give the untouched pane back; used only while nothing was pasted."""
            self._tmux(socket, "select-pane", "-e", "-t", pane)
            for name in (marker_name, payload_name):
                try:
                    os.unlink(name, dir_fd=sessions)
                except FileNotFoundError:
                    pass

        def withdraw() -> None:
            """No paste happened: an absent receipt is the unstarted state."""
            try:
                os.unlink(receipt_name, dir_fd=receipts)
            except FileNotFoundError:
                pass
            os.fsync(receipts)

        # Ownership is durable before input is disabled: a crash from here on
        # is repaired by `starling send-recover`, which the bridge runs at startup.
        try:
            descriptor = os.open(payload_name, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_CLOEXEC,
                                 0o600, dir_fd=sessions)
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(payload)
            self._persist(sessions, marker_name, marker)
        except OSError as error:
            # Input was never disabled and nothing was inserted.
            for name in (marker_name, payload_name):
                try:
                    os.unlink(name, dir_fd=sessions)
                except OSError:
                    pass
            raise NotSent(tr('transport.records_unwritable', error=error)) from None
        receipt_written = False
        try:
            self._require_empty(socket, pane, "select-pane", "-d", "-t", pane, ";")
            # Set first: a failed directory sync may still have left the file.
            receipt_written = True
            self._persist(receipts, receipt_name, receipt)
            self._persist(sessions, marker_name, dict(marker, pasting=True, chip_owned=True))
            self._tmux(socket, "load-buffer", "-b", buffer, str(self.state_dir / payload_name))
        except BaseException as error:
            # No paste command has run. Withdraw the claim so the same
            # delivery retries; if that fails the records stay for recovery.
            try:
                if receipt_written:
                    withdraw()
                release()
            except (OSError, subprocess.TimeoutExpired):
                raise Unproven(tr('transport.prepare_restore_failed', error=error)) from None
            if isinstance(error, NotSent):
                raise
            if isinstance(error, (OSError, subprocess.TimeoutExpired)):
                raise NotSent(tr('transport.prepare_failed', error=error)) from None
            raise
        prepared = time.monotonic()

        # Focus is checked in the same tmux command queue as the insertion.
        try:
            result = self._tmux(
                socket, "if-shell", "-F", "-t", "main",
                f"#{{&&:#{{==:#{{pane_id}},{pane}}},#{{==:#{{window_id}},{window}}}}}",
                f"select-pane -e -t {pane} ; paste-buffer -p -d -b {buffer} -t {pane} ; select-pane -d -t {pane}",
                "display-message -p STARLING_PANE_CHANGED")
        except (OSError, subprocess.TimeoutExpired) as error:
            raise Unproven(tr('transport.paste_incomplete', error=error)) from None
        if result.strip() == "STARLING_PANE_CHANGED":
            try:
                withdraw()
                self._tmux(socket, "delete-buffer", "-b", buffer)
                release()
            except (OSError, subprocess.TimeoutExpired) as error:
                raise Unproven(tr('transport.pane_restore_failed', error=error)) from None
            raise NotSent(tr('transport.pane_changed'))

        def enter() -> None:
            self._tmux(socket, "select-pane", "-e", "-t", pane, ";", "send-keys", "-t", pane, "Enter",
                       ";", "select-pane", "-d", "-t", pane)

        def staged() -> bool:
            """Our insertion is the only thing that can fill this composer."""
            try:
                screen, value = self._composer(socket, pane)
            except (_Unreadable, _Wider):
                return True
            return CHIP in screen or bool(value)

        # Claude absorbs a paste asynchronously and can drop an Enter sent in
        # the same tick. Wait for the composer to show it, at most the former
        # fixed half second.
        ready_deadline = time.monotonic() + 0.5
        try:
            while time.monotonic() < ready_deadline and not staged():
                time.sleep(0.02)
            pasted = time.monotonic()
            self.before_enter()
            # The acceptance window opens here, as in starling: preparation time
            # must not be taken out of the hook's twelve seconds.
            wall, mono = time.time(), time.monotonic_ns()
            window_proof.update(enter_wall=wall, enter_mono=mono,
                                until_wall=wall + ACCEPT_NS / 1e9, until_mono=mono + ACCEPT_NS)
            self._persist(receipts, receipt_name, receipt)
            enter()
        except (OSError, subprocess.TimeoutExpired) as error:
            raise Unproven(tr('transport.enter_incomplete', error=error)) from None

        journal = self.state_dir / "deliveries" / session_id / "prompts.jsonl"

        def signature() -> tuple | None:
            try:
                info = os.stat(journal)
                return info.st_ino, info.st_mtime_ns, info.st_size
            except OSError:
                return None

        seen: Any = object()
        ack: dict = {}
        allow_enters, extra_enters = True, 0
        next_look = time.monotonic() + 0.35
        expected = text.replace("\r", "\n").rstrip("\n ")
        while time.monotonic_ns() < window_proof["until_mono"]:
            current = signature()
            if current != seen:
                seen = current
                try:
                    ack = hook.claim_prompt(session_id, delivery_id, base, "", digest, window_proof)
                except Exception:
                    # Failed evidence never justifies another key.
                    ack, allow_enters, seen = {}, False, object()
                if ack.get("ack_source") == "UserPromptSubmit" and type(ack.get("ack_seq")) is int:
                    break
            ack = {}
            if allow_enters and extra_enters < 5 and time.monotonic() >= next_look:
                # Evidence comes first; the screen is consulted only after a
                # full render delay, and only our exact staged text gets a key.
                pause = 0.35
                try:
                    try:
                        screen, value = self._composer(socket, pane)
                    except (_Unreadable, _Wider):
                        screen, value = self._tmux(socket, "capture-pane", "-p", "-J", "-t", pane), None
                    if is_workspace_trust(screen) or is_other_modal(screen):
                        allow_enters = False
                    elif CHIP in screen or (value is not None and value.rstrip() == expected):
                        extra_enters += 1
                        enter()
                        # A frame older than this Enter must not earn another.
                        pause = 0.7
                except (OSError, subprocess.TimeoutExpired):
                    allow_enters = False
                next_look = time.monotonic() + pause
            time.sleep(0.015)
        if not ack:
            if not self._claude_queued(session_id, window_proof["enter_wall"], window_proof["until_wall"]):
                raise Unproven(tr('bridge.queue.no_ack'))
            # "Queued" on screen: sent. When Claude takes it is up to Claude.
            ack = {"ack_source": "queue-operation"}
            with self._queued_lock:
                self._queued.append((session_id, delivery_id, digest, window_proof["enter_wall"]))
        acknowledged = time.monotonic()
        receipt.update(ack, phase="accepted", accepted=True, post_marker={})
        self._persist(receipts, receipt_name, receipt)
        # Acceptance is durable first: recovery reads it and never clears an
        # accepted prompt, so a failure below only leaves cleanup for later.
        try:
            self._tmux(socket, "select-pane", "-e", "-t", pane)
        except (OSError, subprocess.TimeoutExpired):
            return receipt, {}
        for name in (marker_name, payload_name):
            try:
                os.unlink(name, dir_fd=sessions)
            except OSError:
                pass
        finished = time.monotonic()
        return receipt, {"total": finished - started, "prepare": prepared - started,
                         "render": pasted - prepared, "ack": acknowledged - pasted,
                         "extra_enters": float(extra_enters)}
