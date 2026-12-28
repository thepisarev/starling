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

from .delivery import LATE_ACK_SECONDS, QUEUED_REASON
from .history import encoded_project_dir
from .i18n import tr
from .link import FINAL, SUBMIT_KEYS, Link, LinkLost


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
# The mod settles a text in a few seconds, and so do the hooks around a prompt.
ENTERED_SECONDS = 60.0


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


def linked_text(text: str) -> str:
    """What the prompt box submits: one kind of line end, no outer blank space."""
    return text.replace("\r\n", "\n").replace("\r", "\n").strip()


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

    def _receipt(self, session_id: str, delivery_id: str) -> dict:
        opened = []
        try:
            opened.append(self._pin(self.state_dir))
            for name in ("deliveries", session_id):
                opened.append(self._pin(name, dir_fd=opened[-1]))
            fd = os.open(delivery_id + ".json", os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                         dir_fd=opened[-1])
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(fd)
                if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                        or info.st_nlink != 1 or info.st_size > 1_048_576):
                    return {}
                data = json.load(stream)
                return data if isinstance(data, dict) else {}
        except (FileNotFoundError, ValueError):
            return {}
        finally:
            for fd in reversed(opened):
                os.close(fd)

    def _session_uuid(self, session_id: str) -> str:
        try:
            info = json.loads((self.state_dir / f"{session_id}.json").read_text())
            value = info.get("claude_session_id")
            return value if isinstance(value, str) and SESSION_SAFE.fullmatch(value) else ""
        except (OSError, ValueError, AttributeError):
            return ""

    def _send_linked(self, link: Link, hook: Any, session_id: str, text: str, payload: bytes,
                     delivery_id: str, socket: Path, receipts: int, receipt_name: str,
                     started: float) -> tuple[dict, dict]:
        """The mod inside Claude Code holds the text; this side only presses the key.

        The receipt and the prompt journal are the same as for a paste, so a
        crash at any point is settled by the existing recovery.
        """
        linked = linked_text(text)
        try:
            rows = self._tmux(socket, "list-panes", "-s", "-t", "main",
                              "-F", "#{pane_id} #{pane_pid} #{pane_input_off}").splitlines()
        except (OSError, subprocess.TimeoutExpired) as error:
            raise NotSent(tr('transport.tmux_unavailable', error=error)) from None
        # The key goes to the pane Claude Code runs in, whichever is active.
        panes = [row.split()[0] for row in rows if re.fullmatch(r"%[0-9]+ [0-9]+ 0", row.strip())
                 and link.runs_under(int(row.split()[1]))]
        if len(panes) != 1:
            raise NotSent(tr('transport.pane_changed'))
        pane = panes[0]
        try:
            digest = hook.prompt_digest(linked)
            with hook.prompt_journal(session_id) as (_, rows):
                base = rows[-1]["seq"] if rows else 0
        except Exception:
            raise NotSent(tr('transport.journal_unavailable')) from None
        wall, mono = time.time(), time.monotonic_ns()
        window = dict(paste_wall=wall, paste_mono=mono, enter_wall=wall, enter_mono=mono,
                      until_wall=wall + ACCEPT_NS / 1e9, until_mono=mono + ACCEPT_NS,
                      conversation=link.conversation)
        receipt = {"session_id": session_id, "delivery_id": delivery_id, "transport": "link",
                   "payload_sha256": hashlib.sha256(payload).hexdigest(), "phase": "pasting",
                   # A person's own Enter may beat our key, so the attempt starts here.
                   "accepted": False, "enter_attempted": True, "pre_marker": {}, "post_marker": None,
                   "prompt_base": base, "prompt_sha256": digest, "claude_session_id": link.conversation,
                   "prompt_window": window}

        def refuse(answer: dict) -> NotSent:
            """The mod proved that nothing entered: the delivery is unstarted again."""
            os.unlink(receipt_name, dir_fd=receipts)
            os.fsync(receipts)
            link.forget(delivery_id)
            reason = str(answer.get("reason") or answer.get("phase"))
            return NotSent({
                "draft": tr('transport.input_not_empty'), "dialog": tr('transport.input_unavailable'),
                "conversation": tr('bridge.queue.session_changed'),
            }.get(reason) or tr('transport.link_refused', reason=reason))

        try:
            self._persist(receipts, receipt_name, receipt)
        except OSError as error:
            raise NotSent(tr('transport.records_unwritable', error=error)) from None
        try:
            answer = link.request(delivery_id, "send", text=linked)
        except (LinkLost, OSError):
            raise Unproven(QUEUED_REASON) from None  # outcome() settles it
        if answer["phase"] in {"refused", "withdrawn", "lost"}:
            raise refuse(answer)
        if answer["phase"] in {"mixed", "failed", "unknown"}:
            raise Unproven(tr('transport.link_mixed'))
        if answer.get("conversation", link.conversation) != link.conversation:
            raise Unproven(QUEUED_REASON)  # no key: the mod takes the text back
        filled = time.monotonic()
        self.before_enter()
        if answer["phase"] == "filled":
            try:
                self._tmux(socket, "send-keys", "-t", pane, *SUBMIT_KEYS)
            except (OSError, subprocess.TimeoutExpired):
                # The key may be lost; the mod takes the text back and says so.
                pass
        pressed = time.monotonic_ns()
        window = {**window, "enter_mono": pressed, "until_mono": pressed + ACCEPT_NS}
        ack: dict = {}
        submitted_at = None
        while time.monotonic_ns() < window["until_mono"]:
            answer = link.result(delivery_id)
            try:
                ack = hook.claim_prompt(session_id, delivery_id, base, link.conversation, digest, window)
            except Exception:
                ack = {}
            if ack.get("ack_source") == "UserPromptSubmit" and type(ack.get("ack_seq")) is int:
                break
            ack = {}
            if answer.get("phase") in {"withdrawn", "refused", "lost"}:
                raise refuse(answer)
            if answer.get("phase") == "submitted":
                submitted_at = submitted_at or time.monotonic()
                if time.monotonic() - submitted_at > 2:
                    break
            elif answer.get("phase") == "queued" or answer.get("phase") in FINAL:
                break
            time.sleep(0.02)
        if not ack:
            if answer.get("phase") in {"mixed", "failed", "unknown"}:
                raise Unproven(tr('transport.link_mixed'))
            # Claude Code holds the prompt, or the mod is late: outcome() settles it.
            raise Unproven(QUEUED_REASON)
        receipt.update(ack, phase="accepted", accepted=True, post_marker={})
        self._persist(receipts, receipt_name, receipt)
        link.forget(delivery_id)
        finished = time.monotonic()
        return receipt, {"total": finished - started, "prepare": filled - started, "render": 0.0,
                         "ack": finished - filled, "extra_enters": 0.0}

    def link(self, session_id: str) -> Link | None:
        return Link.open(self.state_root, session_id)

    def link_result(self, session_id: str, delivery_id: str) -> dict[str, Any]:
        """What the mod last said about this request."""
        if not SESSION_ID.fullmatch(session_id) or not DELIVERY_ID.fullmatch(delivery_id):
            return {}
        return Link(self.state_root / "link" / session_id, {}).result(delivery_id)

    def forget_link_result(self, session_id: str, delivery_id: str) -> None:
        if SESSION_ID.fullmatch(session_id) and DELIVERY_ID.fullmatch(delivery_id):
            Link(self.state_root / "link" / session_id, {}).forget(delivery_id)

    def withdrawn(self, session_id: str, delivery_id: str) -> bool:
        """Did the mod take this unsettled text back after all?"""
        return self.link_result(session_id, delivery_id).get("phase") in {"withdrawn", "refused"}

    def _process_gone(self, session_id: str) -> bool:
        """The Claude Code that held this link has ended, with its box and its queue."""
        try:
            pid = int(json.loads((self.state_root / "link" / session_id / "state.json").read_text())["pid"])
            return not Path(f"/proc/{pid}").exists()
        except (OSError, ValueError, KeyError, TypeError):
            return False

    def outcome(self, session_id: str, delivery_id: str, text: str, since: float) -> str:
        """What became of an unsettled text, from every fact there is.

        delivered | unsent | waiting | lost (only the owner can tell) | "" (a paste
        without the mod: the caller keeps its own window). A clock starts another
        look; it never decides while a fact may still come.
        """
        try:
            if self.adopt_late(session_id, delivery_id, text, since) is not None:
                return "delivered"
        except Unproven:
            return "waiting"
        receipt = self._receipt(session_id, delivery_id)
        if receipt.get("transport") != "link":
            return ""
        row = self.link_result(session_id, delivery_id)
        phase = row.get("phase")
        if phase in {"withdrawn", "refused", "lost"}:
            return "unsent"  # the prompt journal was asked first
        if phase == "submitted":
            if row.get("conversation") not in (None, receipt.get("claude_session_id")):
                return "lost"
            # Another hook may still refuse the prompt; then the phase changes.
            return "delivered" if time.time() - float(row.get("at") or 0) / 1000 > ENTERED_SECONDS else "waiting"
        if phase in {"mixed", "failed", "unknown"}:
            return "lost"
        if self._process_gone(session_id):
            return "unsent"
        if phase == "queued" or time.time() < since + ENTERED_SECONDS:
            return "waiting"
        return "lost"

    def adopt_late(self, session_id: str, delivery_id: str, text: str, since: float) -> int | None:
        """Replay only this attempt. A matching manual prompt is not a receipt."""
        if not SESSION_ID.fullmatch(session_id) or not DELIVERY_ID.fullmatch(delivery_id):
            return None
        receipt = self._receipt(session_id, delivery_id)
        if (receipt.get("session_id") != session_id or receipt.get("delivery_id") != delivery_id
                or receipt.get("payload_sha256") != hashlib.sha256(text.encode()).hexdigest()
                or receipt.get("adopted") or receipt.get("enter_attempted") is False):
            return None
        base = receipt.get("prompt_base")
        if type(base) is not int or base < 0:
            return None
        seq = receipt.get("ack_seq")
        if (receipt.get("accepted") is True and receipt.get("phase") == "accepted"
                and receipt.get("ack_source") == "UserPromptSubmit"
                and type(seq) is int and seq > base):
            # The bounded journal can already have rotated past this proof.
            return seq
        phase = self.link_result(session_id, delivery_id).get("phase") if receipt.get("transport") == "link" else ""
        # The mod itself saw the text enter, or still sees it in Claude Code's
        # queue: a turn may last for hours, and no clock overrules that.
        late = float("inf") if phase in {"queued", "submitted", "lost"} else LATE_ACK_SECONDS
        if phase in {"withdrawn", "refused"}:
            # The mod took this text back: the same words in the journal are
            # the person's own, not a receipt for it.
            return None
        window = receipt.get("prompt_window")
        if (not isinstance(window, dict) or receipt.get("phase") not in ("pasting", "accepted")
                or type(window.get("enter_mono")) is not int
                or type(window.get("enter_wall")) not in (float, int)):
            return None
        hook = self.hook()
        digest = hook.prompt_digest(linked_text(text) if receipt.get("transport") == "link"
                                    else text.replace("\r", "\n"))
        if digest != receipt.get("prompt_sha256"):
            return None
        start, wall = window["enter_mono"], window["enter_wall"]
        if not hook.prompt_in_window({"monotonic_ns": start}, window):
            return None
        expected = receipt.get("claude_session_id")
        # starling send writes both lower bounds together in enter-window and has
        # no separate enter_attempted flag. Its receipt and hook journal are
        # already scoped to the same original starling session, even after /resume.
        shell_without_uuid = (expected == "" and "enter_attempted" not in receipt
                              and window["paste_mono"] == start)
        with hook.prompt_journal(session_id) as (directory, rows):
            for row in rows:
                observed = row.get("monotonic_ns")
                if (row["seq"] <= base or row.get("claimed_by") not in (None, delivery_id)
                        or digest not in (row["prompt_sha256"], row.get("content_sha256"))
                        or type(observed) is not int or not 0 < start <= observed
                        or observed - start > late * 1_000_000_000
                        or not wall <= float(row.get("time") or 0) <= wall + late):
                    continue
                # An already claimed row is durable proof even if the process
                # crashed before committing its receipt. Never infer an old
                # paste's generation from the session at recovery time.
                if not row.get("claimed_by"):
                    observed_id = row["claude_session_id"]
                    if not observed_id or (observed_id != expected and not shell_without_uuid):
                        continue
                    row["claimed_by"] = delivery_id
                    hook.save_prompt_journal(directory, rows)
                else:
                    os.fsync(directory)
                return row["seq"]
        if (receipt.get("transport") != "link" and receipt.get("queue_hint")
                and time.time() <= since + LATE_ACK_SECONDS):
            raise Unproven(QUEUED_REASON)
        return None

    def _claude_queued(self, session_id: str, since: float, until: float, digest: str) -> bool:
        """A correlated enqueue can delay a decision card, never prove submission."""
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
            content = record.get("content")
            if (record.get("type") != "queue-operation" or record.get("operation") != "enqueue"
                    or record.get("sessionId", claude_id) != claude_id or not since - .001 <= wall <= until
                    or not isinstance(content, str)):
                continue
            hook = self.hook()
            wrapper = getattr(hook, "PROMPT_WRAPPER", None)
            wrapped = wrapper.fullmatch(content) if wrapper else None
            if hook.prompt_digest(content) == digest or (wrapped and hook.prompt_digest(wrapped.group(2)) == digest):
                return True
        return False

    # -- the delivery -----------------------------------------------------

    def send(self, session_id: str, text: str, delivery_id: str, *,
             conversation: str = "") -> tuple[dict, dict]:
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
                                     sessions, opened, marker_name, receipt_name, started, conversation)
        finally:
            for descriptor in reversed(opened):
                os.close(descriptor)

    def _send_locked(self, hook: Any, session_id: str, text: str, payload: bytes, delivery_id: str,
                     socket: Path, sessions: int, opened: list[int], marker_name: str,
                     receipt_name: str, started: float,
                     conversation: str = "") -> tuple[dict, dict]:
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
                                "#{pane_id} #{window_id} #{pane_input_off} #{@kzc_control_operation}").split()
        except (OSError, subprocess.TimeoutExpired) as error:
            raise NotSent(tr('transport.tmux_unavailable', error=error)) from None
        if len(fields) != 3 or fields[2] != "0":
            # A control command owns the pane, or input was left disabled.
            raise Fallback("pane is owned by another operation")
        pane, window = fields[:2]
        if not re.fullmatch(r"%[0-9]+", pane) or not re.fullmatch(r"@[0-9]+", window):
            raise NotSent(tr('transport.pane_unknown'))
        link = Link.open(self.state_root, session_id)
        if link is not None:
            # The mod compares this link's conversation once more as it takes the text.
            if conversation and link.conversation != conversation:
                raise NotSent(tr('bridge.queue.session_changed'))
            return self._send_linked(link, hook, session_id, text, payload, delivery_id,
                                     socket, receipts, receipt_name, started)
        try:
            self._require_empty(socket, pane)
        except (OSError, subprocess.TimeoutExpired) as error:
            raise NotSent(tr('transport.tmux_unavailable', error=error)) from None
        try:
            digest = hook.prompt_digest(text.replace("\r", "\n"))
            with hook.prompt_journal(session_id) as (_, rows):
                base = rows[-1]["seq"] if rows else 0
                previous_uuid = rows[-1]["claude_session_id"] if rows else ""
            claude_id = self._session_uuid(session_id) or previous_uuid
        except Exception:
            raise NotSent(tr('transport.journal_unavailable')) from None
        payload_name = ".send." + secrets.token_hex(8)
        buffer = f"kzc-{session_id}-{os.getpid()}-{secrets.token_hex(4)}"
        marker = {"session_id": session_id, "operation": buffer,
                  "payload": str(self.state_dir / payload_name), "delivery_id": delivery_id,
                  "pane_id": pane, "pasting": False, "chip_owned": False}
        receipt = {"session_id": session_id, "delivery_id": delivery_id,
                   "payload_sha256": hashlib.sha256(payload).hexdigest(), "phase": "pasting",
                   "accepted": False, "enter_attempted": False, "pre_marker": {}, "post_marker": None, "prompt_base": base,
                   "prompt_sha256": digest, "claude_session_id": claude_id}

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
                "display-message -p KZC_PANE_CHANGED")
        except (OSError, subprocess.TimeoutExpired) as error:
            raise Unproven(tr('transport.paste_incomplete', error=error)) from None
        if result.strip() == "KZC_PANE_CHANGED":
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
            # Open both lower bounds just before Enter, as in starling.
            wall, mono = time.time(), time.monotonic_ns()
            window_proof = dict(paste_wall=wall, paste_mono=mono, enter_wall=wall, enter_mono=mono,
                                until_wall=wall + ACCEPT_NS / 1e9, until_mono=mono + ACCEPT_NS)
            receipt.update(prompt_window=window_proof, enter_attempted=True)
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
                    ack = hook.claim_prompt(session_id, delivery_id, base, receipt["claude_session_id"], digest, window_proof)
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
            # A first prompt may create the session metadata during Enter.
            if not receipt["claude_session_id"] and (started_uuid := self._session_uuid(session_id)):
                receipt["claude_session_id"] = started_uuid
                self._persist(receipts, receipt_name, receipt)
            if self._claude_queued(session_id, window_proof["enter_wall"], window_proof["until_wall"], digest):
                receipt["queue_hint"] = True
                self._persist(receipts, receipt_name, receipt)
                raise Unproven(QUEUED_REASON)
            raise Unproven(tr('bridge.queue.no_ack'))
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
