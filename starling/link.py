"""The bridge side of the session link (link-mod/hooks/register.ts).

The mod runs inside Claude Code. It puts our exact text in the prompt box or
says why it did not, and takes the text back when nobody submitted it. So this
side never reads the screen: every request ends in a fact.

The submit key is bound in the Chat context only (keybindings.json). Unlike
Enter it does nothing in a permission dialog, a question or a menu.
"""

from __future__ import annotations

import json
import os
import re
import stat
import time
from pathlib import Path
from typing import Any

SUBMIT_KEYS = ("C-x", "C-f")
STALE_SECONDS = 45.0
ANSWER_SECONDS = 6.0
CONTROL_SECONDS = 20.0
COMPACT_SECONDS = 600.0
# "queued" is not final: Claude Code holds the text and `submitted` follows.
FINAL = {"submitted", "withdrawn", "mixed", "refused", "failed", "unknown", "lost", "done"}


class LinkLost(Exception):
    """The request was handed over and its result is unknown."""


class Link:
    """One session's link directory while its mod is alive."""

    def __init__(self, directory: Path, state: dict[str, Any]):
        self.directory = directory
        self.state = state
        self.conversation = str(state.get("conversation") or "")

    @classmethod
    def open(cls, state_root: Path, session_id: str) -> Link | None:
        if not re.fullmatch(r"s-[A-Za-z0-9._-]+", session_id):
            return None
        directory = state_root / "link" / session_id
        try:
            info = os.lstat(directory)
            if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid():
                return None
            state = json.loads((directory / "state.json").read_text(encoding="utf-8"))
            if state.get("v") != 1 or time.time() - state["at"] / 1000 > STALE_SECONDS:
                return None
            if os.stat(f"/proc/{int(state['pid'])}").st_uid != os.geteuid():
                return None
        except (OSError, ValueError, KeyError, TypeError, AttributeError):
            return None
        return cls(directory, state)

    @property
    def busy(self) -> bool:
        return self.state.get("status") != "idle"

    def can(self, operation: str) -> bool:
        """An open session may still run an earlier mod."""
        return operation in (self.state.get("can") or ())

    @property
    def running(self) -> bool:
        return bool(self.state["running"]) if "running" in self.state else self.busy

    @property
    def own_menu(self) -> bool:
        """A menu the person opened, not something Claude is asking."""
        return (self.state.get("status") == "waiting" and self.state.get("waitingFor") == "dialog open"
                and self.state.get("opener") == "person")

    def runs_under(self, ancestor: int) -> bool:
        """Is this Claude Code the given process or started by it?"""
        pid = int(self.state["pid"])
        for _ in range(16):
            if pid == ancestor:
                return True
            try:
                stat_line = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
                pid = int(stat_line.rsplit(")", 1)[1].split()[1])
            except (OSError, ValueError, IndexError):
                return False
            if pid <= 1:
                return False
        return False

    def result(self, request_id: str) -> dict[str, Any]:
        try:
            value = json.loads((self.directory / "out" / f"{request_id}.json").read_text(encoding="utf-8"))
            return value if isinstance(value, dict) else {}
        except (OSError, ValueError):
            return {}

    def request(self, request_id: str, op: str, *, patience: float = ANSWER_SECONDS, **fields: Any) -> dict[str, Any]:
        """Hand over one request and return the mod's first answer.

        No answer: take the request back. The rename succeeds only while the mod
        has not claimed it, so afterwards nothing can happen under this id.
        """
        name = f"{request_id}.json"
        for folder in ("out", "claimed"):
            (self.directory / folder / name).unlink(missing_ok=True)
        body = json.dumps({"id": request_id, "op": op, "conversation": self.conversation,
                           "expires": int((time.time() + patience) * 1000), **fields}, ensure_ascii=False)
        temporary = self.directory / f".{name}.new"
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_CLOEXEC, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            stream.write(body)
        os.replace(temporary, self.directory / "in" / name)
        self._ring()
        answer = self._wait(request_id, patience, lambda row: bool(row))
        if answer:
            return answer
        try:
            os.rename(self.directory / "in" / name, temporary)
            temporary.unlink(missing_ok=True)
        except FileNotFoundError:
            answer = self._wait(request_id, 2.0, lambda row: bool(row))
            if not answer:
                raise LinkLost("no answer after the claim") from None
            return answer
        return {"id": request_id, "phase": "refused", "reason": "silent"}

    def finish(self, request_id: str, patience: float) -> dict[str, Any]:
        """The final answer; an empty one when the mod stopped answering."""
        row = self._wait(request_id, patience, lambda item: item.get("phase") in FINAL)
        return row if row.get("phase") in FINAL else {}

    def forget(self, request_id: str) -> None:
        (self.directory / "out" / f"{request_id}.json").unlink(missing_ok=True)

    def _wait(self, request_id: str, patience: float, ready: Any) -> dict[str, Any]:
        deadline = time.monotonic() + patience
        while True:
            row = self.result(request_id)
            if ready(row) or time.monotonic() >= deadline:
                return row
            time.sleep(0.02)

    def _ring(self) -> None:
        try:
            descriptor = os.open(self.directory / "bell", os.O_WRONLY | os.O_NONBLOCK | os.O_CLOEXEC)
        except OSError:
            return  # the mod also looks every five seconds
        try:
            os.write(descriptor, b"x\n")
        except OSError:
            pass
        finally:
            os.close(descriptor)
