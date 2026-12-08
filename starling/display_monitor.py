"""Watch versioned transcript turns for a change to Claude's display hook."""
from collections import deque
from dataclasses import dataclass, field
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory

from .display import DISPLAY_GRACE, stopped_display

VERIFIED_VERSION = "2.1.337"
MISSING_TURNS = 3
VERSION = re.compile(r"[0-9]+(?:\.[0-9]+){1,3}(?:[-+][a-zA-Z0-9.+-]+)?")


@dataclass
class SessionDisplay:
    generation: str
    version: str = ""
    changed_version: bool = False
    # One additional entry lets us evaluate three closed turns while Claude
    # is already busy with the next one.
    turns: dict[int, float] = field(default_factory=dict)
    parsed: deque = field(default_factory=lambda: deque(maxlen=MISSING_TURNS + 1))

    tool_turns: dict = field(default_factory=dict)
    parsed_tools: deque = field(default_factory=lambda: deque(maxlen=MISSING_TURNS + 1))

    def missing_tools(self, now: float, busy: bool) -> int:
        consecutive = 0
        for prompt, (tool_id, observed) in self.tool_turns.items():
            if prompt in self.parsed_tools:
                consecutive = 0
            elif now - observed >= DISPLAY_GRACE * 2 and (
                    not busy or prompt != next(reversed(self.tool_turns))):
                consecutive += 1
            else:
                break
        return min(consecutive, MISSING_TURNS)

    def missing(self, now: float, busy: bool) -> int:
        consecutive = 0
        for index, (prompt, observed) in enumerate(self.turns.items()):
            if prompt in self.parsed:
                consecutive = 0
            elif now - observed >= DISPLAY_GRACE * 2 and (not busy or index < len(self.turns) - 1):
                consecutive += 1
            else:
                # Stops may still be within the consumer's grace interval.
                break
        return min(consecutive, MISSING_TURNS)


def _version_key(version: str) -> tuple[int, ...]:
    numbers = re.match(r"[0-9]+(?:\.[0-9]+)*", version)
    return tuple(int(part) for part in numbers.group(0).split(".")) if numbers else ()


class DisplayMonitor:
    def __init__(self):
        self.sessions: dict[str, SessionDisplay] = {}
        # Set once any session delivered a parsed display frame: proof that
        # the display hook is installed, so silence later means a change.
        self.seen_frames = False

    def _session(self, session: str, generation: str) -> SessionDisplay:
        current = self.sessions.get(session)
        if current is None or current.generation != generation:
            current = self.sessions[session] = SessionDisplay(generation)
        return current

    def transcript_turn(self, session, generation, version, prompt_end, now):
        if not isinstance(version, str) or len(version) > 64 or not VERSION.fullmatch(version):
            return
        current = self._session(session, generation)
        if current.version != version:
            # Only a Claude Code newer than the verified one is an "update";
            # sessions still running an older binary keep their old hooks.
            current.changed_version = _version_key(version) > _version_key(VERIFIED_VERSION)
            current.turns.clear()
            current.tool_turns.clear()
            current.parsed_tools.clear()
            if current.version:
                current.parsed.clear()
            current.version = version
        if type(prompt_end) is int and prompt_end > 0:
            current.turns[prompt_end] = now
            if len(current.turns) > MISSING_TURNS + 1:
                del current.turns[next(iter(current.turns))]

    def transcript_tool(self, session, generation, version, prompt, tool_id, now):
        self.transcript_turn(session, generation, version, None, now)
        current = self.sessions.get(session)
        if current and current.version == version and prompt not in current.parsed_tools:
            current.tool_turns[prompt] = (tool_id, now)
            if len(current.tool_turns) > MISSING_TURNS + 1:
                del current.tool_turns[next(iter(current.tool_turns))]

    def parsed_turn(self, session, generation, prompt_end):
        if type(prompt_end) is int and prompt_end > 0:
            current = self._session(session, generation)
            self.seen_frames = True
            if prompt_end not in current.parsed:
                current.parsed.append(prompt_end)

    def live_sessions(self, owners):
        for session, current in list(self.sessions.items()):
            claude = (owners.get(session) or {}).get("claude") or {}
            if claude.get("sessionId") != current.generation:
                del self.sessions[session]
            elif current.version:
                yield session, current, claude.get("status") == "busy"


def parser_self_check() -> bool:
    """Exercise the actual spool parser with one private known-format frame."""
    try:
        with TemporaryDirectory() as tmp:
            directory = Path(tmp)
            key = hashlib.sha256(b"probe").hexdigest()[:16]
            frame = directory / f"1-{key}-probe.json"
            frame.write_text(json.dumps({
                "_created_at": 1, "_starling_id": "probe", "session_id": "generation",
                "hook_event_name": "MessageDisplay", "turn_id": "turn",
                "index": 0, "final": True, "delta": "ok", "message_id": "message",
            }))
            records, _ = stopped_display(directory, "probe", "generation", "turn", 2, 0)
            return len(records) == 1 and records[0][2] == "ok"
    except (OSError, KeyError, ValueError, TypeError):
        return False
