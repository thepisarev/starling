"""Read bounded tool metadata written by the isolated async Claude hook."""
import hashlib
import json
import re
import time
from itertools import islice
from pathlib import Path

from .display import ACTIVITY_MAX_AGE
from .events import redact

TOOL = {"PreToolUse", "PostToolUse", "PostToolUseFailure"}
AGENT = {"SubagentStart", "SubagentStop"}
TASK = {"TaskCreated", "TaskCompleted"}
TASK_TOOLS = {"TaskCreate", "TaskUpdate", "TodoWrite"}
BACKGROUND_TOOLS = {"Agent", "Task"} | TASK_TOOLS
ACTION = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.+-]*(?: [A-Za-z0-9_][A-Za-z0-9_.+-]*)?")

STEP_SIGNS = {
    "command": "❯", "read": "≡", "edit": "✎", "write": "✎", "grep": "⌕", "glob": "⌕",
    "web_fetch": "⇢", "web_search": "⇢", "mcp": "◇", "skill": "◇",
}
FULL_PATH = re.compile(r"(?<![\w/*:])(?:~?/|\.{1,2}/)[^\s/\"'`<>]+(?:/[^\s\"'`<>]+)?")
QUOTED_PATH = re.compile(r"([\"'`])(?P<path>(?:~?/|[\w.-]+/)[^\"'`\r\n]+)\1")
RELATIVE_PATH = re.compile(r"(?<![\w/*.:])(?:[\w.-]+/)+[\w.-]+")
MCP_NAME = re.compile(r"mcp__[\w-]*")
EMOJI = re.compile(r"[\U0001f000-\U0001faff\u200d\u20e3\u231a-\u231b\u23e9-\u23fa"
                   r"\u25aa-\u25ab\u25b6\u25c0\u25fb-\u25fe\u2600-\u26ff\u2702\u2705"
                   r"\u2708-\u2712\u2714\u2716\u271d\u2721\u2728\u2733-\u2734\u2744\u2747"
                   r"\u274c\u274e\u2753-\u2757\u2763-\u2764\u2795-\u2797\u27a1\u27b0\u27bf"
                   r"\u2934-\u2935\u2b05-\u2b07\u2b1b-\u2b1c\u2b50\u2b55\ufe0e\ufe0f"
                   r"\U000e0020-\U000e007f]")


def mcp_server(name):
    return name.split("__", 2)[1] or "MCP"


def format_step(kind, value, token=""):
    value = redact(value.replace(token, "[REDACTED]") if token else value)
    value = MCP_NAME.sub(lambda match: mcp_server(match[0]), value)
    value = QUOTED_PATH.sub(lambda match: match[1] + Path(match["path"]).name + match[1], value)
    value = FULL_PATH.sub(lambda match: Path(match[0]).name, value)
    if kind == "command":
        value = RELATIVE_PATH.sub(lambda match: Path(match[0]).name, value)
    value = " ".join(EMOJI.sub("", value).splitlines()).strip()
    return f"{STEP_SIGNS.get(kind, '◇')} {value}" if value else ""


def describe_step(row, token=""):
    """Format the hook description or, for non-Bash tools, the tool name."""
    kind = row.get("kind")
    value = row.get("desc")
    name = row.get("tool_name", "")
    if name == "Bash":
        # Older hooks published descriptions as plain text and used '-' for no description.
        value = value if kind in {"plain", "command"} and value != "-" else None
        kind = "command"
    elif name.startswith("mcp__"):
        kind, value = "mcp", mcp_server(name)
    elif kind not in STEP_SIGNS or not value:
        kind, value = "plain", name
    elif kind == "read" and name == "WebFetch":
        kind = "web_fetch"
    label = format_step(kind, value or "", token)
    if row.get("hook_event_name") == "PostToolUseFailure" or row.get("result") == "err":
        return "✗" + label[1:]
    return label


def task_fields(record):
    fields = {}
    for field, limit in (("task_id", 256), ("task_subject", 120), ("task_active_form", 120)):
        value = record.get(field)
        if isinstance(value, str) and 0 < len(value) <= limit and value.splitlines() == [value]:
            fields[field] = value
    if record.get("task_status") in ("in_progress", "completed"):
        fields["task_status"] = record["task_status"]
    return fields


def read_events(directory: Path, session: str, generation: str, *, since=0, now=None):
    key = hashlib.sha256(session.encode()).hexdigest()[:16]
    now = time.time() if now is None else now
    floor = max(since, now - ACTIVITY_MAX_AGE)
    rows = []
    for path in islice(sorted(directory.glob(f"*-{key}-*.json"), reverse=True), 256):
        try:
            stamp = int(path.name.partition("-")[0]) / 1e9
            if stamp < floor:
                break
            with path.open("rb") as stream:
                raw = stream.read(16385)
            if len(raw) > 16384:
                continue
            record = json.loads(raw)
            if not isinstance(record, dict):
                continue
            if record.get("_kzc_id") != session or record.get("session_id") != generation:
                continue
            stamp = record.get("_created_at")
            if type(stamp) not in (float, int) or not floor <= stamp <= now:
                continue
            kind = record.get("hook_event_name")
            if kind not in TOOL | AGENT | TASK | {"PostToolBatch", "UserPromptSubmit"}:
                continue
            row = {k: record[k] for k in ("_kzc_id", "_created_at", "session_id", "hook_event_name")}
            for field in ("tool_name", "target", "tool_use_id", "agent_id", "agent_type", "task_id", "turn_id"):
                value = record.get(field)
                if isinstance(value, str) and 0 < len(value) <= 256:
                    row[field] = value
            desc = record.get("desc")
            if (isinstance(desc, str) and 0 < len(desc) <= 100 and desc.splitlines() == [desc]
                    and isinstance(record.get("kind"), str)):
                row.update(kind=record["kind"], desc=desc)
            if (kind in TOOL and "tool_name" not in row or kind in AGENT and "agent_id" not in row
                    or kind in TASK and "task_id" not in row
                    or kind in TASK | {"PostToolBatch"} and "target" not in row):
                continue
            if record.get("result") in ("ok", "err"):
                row["result"] = record["result"]
            if kind in TOOL and row.get("tool_name") == "Bash":
                action = record.get("tool_action")
                if isinstance(action, str) and len(action) <= 40 and ACTION.fullmatch(action):
                    row["tool_action"] = action
            if kind in TOOL and row.get("tool_name") in TASK_TOOLS:
                row.update(task_fields(record))
                if row["tool_name"] == "TodoWrite" and isinstance(record.get("tasks"), list):
                    row["tasks"] = [task_fields(task) for task in record["tasks"][:64] if isinstance(task, dict)]
            if type(record.get("duration_ms")) is int and 0 <= record["duration_ms"] <= 2**40:
                row["duration_ms"] = record["duration_ms"]
            rows.append(row)
        except (OSError, ValueError, TypeError, RecursionError, OverflowError):
            continue
    rows.reverse()
    return rows
