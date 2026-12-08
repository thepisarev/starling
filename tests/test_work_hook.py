import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from starling.work_events import describe_step, read_events
from bridge_paths import bridge_script

HOOK = bridge_script("libexec/starling-display-hook")


def test_work_hook_is_silent_and_publishes_only_bounded_metadata(tmp_path):
    directory = tmp_path / "activity-tools"
    env = dict(os.environ, STARLING_HOOK_TESTING="1", STARLING_TELEGRAM_DATA_DIR=str(tmp_path))
    def invoke(payload):
        result = subprocess.run([sys.executable, "-S", "-I", str(HOOK), "--work"], env=env,
                                input=payload, text=True, capture_output=True)
        assert (result.returncode, result.stdout, result.stderr) == (0, "", "")

    event = {"session_id": "generation", "turn_id": "turn", "hook_event_name": "PostToolUse",
             "tool_name": "Bash", "tool_use_id": "step", "tool_input": {
                 "command": "x" * 130 + "\nprivate", "content": "private"},
             "tool_response": {"stdout": "private", "exitCode": 1}, "duration_ms": 22}
    invoke(json.dumps(event))
    assert not directory.exists()
    (tmp_path / "enabled").touch()
    for raw in ("{", "[]", "null", "{}", json.dumps(dict(event, hook_event_name="FutureEvent")),
                json.dumps(dict(event, session_id=None)), json.dumps(dict(event, tool_name=None)),
                json.dumps(dict(event, hook_event_name="SubagentStop"))):
        invoke(raw)
    assert not directory.exists()
    invoke(json.dumps(event))
    [path] = directory.iterdir()
    assert path.stat().st_mode & 0o777 == 0o600
    assert "private" not in path.read_text()
    [row] = read_events(directory, "s-test", "generation")
    assert row["kind"] == "command" and "x" not in row["desc"]  # raw command never shown
    assert "target" not in row
    assert row["result"] == "err" and row["duration_ms"] == 22
    assert read_events(directory, "s-test", "other") == []
    assert read_events(directory, "s-test", "generation", now=time.time()+1801) == []
    assert read_events(directory, "s-test", "generation", since=time.time()+2) == []


def test_version_watch_counts_only_turns_with_tools():
    from starling.display_monitor import DisplayMonitor
    monitor = DisplayMonitor()
    monitor.transcript_turn("s", "gen", "2.2.0", 1, 100)
    current = monitor.sessions["s"]
    assert current.missing_tools(110, False) == 0
    for idx in range(2, 5):
        monitor.transcript_tool("s", "gen", "2.2.0", idx, str(idx), 100)
    assert current.missing_tools(110, True) == 2
    assert current.missing_tools(110, False) == 3
    current.parsed_tools.append(3)
    assert current.missing_tools(110, False) == 1


def test_transcript_reports_tool_only_turns_without_delivering_any_text(tmp_path):
    from starling.transcript import read_assistant_records
    path = tmp_path / "generation.jsonl"
    prompt = json.dumps({"type": "user", "message": {"content": "go"}}) + "\n"
    row = {"type": "assistant", "version": "2.2.0", "sessionId": "gen",
           "timestamp": "2026-01-01T00:00:00Z", "message": {"content": [
               {"type": "tool_use", "id": "tool1", "name": "Read"}]}}
    path.write_text(prompt + json.dumps(row) + "\n")
    result = read_assistant_records(path, 0, {}, pending_tools={})
    assert result.records == ()
    [(offset, tool, version, ts, generation)] = result.tool_turns
    assert (offset, tool, version, generation) == (len(prompt), "tool1", "2.2.0", "gen")
    assert ts > 0


def test_batch_and_task_metadata_ignore_descriptions_output_and_broken_batches(tmp_path):
    env = dict(os.environ, STARLING_HOOK_TESTING="1", STARLING_TELEGRAM_DATA_DIR=str(tmp_path))
    (tmp_path / "enabled").touch()
    def publish(kind, **kwargs):
        result = subprocess.run([sys.executable, "-S", "-I", str(HOOK), "--work"], env=env,
                                input=json.dumps(dict(hook_event_name=kind, session_id="gen", **kwargs)),
                                text=True, capture_output=True)
        assert (result.returncode, result.stdout, result.stderr) == (0, "", "")
    for value in (None, {}, [], [""], [{"tool_response": "output"}]):
        publish("PostToolBatch", tool_calls=value)
    publish("PostToolBatch")
    publish("TaskCompleted", task_id="1")
    assert not (tmp_path / "activity-tools").exists()
    publish("PostToolBatch", tool_calls=[
        {"tool_name": "Read", "tool_response": "sensitive output"},
        {"tool_name": "Bash", "tool_input": {"command": "sensitive input"}}])
    publish("TaskCreated", task_id="1", task_subject="first line\nsensitive",
            task_description="sensitive description")
    rows = read_events(tmp_path / "activity-tools", "s-test", "gen")
    assert [row["target"] for row in rows] == ["Read, Bash", "first line"]
    publish("UserPromptSubmit", prompt="sensitive")
    assert read_events(tmp_path / "activity-tools", "s-test", "gen")[-1]["hook_event_name"] == "UserPromptSubmit"
    for path in (tmp_path / "activity-tools").iterdir():
        assert "sensitive" not in path.read_text()

@pytest.mark.parametrize("name,args,ru,en", [
    ("Bash", {"command": "raw", "description": "Run tests\nnext"}, "❯ Run tests", "❯ Run tests"),
    ("Bash", {"command": "make all\nmake test"}, "❯ команда", "❯ command"),
    ("Bash", {"command": "make test", "description": "make test"}, "❯ команда", "❯ command"),
    ("Bash", {"description": "⚙️ Check /a/b/x.py via mcp__server__test"},
     "❯ Check x.py via server", "❯ Check x.py via server"),
    ("Bash", {"description": "Check starling/drafts.py, '/a b/c.py' and `/d e/f.py`"},
     "❯ Check drafts.py, 'c.py' and `f.py`", "❯ Check drafts.py, 'c.py' and `f.py`"),
    ("mcp__docs-search__query", {}, "◇ docs-search", "◇ docs-search"),
    ("mcp__", {}, "◇ MCP", "◇ MCP"),
    ("Read", {"file_path": "/a/b/x.py"}, "≡ x.py", "≡ x.py"),
    ("Edit", {"file_path": "/a/b/x.py"}, "✎ x.py", "✎ x.py"),
    ("Write", {"file_path": "/a/b/x.py"}, "✎ x.py", "✎ x.py"),
    ("NotebookEdit", {"notebook_path": "/nb/x.ipynb"}, "✎ x.ipynb", "✎ x.ipynb"),
    ("Grep", {"pattern": "a.*b"}, "⌕ a.*b", "⌕ a.*b"),
    ("Grep", {"pattern": "a  b"}, "⌕ a  b", "⌕ a  b"),
    ("Glob", {"pattern": "**/*.py"}, "⌕ **/*.py", "⌕ **/*.py"),
    ("WebSearch", {"query": "abc"}, "⇢ abc", "⇢ abc"),
    ("WebFetch", {"url": "https://example.com:8443/a?b=c"},
     "⇢ example.com", "⇢ example.com"),
    ("WebFetch", {"url": "http://[broken"}, "◇ WebFetch", "◇ WebFetch"),
    ("Skill", {"skill": "review"}, "◇ review", "◇ review"),
    ("FutureTool", {"description": "raw"}, "◇ FutureTool", "◇ FutureTool"),
    ("Bash", {}, "❯ команда", "❯ command"),
    ("Read", {"file_path": None}, "◇ Read", "◇ Read"),
    ("Edit", "invalid", "◇ Edit", "◇ Edit"),
])
def test_work_description(tmp_path, monkeypatch, name, args, ru, en):
    (tmp_path / "enabled").touch()
    env = dict(os.environ, STARLING_HOOK_TESTING="1", STARLING_TELEGRAM_DATA_DIR=str(tmp_path))
    event = dict(hook_event_name="PreToolUse", session_id="generation", tool_name=name, tool_input=args)
    proc = subprocess.run([sys.executable, "-S", "-I", str(HOOK), "--work"],
                          input=json.dumps(event), text=True, capture_output=True, env=env)
    assert (proc.returncode, proc.stdout, proc.stderr) == (0, "", "")
    [row] = read_events(tmp_path / "activity-tools", "s-test", "generation")
    for language, label in [("ru", ru), ("en", en)]:
        monkeypatch.setenv("BOT_LANG", language)
        assert describe_step(row) == label


def test_description_redacts_and_ignores_legacy_targets():
    row = dict(tool_name="Bash", kind="plain", desc="abc token=abc123")
    assert "abc123" not in describe_step(row)
    assert "abc" not in describe_step(dict(row, desc="abc"), token="abc")
    assert "private" not in describe_step(dict(tool_name="Bash", target="private command"))
    assert describe_step(dict(tool_name="Grep", kind="future", desc="private")) == "◇ Grep"
