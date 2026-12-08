import json
import os
from pathlib import Path
import subprocess
import sys
import time

import pytest

from starling.work_events import describe_step, read_events
from bridge_paths import bridge_script

HOOK = bridge_script("libexec/kzc-display-hook")


@pytest.fixture
def publish_work(tmp_path):
    (tmp_path / "enabled").touch()
    env = dict(os.environ, KZC_HOOK_TESTING="1", KZC_TELEGRAM_DATA_DIR=str(tmp_path))
    directory = tmp_path / "activity-tools"

    def publish(kind, tool_name, **fields):
        event = dict(hook_event_name=kind, session_id="generation", tool_name=tool_name, **fields)
        proc = subprocess.run([sys.executable, "-S", "-I", str(HOOK), "--work"], env=env,
                              input=json.dumps(event), text=True, capture_output=True)
        assert (proc.returncode, proc.stdout, proc.stderr) == (0, "", "")
        return json.loads(max(directory.iterdir()).read_bytes())

    return publish


def test_work_hook_is_silent_and_publishes_only_bounded_metadata(tmp_path):
    directory = tmp_path / "activity-tools"
    env = dict(os.environ, KZC_HOOK_TESTING="1", KZC_TELEGRAM_DATA_DIR=str(tmp_path))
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
    assert not row.get("desc") and "tool_action" not in row  # raw command never shown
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
    env = dict(os.environ, KZC_HOOK_TESTING="1", KZC_TELEGRAM_DATA_DIR=str(tmp_path))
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


@pytest.mark.parametrize("kind", ["PreToolUse", "PostToolUse"])
def test_task_tools_publish_only_identity_labels_and_status(publish_work, kind):
    create = publish_work(kind, "TaskCreate", tool_use_id="create", tool_input={
        "subject": "Bridge tests\nprivate", "activeForm": "Running tests\nprivate",
        "description": "private", "metadata": {"detail": "private"},
    }, tool_response={"task": {"id": "42", "subject": "Bridge tests", "description": "private"}})
    assert create["task_subject"] == "Bridge tests"
    assert create["task_active_form"] == "Running tests"
    assert "task_status" not in create
    assert create.get("task_id") == ("42" if kind == "PostToolUse" else None)
    update = publish_work(kind, "TaskUpdate", tool_input={"taskId": "42", "status": "in_progress",
                          "description": "private"}, tool_response={"stdout": "private"})
    assert update["task_id"] == "42" and update["task_status"] == "in_progress"
    assert "task_subject" not in update and "task_active_form" not in update
    completed = publish_work(kind, "TaskUpdate", tool_input={
        "taskId": "42", "status": "completed", "activeForm": "Finishing tests"})
    assert completed["task_status"] == "completed" and completed["task_active_form"] == "Finishing tests"
    todo = publish_work(kind, "TodoWrite", tool_input={"todos": [
        {"content": "Bridge tests", "activeForm": "Running tests", "status": "in_progress"},
        {"content": "Setup", "status": "completed", "notes": "private"},
        {"content": "private", "status": "pending"},
    ]}, tool_response={"oldTodos": [{"content": "private"}]})
    assert todo["tasks"] == [
        {"task_subject": "Bridge tests", "task_active_form": "Running tests", "task_status": "in_progress"},
        {"task_subject": "Setup", "task_status": "completed"},
    ]
    assert publish_work(kind, "TodoWrite", tool_input={"todos": []})["tasks"] == []
    for row in (create, update, completed, todo):
        assert "private" not in json.dumps(row)


def test_failed_task_updates_keep_tool_failure_without_task_metadata(publish_work):
    for kind in ("PostToolUseFailure", "PostToolUse"):
        row = publish_work(kind, "TaskUpdate", tool_input={"taskId": "42", "status": "completed"},
                           tool_response={"success": False, "error": "private"})
        assert row["result"] == "err"
        assert "task_status" not in row and "private" not in json.dumps(row)


def test_todo_snapshot_keeps_current_task_when_large(publish_work):
    active = {"content": "Bridge tests", "status": "in_progress"}
    completed = {"id": "🗂" * 256, "content": "🗂" * 120, "activeForm": "🗂" * 120, "status": "completed"}
    row = publish_work("PostToolUse", "TodoWrite", tool_input={"todos": [active] + [completed] * 40})
    assert row["tasks"] == [{"task_subject": "Bridge tests", "task_status": "in_progress"}]


@pytest.mark.parametrize("command,label", [
    ("cd '/private/with space' && /usr/bin/git status --short", "git status"),
    ("cd /private 2>/dev/null; npm test", "npm test"),
    ("cd /private; timeout -k 1s 10s sudo -u user nice -n 3 env X='a && b' exec gh pr list", "gh pr"),
    ("timeout '.5s' npm test", "npm test"),
    ("cd /private || heavy pytest -q | tail -n 1", "heavy pytest"),
    ("bash -lc 'cd /private; ssh pro uptime'", "ssh pro"),
    ('sh -c "cd /private && npm test"', "npm test"),
    ("bash -c \"sh -c 'npm test'\"", "sh"),
    ("python3 '/private/install.py' --host private", "python3 install.py"),
    ("NAME=private docker run -e KEY=private", "docker run"),
    ("git -C /private status", "git"),
    ("git 'private'", "git"),
    ("git /private/path", "git"),
    ("echo private", "echo"),
    ("cd /private", None),
    ("$DYNAMIC --flag", None),
    ("timeout --signal", None),
    ("p" * 41 + " test", None),
    ("git " + "a" * 41, "git"),
])
def test_bash_action_is_bounded_metadata(publish_work, command, label):
    row = publish_work("PreToolUse", "Bash", tool_input={"command": command})
    assert row.get("tool_action") == label
    assert row["desc"] == "" and "command" not in row
    assert "private" not in json.dumps(row)


def test_bash_action_is_only_used_without_an_explicit_description(publish_work):
    row = publish_work("PreToolUse", "Bash", tool_input={"command": "git status", "description": "Checking status"})
    assert row["desc"] == "Checking status" and "tool_action" not in row
    row = publish_work("PreToolUse", "Bash", tool_input={"command": "git status", "description": "git status"})
    assert row["desc"] == "" and row["tool_action"] == "git status"


@pytest.mark.parametrize("name,args,ru,en", [
    ("Bash", {"command": "raw", "description": "Run tests\nnext"}, "❯ Run tests", "❯ Run tests"),
    ("Bash", {"command": "make all\nmake test"}, "", ""),
    ("Bash", {"command": "make test", "description": "make test"}, "", ""),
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
    ("Bash", {}, "", ""),
    ("Read", {"file_path": None}, "◇ Read", "◇ Read"),
    ("Edit", "invalid", "◇ Edit", "◇ Edit"),
])
def test_work_description(tmp_path, monkeypatch, name, args, ru, en):
    (tmp_path / "enabled").touch()
    env = dict(os.environ, KZC_HOOK_TESTING="1", KZC_TELEGRAM_DATA_DIR=str(tmp_path))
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
