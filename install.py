#!/usr/bin/env python3
"""Install or update the bridge for the current Linux user."""
from __future__ import annotations

import argparse
import fcntl
import json
import os
import shlex
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

SETTINGS = ".claude/settings.json"
SERVICE = "starling-telegram.service"
DATA = ".local/share/starling-telegram"


def hook_command(home: Path, hook: dict) -> str:
    path = str(home / ".local/libexec/starling-hook")
    # Hooks with args use exec form; shell quoting would become literal bytes.
    return path if "args" in hook else shlex.quote(path)


def hook_paths(template: bytes, home: Path) -> bytes:
    settings = json.loads(template)
    for groups in settings["hooks"].values():
        for group in groups:
            for hook in group["hooks"]:
                if hook.get("args", [])[:3] == ["-S", "-I", "@DISPLAY_HOOK@"]:
                    hook["args"][2] = str(home / ".local/libexec/starling-display-hook")
                if hook["command"] == "@HOOK@":
                    hook["command"] = hook_command(home, hook)
    return (json.dumps(settings, indent=2, ensure_ascii=False) + "\n").encode()


def merged_settings(path: Path, content: bytes) -> bytes:
    if not path.exists():
        return content
    original = path.read_bytes()
    current = json.loads(original)
    hooks = current.setdefault("hooks", {})
    changed = False
    wanted_hooks = json.loads(content)["hooks"]
    # Remove obsolete bridge observers while preserving other hooks in each group.
    display_groups = wanted_hooks.get("MessageDisplay", [])
    display_paths = {
        hook["args"][2]
        for group in display_groups for hook in group["hooks"]
        if hook.get("command") == "python3" and hook.get("args", [])[:2] == ["-S", "-I"]
        and len(hook["args"]) == 3
    }
    legacy_commands = {str(Path(path).with_name("starling-hook")) for path in display_paths}

    def obsolete(event, hook):
        if hook.get("type") != "command":
            return False
        command, args = hook.get("command"), hook.get("args")
        if command in legacy_commands and args == ["--activity"]:
            return True
        return event == "Stop" and command == "python3" and any(
            args == ["-S", "-I", path, "--work"] for path in display_paths
        )

    for event in ("Stop", "MessageDisplay", "PreToolUse", "PostToolUse", "PostToolUseFailure", "PostToolBatch",
                  "SubagentStart", "SubagentStop", "TaskCreated", "TaskCompleted"):
        for group in list(hooks.get(event, [])):
            kept = [hook for hook in group.get("hooks", []) if not obsolete(event, hook)]
            if len(kept) != len(group.get("hooks", [])):
                changed = True
                if kept:
                    group["hooks"] = kept
                else:
                    hooks[event].remove(group)
                    if not hooks[event]:
                        del hooks[event]
    for event, wanted in wanted_hooks.items():
        groups = hooks.setdefault(event, [])
        for group in wanted:
            present = [(hook.get("command"), hook.get("args")) for existing in groups
                       if existing.get("matcher") == group.get("matcher")
                       for hook in existing.get("hooks", [])]
            missing = [hook for hook in group["hooks"]
                       if (hook.get("command"), hook.get("args")) not in present]
            if missing:
                groups.append({**group, "hooks": missing})
                changed = True
    return (json.dumps(current, ensure_ascii=False, indent=2) + "\n").encode() if changed else original


def plan(home: Path, files: dict) -> list:
    changes = []
    for relative, (content, mode) in files.items():
        target = home / relative
        if relative == SETTINGS:
            content = merged_settings(target, content)
            mode = (target.stat().st_mode & 0o777) if target.exists() else 0o600
        if relative == ".claude/statusline.sh" and target.exists():
            continue
        if not target.is_file() or target.read_bytes() != content or (target.stat().st_mode & 0o777) != mode:
            changes.append((relative, content, mode))
    return changes


def systemctl(*args):
    subprocess.run(["systemctl", "--user", *args], check=True)


def backup_changes(home, changes):
    backup = Path(tempfile.mkdtemp(prefix="starling-backup-", dir=home))
    record = {}
    for relative, _, _ in changes:
        target = home / relative
        record[relative] = target.exists()
        if target.exists():
            copy = backup / "files" / relative
            copy.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(target, copy)
    (backup / "files.json").write_text(json.dumps(record))
    print(f"Backup: {backup}")
    return backup


def restore(home, backup, *, service=True):
    for relative, existed in json.loads((backup / "files.json").read_text()).items():
        target = home / relative
        if existed:
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(backup / "files" / relative, target)
        else:
            target.unlink(missing_ok=True)
    if service:
        systemctl("daemon-reload")
        if (home / ".config/systemd/user" / SERVICE).exists() and (home / ".config/starling-telegram/env").exists():
            systemctl("restart", SERVICE)


def install_files(home, changes):
    # Publish hook registrations once every referenced script is installed.
    for relative, content, mode in sorted(changes, key=lambda change: change[0] == SETTINGS):
        path = home / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
            temp = Path(out.name)
        try:
            temp.write_bytes(content)
            temp.chmod(mode)
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)


def apply(home, files, *, dry_run=False, service=True, files_only=False):
    if dry_run:
        for relative, _, _ in plan(home, files):
            print(relative)
        return 0
    data = home / DATA
    data.mkdir(parents=True, exist_ok=True)
    with (data / ".install.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        changes = plan(home, files)
        pending = data / ".install-restart-pending"
        if changes:
            backup_changes(home, changes)
            pending.touch(mode=0o600)
            install_files(home, changes)
        for relative in (".local/state/starling", ".config/starling-telegram", f"{DATA}/tmp", "workspaces", "worktrees"):
            (home / relative).mkdir(mode=0o700, parents=True, exist_ok=True)
        if files_only:
            return 0
        venv = data / "venv"
        python = venv / "bin/python"
        fresh_venv = not python.exists()
        if fresh_venv:
            pending.touch(mode=0o600)
            subprocess.run([sys.executable, "-m", "venv", str(venv)], check=True)
        subprocess.run([str(python), "-m", "pip", "install", "-r", str(data / "app/requirements.txt")], check=True)
        if service:
            systemctl("daemon-reload")
            if (home / ".config/starling-telegram/env").is_file():
                systemctl("enable", SERVICE)
                systemctl("restart" if pending.exists() else "start", SERVICE)
                systemctl("is-active", "--quiet", SERVICE)
                pending.unlink(missing_ok=True)
            else:
                print("Run ~/.local/bin/starling-bot-connect to connect your bot.")
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--home", type=Path, default=Path.home())
    parser.add_argument("--no-service", action="store_true")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--rollback", type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    home = args.home.expanduser().resolve()
    if args.rollback:
        restore(home, args.rollback, service=not args.no_service)
        return 0
    files = {}
    for item in json.loads((root / "install-manifest.json").read_text()):
        source = root / item["source"]
        content = source.read_bytes()
        if item["install"] == SETTINGS:
            content = hook_paths(content, home)
        files[item["install"]] = content, source.stat().st_mode & 0o777
    return apply(home, files, dry_run=args.dry_run, service=not args.no_service)


if __name__ == "__main__":
    raise SystemExit(main())
