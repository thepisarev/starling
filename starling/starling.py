from __future__ import annotations

import asyncio
import json
import os
import secrets
import signal
import time
import logging
from collections.abc import Coroutine
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from . import fast_send
from .i18n import tr


# Claude Code reports "shell" when its turn is over but background tasks still
# run; the prompt accepts input exactly as when "idle".
CLAUDE_FREE_STATUSES = frozenset({"idle", "shell"})


def claude_is_free(claude: Any, *, default: str = "") -> bool:
    return str((claude or {}).get("status") or default) in CLAUDE_FREE_STATUSES


class StarlingError(RuntimeError):
    pass


class StarlingNotSent(StarlingError):
    """The helper or recovery gate proved that no insertion started."""


class StarlingSpawnError(StarlingNotSent):
    """The helper never started, so no terminal insertion could have happened."""


class StarlingControlNotSent(StarlingError):
    """A control command was refused before its paste operation could start."""


class StarlingControlRejected(StarlingControlNotSent):
    """A deterministic validation refusal: unchanged input cannot succeed."""


@dataclass(frozen=True)
class StarlingClient:
    executable: Path
    timeout: float = 20.0
    send_timeout: float = 40.0
    _recovery_pending: set[str] = field(default_factory=set, repr=False, compare=False)

    _send_recovery_pending: set[str] = field(default_factory=set, repr=False, compare=False)
    # In-process exact delivery (fast_send.FastSender); None keeps `starling send`.
    fast: Any = field(default=None, repr=False, compare=False)

    _recovery_tasks: set[asyncio.Task] = field(default_factory=set, repr=False, compare=False)

    @property
    def pending_send_recovery(self) -> set[str] | None:
        return None if "*" in self._send_recovery_pending else set(self._send_recovery_pending)

    @property
    def pending_control_recovery(self) -> set[str] | None:
        return None if "*" in self._recovery_pending else set(self._recovery_pending)

    @classmethod
    async def _spawn_process(cls, *args: str, **kwargs: Any) -> asyncio.subprocess.Process:
        # CPython can hang if cancelled while attaching subprocess pipes
        # (python/cpython#125502). Let startup hand us the process first.
        startup = asyncio.create_task(asyncio.create_subprocess_exec(
            *args, start_new_session=True, **kwargs,
        ))
        try:
            return await asyncio.shield(startup)
        except asyncio.CancelledError:
            async def reap_after_startup() -> None:
                try:
                    process = await startup
                except OSError:
                    return  # Startup failed without returning a process handle.
                if process.stdin is not None:
                    process.stdin.close()
                communication = asyncio.create_task(process.communicate())
                await cls._kill_process_group(process, communication)

            await cls._finish_cleanup(reap_after_startup())
            raise

    @staticmethod
    async def _finish_cleanup(cleanup: Coroutine[Any, Any, None]) -> None:
        # Defer further cancellation until the process has been reaped.
        task = asyncio.create_task(cleanup)
        cancelled = False
        while not task.done():
            try:
                await asyncio.shield(task)
            except asyncio.CancelledError:
                cancelled = True
        task.result()
        if cancelled:
            raise asyncio.CancelledError

    @classmethod
    async def _communicate(
        cls, process: asyncio.subprocess.Process, *, timeout: float, stdin: bytes | None = None,
    ) -> tuple[bytes, bytes]:
        call = process.communicate() if stdin is None else process.communicate(stdin)
        communication = asyncio.create_task(call)
        try:
            done, _ = await asyncio.wait({communication}, timeout=timeout)
            if not done:
                raise asyncio.TimeoutError
            return communication.result()
        except BaseException:
            await cls._finish_cleanup(cls._kill_process_group(process, communication))
            raise

    @staticmethod
    async def _kill_process_group(
        proc: asyncio.subprocess.Process,
        communication: asyncio.Task[tuple[bytes, bytes]],
    ) -> None:
        """Kill and reap a command, including any grandchildren it spawned.

        The bridge is long-lived; unreaped direct children become zombies and
        consume the session cgroup's PID budget.
        """
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        # communicate must keep draining PIPEs after kill; cancelling its
        # reader first can make Process.wait() hang on a full pipe.
        done, pending = await asyncio.wait({communication}, timeout=2.0)
        if pending:
            # An escaped descendant can still hold a pipe open. Closing our
            # transports is the bounded fallback; never wait forever for it.
            transport = getattr(proc, "_transport", None)
            if transport is not None:
                transport.close()
            communication.cancel()
        if done:
            # Retrieve a possible broken-pipe exception during cancellation.
            try:
                communication.result()
            except (Exception, asyncio.CancelledError):
                pass
        else:
            communication.add_done_callback(
                lambda task: None if task.cancelled() else task.exception()
            )
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except asyncio.TimeoutError:
            pass

    async def _run(
        self,
        *args: str,
        stdin: bytes | None = None,
        timeout: float | None = None,
    ) -> bytes:
        if args and args[0] in {
            "send", "control-send", "interrupt", "key", "resume-choice", "focus-composer",
            "model-switch-choice", "question-popup", "auto-mode-not-now",
        }:
            target = args[3] if args[0] == "send" else args[1]
            if any("*" in pending or target in pending for pending in (
                    self._recovery_pending, self._send_recovery_pending)):
                error = StarlingControlNotSent if args[0] == "control-send" else StarlingNotSent
                raise error(tr('session_input_recovering'))
        duration = self.timeout if timeout is None else timeout
        deadline = time.monotonic() + duration
        environment = dict(os.environ, KZC_DEADLINE_MONOTONIC=str(deadline))
        try:
            proc = await self._spawn_process(
                str(self.executable),
                *args,
                stdin=asyncio.subprocess.PIPE if stdin is not None else None,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                env=environment,
            )
        except OSError as exc:
            if args and args[0] == "control-send":
                raise StarlingControlNotSent(str(exc)) from exc
            if args and args[0] == "send":
                raise StarlingSpawnError(str(exc)) from exc
            raise
        try:
            stdout, stderr = await self._communicate(
                proc, stdin=stdin, timeout=max(0.001, deadline - time.monotonic()),
            )
        except asyncio.TimeoutError:
            raise StarlingError(tr('transport.timeout', command=" ".join(args))) from None
        if proc.returncode != 0:
            message = stderr.decode("utf-8", "replace").strip()
            # These exact diagnostics precede load-buffer/paste-buffer in starling.
            # Exit codes alone are insufficient: other failures use them too.
            # Unknown or post-paste diagnostics remain ambiguous for controls.
            if args and args[0] == "send" and proc.returncode == 75 and message.startswith("KZC_NOT_SENT:"):
                raise StarlingNotSent(message)
            validation_refusals = {
                (2, "Refusing an unsupported control command"),
                (2, "Control command is too large"),
                (2, "Control /model and /effort require an argument; no keys were sent"),
            }
            if args and args[0] == "control-send":
                if (proc.returncode, message) in validation_refusals:
                    raise StarlingControlRejected(message)
                if (proc.returncode, message) == (
                    3, "Claude input is not empty or a modal dialog is open; control command was not sent",
                ):
                    raise StarlingControlNotSent(message)
            raise StarlingError(message or tr('transport.exit_error', code=proc.returncode))
        return stdout

    async def list_sessions(self, *, active_only: bool = False) -> list[dict[str, Any]]:
        args = ["list", "--json"]
        if active_only:
            args.append("--active")
        raw = await self._run(*args)
        data = json.loads(raw)
        if not isinstance(data, list):
            raise StarlingError(tr('transport.bad_list'))
        return data

    async def inspect(self, session_id: str) -> dict[str, Any]:
        raw = await self._run("inspect", "--json", session_id)
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise StarlingError(tr('transport.bad_inspect'))
        return data

    async def send(
        self, session_id: str, text: str, *, delivery_id: str | None = None, conversation: str = "",
    ) -> None:
        """conversation: the only one this text may enter; "" when it is not known."""
        if not text.strip():
            raise StarlingError(tr('transport.empty_prompt'))
        exact_delivery = delivery_id or secrets.token_hex(32)
        if len(exact_delivery) != 64 or any(
            char not in "0123456789abcdef" for char in exact_delivery
        ):
            raise StarlingError(tr('transport.invalid_delivery_id'))
        try:
            if self.fast is not None:
                if any("*" in pending or session_id in pending for pending in (
                        self._recovery_pending, self._send_recovery_pending)):
                    raise StarlingNotSent(tr('session_input_recovering'))
                try:
                    _, timing = await asyncio.to_thread(
                        self.fast.send, session_id, text, exact_delivery,
                        **({"conversation": conversation} if conversation else {}))
                except fast_send.Fallback as reason:
                    # Recovery and replays stay with the one proven owner.
                    logging.getLogger(__name__).warning(
                        "Send to %s uses starling: %s", session_id, reason)
                except fast_send.NotSent as refusal:
                    raise StarlingNotSent(str(refusal)) from None
                except fast_send.Unproven as doubt:
                    raise StarlingError(str(doubt)) from None
                else:
                    if not timing:
                        # Accepted, but the pane was not handed back. The
                        # record is on disk; run its recovery now rather than
                        # at the next message.
                        self._begin_send_recovery(session_id)
                    else:
                        logging.getLogger(__name__).info(
                                "Send to %s accepted in %.2fs (prepare %.2f, render %.2f, "
                                "hook %.2f, extra Enter %d)", session_id, timing["total"],
                                timing["prepare"], timing["render"], timing["ack"],
                                int(timing["extra_enters"]))
                    return
            if conversation and self.fast is not None:
                link = await asyncio.to_thread(self.fast.link, session_id)
                if link is not None and link.conversation != conversation:
                    raise StarlingNotSent(tr('bridge.queue.session_changed'))
            await self._run(
                "send", "--delivery-id", exact_delivery, session_id,
                stdin=text.encode("utf-8"), timeout=self.send_timeout,
            )
        except StarlingNotSent:
            raise
        except BaseException:
            # Close the gate before yielding. Recovery is independent of the
            # killed sender group; a slow lock must not delay its decision card.
            self._begin_send_recovery(session_id)
            try:
                # Start recovery without putting its lock/IPC on the notification path.
                await asyncio.sleep(0)
            except asyncio.CancelledError:
                # Startup and the recovery supervisor retain the gate/retry.
                pass
            raise

    def _begin_send_recovery(self, session_id: str) -> None:
        self._send_recovery_pending.add(session_id)
        recovery = asyncio.create_task(self.recover_sends(session_id))
        self._recovery_tasks.add(recovery)
        recovery.add_done_callback(self._recovery_tasks.discard)

        def report_failure(task: asyncio.Task) -> None:
            if not task.cancelled() and task.exception() is not None:
                logging.getLogger(__name__).warning(
                    "Send recovery deferred for %s: %s", session_id, task.exception())
        recovery.add_done_callback(report_failure)

    async def send_control(self, session_id: str, text: str) -> None:
        if not text.strip():
            raise StarlingControlRejected(tr('transport.empty_command'))
        try:
            await self._run("control-send", session_id, stdin=text.encode("utf-8"))
        except BaseException:
            # _run kills the entire process group, including the shell guard.
            # Recover in a new process after that group has been reaped. If
            # the bridge itself is killed, startup runs the same recovery.
            recovery = asyncio.create_task(self.recover_control_sends(session_id))
            self._recovery_tasks.add(recovery)
            recovery.add_done_callback(self._recovery_tasks.discard)
            try:
                await asyncio.shield(recovery)
            except BaseException:
                # A second cancellation must not turn cleanup into an orphaned
                # exception. Startup remains the fallback if cleanup fails.
                recovery.add_done_callback(
                    lambda task: None if task.cancelled() else task.exception()
                )
            raise

    async def close(self) -> None:
        # Cancelled _run still kills and reaps its helper. Keep unresolved gates
        # closed: startup is responsible for the next recovery attempt.
        tasks = tuple(self._recovery_tasks)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def recover_control_sends(self, session_id: str | None = None) -> set[str]:
        return await self._recover("control-recover", self._recovery_pending, session_id)

    async def recover_sends(self, session_id: str | None = None) -> set[str]:
        return await self._recover("send-recover", self._send_recovery_pending, session_id)

    async def _recover(self, command: str, pending: set[str], session_id: str | None) -> set[str]:
        # Keep the gate closed on timeouts, cancellation and malformed output.
        # A failed initial scan leaves all sessions blocked until a full retry.
        pending.add(session_id or "*")
        args = (command,) if session_id is None else (command, session_id)
        raw = await self._run(*args)
        deferred: set[str] = set()
        for line in raw.decode("utf-8", "strict").splitlines():
            prefix, separator, target = line.partition(" ")
            if prefix != "DEFERRED" or not separator or not target.startswith("s-") or any(
                char not in "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-"
                for char in target
            ) or (session_id is not None and target != session_id):
                raise StarlingError(tr('transport.recovery_invalid'))
            deferred.add(target)
        if session_id is None:
            pending.clear()
        else:
            pending.discard(session_id)
        pending.update(deferred)
        return deferred

    async def show_question(self, session_id: str, event_id: str) -> bool:
        raw = await self._run("question-popup", session_id, event_id)
        return raw.decode("utf-8", "replace").strip() == "SHOWN"

    async def auto_mode_not_now(self, session_id: str) -> None:
        await self._run("auto-mode-not-now", session_id)

    async def interrupt(self, session_id: str) -> None:
        await self._run("interrupt", session_id, timeout=self.send_timeout + self.timeout)

    async def key(self, session_id: str, key: str) -> None:
        if key not in {
            "Escape", "Enter", "Up", "Down", "Tab",
            "1", "2", "3", "4", "5", "6", "7", "8", "9",
        }:
            raise StarlingError(tr('transport.unsupported_key'))
        await self._run("key", session_id, key, timeout=self.send_timeout + self.timeout)

    async def focus_composer(self, session_id: str) -> None:
        await self._run("focus-composer", session_id)

    async def resume_choice(self, session_id: str, choice: str) -> None:
        if choice not in {"summary", "full", "resume", "new", "cancel"}:
            raise StarlingError(tr('transport.unsupported_resume'))
        await self._run("resume-choice", session_id, choice)

    async def model_switch_choice(
        self, session_id: str, choice: str, expected_target: str
    ) -> None:
        if choice not in {"yes", "no"}:
            raise StarlingError(tr('transport.unsupported_switch'))
        if not expected_target or len(expected_target) > 100:
            raise StarlingError(tr('transport.model_invalid'))
        await self._run(
            "model-switch-choice",
            session_id,
            choice,
            "--expected-target",
            expected_target,
        )

    async def capture(self, session_id: str, lines: int = 80) -> str:
        raw = await self._run("capture", session_id, str(lines))
        return raw.decode("utf-8", "replace").rstrip()

    async def new_session(
        self,
        project: str,
        title: str,
        *,
        resume_uuid: str | None = None,
    ) -> dict[str, Any]:
        args = ["new", "--detach", "--json", "--same-dir", project, title]
        if resume_uuid:
            args.extend(["--", "--resume", resume_uuid])
        raw = await self._run(*args, timeout=30.0)
        data = json.loads(raw)
        if not isinstance(data, dict) or not data.get("id"):
            raise StarlingError(tr('transport.new_invalid'))
        return data

    async def stop(self, session_id: str) -> None:
        # Stopping the service sends no terminal keys and must remain available
        # while input recovery is pending, including after a submitted command.
        await self._run("stop", session_id)

    async def rename(self, session_id: str, title: str) -> None:
        if not title.strip():
            raise StarlingError(tr('transport.empty_title'))
        await self._run("rename", session_id, title)
