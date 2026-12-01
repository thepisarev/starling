"""Regression coverage for generation, recipient and permission ownership."""
import asyncio
import json
import tempfile
import time
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from starling.bot import Bridge
from starling.starling import StarlingClient, StarlingError

if __package__:
    from . import test_watcher, test_exact_retry, test_session_keyboard
else:  # unittest discover -s tests imports these as top-level modules.
    import test_watcher
    import test_exact_retry
    import test_session_keyboard


class BridgeRegressions(unittest.IsolatedAsyncioTestCase):
    async def test_stale_stop_preserves_new_pending_file_without_delivering_old_generation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            workspace = root / "workspaces/project"
            workspace.mkdir(parents=True)
            report = workspace / "report.txt"
            report.write_text("report")
            old = root / "123e4567-e89b-42d3-a456-426614174000.jsonl"
            current = root / "123e4567-e89b-42d3-a456-426614174001.jsonl"
            old.write_text(json.dumps({"type": "assistant", "message": {"content": "old output"}}) + "\n")
            current.write_text(json.dumps({"type": "assistant", "cwd": str(workspace), "message": {"content": [
                {"type": "tool_use", "name": "SendUserFile", "id": "file-new", "input": {"files": [str(report)]}}
            ]}}) + "\n")
            config = replace(test_watcher.WatcherTests().config(root), workspaces_dir=root / "workspaces")
            bridge = Bridge(config)
            self.addCleanup(bridge.state.close)
            bridge.state.set_owner_chat(100)
            bridge.state.save_live_cursor("s-one", claude_session_id="new", transcript_path=str(current), byte_offset=0)
            bridge.state.save_cursor("s-one", claude_session_id="new", transcript_path=str(current), byte_offset=0,
                                     last_status="busy", pending=True)
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            bridge.starling = SimpleNamespace(list_sessions=AsyncMock(return_value=[{
                "id": "s-one", "active": True,
                "claude": {"sessionId": "new", "transcript": str(current), "status": "busy"},
            }]))
            await test_watcher.WatcherTests().observe_before_output(bridge, current, "s-one", "new")
            bridge.state.save_cursor("s-one", claude_session_id="new", transcript_path=str(current),
                                     byte_offset=0, last_status="busy", pending=True)
            async def flush():
                await bridge._flush_live(app, session_id="s-one", title="s-one", claude_session_id="new",
                                         transcript=str(current), status="busy")
            await flush()
            before_live = bridge.state.live_cursor("s-one")
            before_response = bridge.state.cursor("s-one")
            pending = bridge.state.transcript_pending_tools("s-one", str(current), "new").values
            self.assertIn("file-new", pending)
            event = {"hook_event_name": "Stop", "_starling_id": "s-one", "session_id": "old", "transcript_path": str(old)}
            await bridge._handle_event(app, "old-stop", event, titles={})
            self.assertEqual(bridge.state.live_cursor("s-one"), before_live)
            self.assertEqual(bridge.state.cursor("s-one"), before_response)
            self.assertNotIn("s-one", bridge.session_stopped_at)
            self.assertEqual(bridge.state.transcript_pending_tools("s-one", str(current), "new").values, pending)
            self.assertFalse(any("old output" in text for _, text in app.bot.messages))
            for kind in ("StopFailure", "PreCompact", "PostCompact", "SessionStart", "SessionEnd"):
                await bridge._handle_event(app, kind, {**event, "hook_event_name": kind}, titles={})
                self.assertEqual(bridge.state.cursor("s-one"), before_response)
            with current.open("a") as stream:
                stream.write(json.dumps({"type": "user", "message": {"content": [
                    {"type": "tool_result", "tool_use_id": "file-new"}
                ]}, "toolUseResult": {"attachments": [{"path": str(report), "pathValidated": True}]}}) + "\n")
            await flush()
            await bridge._process_outbox(app, list(bridge.live_owners.values()))
            self.assertTrue(any("document:report.txt" in text for _, text in app.bot.messages), app.bot.messages)

    async def test_mismatched_question_blocks_attachment_without_reply(self):
        fixture = test_session_keyboard.SessionKeyboardTests()
        fixture.setUp()
        self.addCleanup(fixture.tearDown)
        bridge = fixture.bridge
        bridge.state.set_active_session("vp-2")
        bridge.state.set_pending_question({"event_id": "q", "session_id": "kt-1", "kind": "ask_user_question",
                                           "expires_at": time.time() + 300})
        update = fixture.command_update("")
        update.effective_message.message_id = 42
        bridge._download_attachment = AsyncMock()
        await bridge.attachment(update, SimpleNamespace(bot=fixture.bot))
        self.assertIn("vp-2", update.effective_message.replies[-1])
        self.assertIn("Reply", update.effective_message.replies[-1])
        bridge._download_attachment.assert_not_awaited()

    async def test_published_allow_is_not_grant_and_can_be_retried_after_deadline(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = test_exact_retry.LateRetryTests()
            bridge = fixture.make(Path(directory))
            self.addCleanup(bridge.state.close)
            event = test_exact_retry.denial_event()
            payload = fixture.keyboard_payloads(bridge, event, time.time() + 30)["allow"]
            update = SimpleNamespace(effective_message=test_exact_retry.FakeMessage())
            self.assertFalse(await bridge._run_action(update, "permission", payload))
            self.assertEqual(bridge.starling.sent, [])
            self.assertIn("не подтверждена", update.effective_message.replies[-1])
            payload["expires_at"] = time.time() - 1
            self.assertTrue(await bridge._run_action(update, "permission", payload))
            receipt = json.loads((bridge.config.decisions_dir / f"{event['_bridge_event_id']}.json").read_text())
            self.assertTrue(receipt["granted"])
            self.assertEqual(bridge.starling.sent, [])
            queued = bridge.state.attachment_items()
            self.assertEqual(len(queued), 1)
            self.assertEqual(queued[0]["caption"], payload["instruction"])
            self.assertTrue(await bridge._run_action(update, "permission", payload))
            self.assertEqual(len(bridge.state.attachment_items()), 1)
            await asyncio.gather(*bridge.receipt_tasks)

    async def test_card_uses_hook_deadline_and_environment_fallback(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = test_exact_retry.LateRetryTests()
            bridge = fixture.make(Path(directory))
            self.addCleanup(bridge.state.close)
            app = SimpleNamespace(bot=test_watcher.FakeBot())
            event = test_exact_retry.denial_event()
            for explicit in (None, time.time() + 12):
                if explicit is not None:
                    event["_permission_deadline"] = explicit
                with patch.dict("os.environ", {"STARLING_PERMISSION_TIMEOUT": "17"}):
                    await bridge._handle_event(app, event["_bridge_event_id"], event, titles={})
                token = app.bot.reply_markups[-1].inline_keyboard[0][0].callback_data.removeprefix("action:")
                _, payload = bridge.state.consume_action(token)
                self.assertEqual(payload["expires_at"], explicit or event["_created_at"] + 17)

    async def test_new_generation_interactive_event_bypasses_stale_registry(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = test_exact_retry.LateRetryTests().make(Path(directory))
            self.addCleanup(bridge.state.close)
            bridge.active_sessions_cache = [{"id": "s-one", "active": True, "claude": {"sessionId": "old"}}]
            bridge.starling = SimpleNamespace(list_sessions=AsyncMock(return_value=[{
                "id": "s-one", "active": True, "claude": {"sessionId": "new"},
            }]))
            event = {**test_exact_retry.denial_event(), "session_id": "new"}
            bot = test_watcher.FakeBot()
            self.assertTrue(await bridge._handle_event(SimpleNamespace(bot=bot), event["_bridge_event_id"], event, titles={}))
            self.assertEqual(len(bot.messages), 1)
            # Interactive hooks prove a live caller and must not wait for starling.
            bridge.starling.list_sessions.assert_not_awaited()
            self.assertIsNotNone(bot.reply_markups[0])

    async def test_published_then_consumed_grant_survives_publication_error(self):
        # Publication may reach the hook before its caller observes an error.
        # Retry must not let that same owner click execute the command twice.
        with tempfile.TemporaryDirectory() as directory:
            fixture = test_exact_retry.LateRetryTests()
            bridge = fixture.make(Path(directory))
            self.addCleanup(bridge.state.close)
            event = test_exact_retry.denial_event()
            payload = fixture.keyboard_payloads(bridge, event, time.time() - 1)["allow"]
            hook = test_exact_retry.load_hook()
            approvals = bridge.config.data_dir / "approvals"
            executions = []
            def publish_then_lose_ack(path, key):
                test_exact_retry.events.write_approval(path, key)
                if hook.consume_approval(approvals, event):
                    executions.append(event["tool_input"]["command"])
                raise OSError("publication acknowledgment lost")
            update = SimpleNamespace(effective_message=test_exact_retry.FakeMessage())
            with patch("starling.bot.write_approval", side_effect=publish_then_lose_ack):
                await bridge._late_exact_retry(update, payload)
                await bridge._late_exact_retry(update, payload)
            self.assertEqual(executions, [event["tool_input"]["command"]])
            self.assertEqual(bridge.starling.sent, [])

    async def test_crashed_grant_publication_cannot_issue_twice(self):
        with tempfile.TemporaryDirectory() as directory:
            fixture = test_exact_retry.LateRetryTests()
            bridge = fixture.make(Path(directory))
            self.addCleanup(bridge.state.close)
            event = test_exact_retry.denial_event()
            payload = fixture.keyboard_payloads(bridge, event, time.time() - 1)["allow"]
            update = SimpleNamespace(effective_message=test_exact_retry.FakeMessage())
            with patch("starling.bot.write_approval", side_effect=OSError("uncertain publish")) as issue:
                self.assertFalse(await bridge._late_exact_retry(update, payload))
                self.assertTrue(await bridge._late_exact_retry(update, payload))
            issue.assert_called_once()
            self.assertEqual(bridge.starling.sent, [])

    async def test_startup_recovers_before_accepting_commands(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = test_exact_retry.LateRetryTests().make(Path(directory))
            self.addCleanup(bridge.state.close)
            order = []
            async def recover():
                order.append("recover")
            async def commands(*args, **kwargs):
                order.append("commands")
            bridge.starling = SimpleNamespace(recover_control_sends=recover, recover_sends=AsyncMock(return_value=set()), pending_send_recovery=set())
            bridge.watch = AsyncMock()
            application = bridge.build_application()
            app = SimpleNamespace(bot=SimpleNamespace(set_my_commands=commands), update_queue=application.update_queue)
            await application.post_init(app)
            await bridge.watch_task
            self.assertEqual(order[0], "recover")
            self.assertIn("commands", order)

    async def test_startup_recovery_failure_does_not_prevent_polling_and_retries(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = test_exact_retry.LateRetryTests().make(Path(directory))
            self.addCleanup(bridge.state.close)
            recover = AsyncMock(side_effect=[StarlingError("timed out"), set()])
            bridge.starling = SimpleNamespace(recover_control_sends=recover, pending_control_recovery=set(), recover_sends=AsyncMock(return_value=set()), pending_send_recovery=set())
            bridge.watch = AsyncMock()
            application = bridge.build_application()
            app = SimpleNamespace(bot=SimpleNamespace(set_my_commands=AsyncMock()), update_queue=application.update_queue)
            await application.post_init(app)
            await bridge.watch_task
            self.assertTrue(app.bot.set_my_commands.await_count)
            try:
                async def wait_for_retry():
                    while recover.await_count < 2:
                        await asyncio.sleep(0.01)
                await asyncio.wait_for(wait_for_retry(), 3)
                self.assertEqual(recover.await_count, 2)
            finally:
                bridge.control_recovery_task.cancel()
                await asyncio.gather(bridge.control_recovery_task, return_exceptions=True)

    async def test_busy_session_retries_are_independent(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = test_exact_retry.LateRetryTests().make(Path(directory))
            self.addCleanup(bridge.state.close)
            slow_started = asyncio.Event()
            release_slow = asyncio.Event()
            fast_done = asyncio.Event()
            async def recover(session_id):
                if session_id == "s-slow":
                    slow_started.set()
                    await release_slow.wait()
                else:
                    fast_done.set()
                return set()
            bridge.starling = SimpleNamespace(recover_control_sends=recover, pending_control_recovery={"s-slow"})
            task = asyncio.create_task(bridge._maintain_control_recovery({"s-slow", "s-fast"}))
            try:
                await asyncio.wait_for(slow_started.wait(), 3)
                await asyncio.wait_for(fast_done.wait(), 1)
                self.assertFalse(task.done())
            finally:
                release_slow.set()
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    async def test_runtime_deferred_cleanup_heals_after_clean_startup(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = test_exact_retry.LateRetryTests().make(Path(directory))
            self.addCleanup(bridge.state.close)
            bridge.starling = StarlingClient(Path(directory) / "unused")
            supervisor = asyncio.create_task(bridge._maintain_control_recovery(set()))
            try:
                run = AsyncMock(side_effect=[StarlingError("send failed"), b"DEFERRED s-one\n", StarlingError("retry timed out"), b""])
                with patch.object(StarlingClient, "_run", run):
                    with self.assertRaises(StarlingError):
                        await bridge.starling.send_control("s-one", "/model opus")
                    self.assertEqual(bridge.starling.pending_control_recovery, {"s-one"})
                    async def wait_for_recovery():
                        while bridge.starling.pending_control_recovery:
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_recovery(), 5)
                    self.assertEqual(run.await_args_list[-1].args, ("control-recover", "s-one"))
                # The real gate now permits another action (no subprocess is
                # needed to prove it reaches process creation after recovery).
                with patch("asyncio.create_subprocess_exec", AsyncMock(side_effect=OSError("reached executable"))):
                    with self.assertRaisesRegex(OSError, "reached executable"):
                        await bridge.starling.interrupt("s-one")
            finally:
                supervisor.cancel()
                await asyncio.gather(supervisor, return_exceptions=True)

    async def test_new_runtime_failure_recovers_while_older_session_stays_busy(self):
        with tempfile.TemporaryDirectory() as directory:
            bridge = test_exact_retry.LateRetryTests().make(Path(directory))
            self.addCleanup(bridge.state.close)
            client = StarlingClient(Path(directory) / "unused")
            bridge.starling = client
            old_started = asyncio.Event()
            old_cancelled = asyncio.Event()
            new_finished = asyncio.Event()
            async def run(_client, *args, **kwargs):
                if args == ("control-recover", "s-old"):
                    old_started.set()
                    try:
                        await asyncio.Future()
                    finally:
                        old_cancelled.set()
                if args == ("control-send", "s-new"):
                    raise StarlingError("send failed")
                if args == ("control-recover", "s-new"):
                    if not new_finished.is_set():
                        new_finished.set()
                        return b"DEFERRED s-new\n"
                    return b""
                return b"DEFERRED s-old\n"
            with patch.object(StarlingClient, "_run", run):
                await client.recover_control_sends()
                supervisor = asyncio.create_task(bridge._maintain_control_recovery(client.pending_control_recovery))
                try:
                    await asyncio.wait_for(old_started.wait(), 3)
                    with self.assertRaises(StarlingError):
                        await client.send_control("s-new", "/model opus")
                    async def wait_for_new_recovery():
                        while "s-new" in client.pending_control_recovery:
                            await asyncio.sleep(0.01)
                    await asyncio.wait_for(wait_for_new_recovery(), 4)
                    self.assertIn("s-old", client.pending_control_recovery)
                finally:
                    supervisor.cancel()
                    await asyncio.gather(supervisor, return_exceptions=True)
                self.assertTrue(old_cancelled.is_set(), "shutdown must reap recovery workers")
                self.assertIn("s-old", client.pending_control_recovery)
