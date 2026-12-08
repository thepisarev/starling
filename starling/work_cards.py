"""Track current Claude turns and send optional, ephemeral Telegram drafts."""
import asyncio
import logging
import hashlib
import json
import math
import time
import uuid
from time import monotonic
from collections import deque
from dataclasses import dataclass, field

from telegram import MessageEntity

from telegram.error import BadRequest, TelegramError

from .display import ACTIVITY_MAX_AGE
from .drafts import display_activity
from .events import EVENT_ID_RE, redact
from .i18n import tr
from .starling import claude_is_free
from .outbound import ActivityFrameSkipped
from .work_events import BACKGROUND_TOOLS, TASK, TASK_TOOLS, TOOL, describe_step, format_step, read_events

log = logging.getLogger(__name__)

PULSE = "·✢✷✶✻✽"  # 07.12: ✳ (U+2733) turns into a green emoji on iPhone
# 08.12: a custom emoji entity must cover the emoji its sticker is bound to.
# Over "✻" (not an emoji) Telegram refused every draft with ENTITY_TEXT_INVALID.
PULSE_PLACEHOLDER = "✳️"
PULSE_PLACEHOLDER_UNITS = len(PULSE_PLACEHOLDER.encode("utf-16-le")) // 2
STATUS_LIMIT = 60
ACTION_DELAY = 5


@dataclass
class RunningStep:
    ident: str
    started: float
    label: str
    described: bool
    action: str = ""


@dataclass
class WorkTurn:
    generation: str
    turn_id: str
    started: float
    last: float
    draft_id: int = field(default_factory=lambda: uuid.uuid4().int % (2**31 - 1) + 1)
    agents: dict = field(default_factory=dict)
    running: deque = field(default_factory=lambda: deque(maxlen=256))
    latest_tool: RunningStep | None = None
    task_titles: dict = field(default_factory=dict)
    active_task: tuple | None = None
    todo_title: tuple = ("", "")
    step_from_task: bool = False
    step: str = ""
    text: str = ""
    pulse: int = 0
    idle_poll: float | None = None
    sent_at: float = -math.inf
    previous: str = ""
    disabled: bool = False

    def task_step(self, token):
        if self.active_task == ("todo", ""):
            subject, active_form = self.todo_title
        else:
            subject, active_form = self.task_titles.get(self.active_task, ("", ""))
        return format_step("command", active_form, token) or format_step("command", subject, token)

    def observe_task(self, row, token):
        kind = row["hook_event_name"]
        if kind == "TaskCreated":
            key = ("task", row["task_id"])
            subject, active_form = self.task_titles.get(key, ("", ""))
            self.task_titles[key] = (subject or row["target"], active_form)
        elif kind == "TaskCompleted":
            if self.active_task == ("task", row["task_id"]):
                self.active_task = None
        elif row.get("tool_name") == "TodoWrite":
            if "tasks" not in row:
                return
            if self.active_task == ("todo", ""):
                self.active_task = None
            for task in row["tasks"]:
                if task.get("task_status") == "in_progress":
                    self.todo_title = (task.get("task_subject", ""), task.get("task_active_form", ""))
                    self.active_task = ("todo", "")
        elif task_id := row.get("task_id"):
            key = ("task", task_id)
            subject, active_form = self.task_titles.get(key, ("", ""))
            self.task_titles[key] = (row.get("task_subject", subject), row.get("task_active_form", active_form))
            if row.get("task_status") == "in_progress":
                self.active_task = key
            elif row.get("task_status") == "completed" and self.active_task == key:
                self.active_task = None
        if self.latest_tool and not self.latest_tool.described:
            label = self.task_step(token)
            if label or self.step_from_task:
                self.latest_tool.label = self.step = label
                self.step_from_task = bool(label)
        elif self.step_from_task:
            self.step = self.task_step(token)
            self.step_from_task = bool(self.step)

    def promote_action(self, elapsed):
        tool = self.latest_tool
        if tool and tool.action and not tool.label and elapsed > ACTION_DELAY:
            self.step = tool.label = tool.action
            self.step_from_task = False

    def observe_tool(self, row, token):
        self.text = ""
        kind = row["hook_event_name"]
        ident = row.get("tool_use_id") or row["tool_name"]
        label = describe_step(row, token)
        failed = kind == "PostToolUseFailure" or row.get("result") == "err"
        if kind == "PreToolUse":
            if self.latest_tool:
                self.promote_action(self.last - self.latest_tool.started)
            from_task = not label and row["tool_name"] == "Bash"
            if from_task:
                label = self.task_step(token)
            action = format_step("command", row.get("tool_action", ""), token) if from_task else ""
            tool = RunningStep(ident, self.last, label, not from_task, action)
            self.running.append(tool)
            self.latest_tool = tool
            if label:
                self.step = label
                self.step_from_task = from_task
            return

        tool = None
        for index, running in enumerate(self.running):
            if running.ident == ident:
                tool = running
                del self.running[index]
                break
        if tool is not None and tool is self.latest_tool:
            duration = row.get("duration_ms")
            elapsed = self.last - tool.started if duration is None else duration / 1000
            if not tool.described and label not in ("", "✗"):
                tool.label = label
                if not failed:
                    self.step = label
                    self.step_from_task = False
            else:
                self.promote_action(elapsed)
            self.latest_tool = None
        if self.step.startswith("✗"):
            return
        from_task = False
        if tool is None and row["tool_name"] == "Bash" and label in ("", "✗"):
            label = self.task_step(token)
            from_task = bool(label)
            if not label and row.get("duration_ms", 0) > ACTION_DELAY * 1000:
                label = format_step("command", row.get("tool_action", ""), token)
        if failed:
            self.step = "✗" + ((tool.label if tool else "") or label)[1:]
            self.step_from_task = False
        elif tool is None and label:
            self.step = label
            self.step_from_task = from_task

    def observe(self, row, token):
        self.last = row["_created_at"]
        self.pulse = (self.pulse + 1) % len(PULSE)
        kind = row["hook_event_name"]
        agent = row.get("agent_id")
        if kind == "SubagentStart":
            label = row.get("agent_type") or agent
            self.agents[agent] = "🤖 " + redact(label.replace(token, "<token>") if token else label)
        elif kind == "SubagentStop":
            self.agents.pop(agent, None)
        elif kind == "MessageDisplay":
            if not agent and "body" in row:
                self.text = row["body"]
        elif not agent and (kind in TASK or (kind in TOOL and row["tool_name"] in TASK_TOOLS)):
            if kind != "PostToolUseFailure" and row.get("result") != "err":
                self.observe_task(row, token)
            elif row.get("tool_name") in {"TaskUpdate", "TodoWrite"}:
                self.observe_tool(row, token)
        elif not agent and kind in TOOL and row["tool_name"] not in BACKGROUND_TOOLS:
            self.observe_tool(row, token)
        elif kind == "PostToolBatch" and not agent:
            self.text = ""

    def render(self, now, agent_count=0):
        if self.latest_tool:
            self.promote_action(now - self.latest_tool.started)
        quiet = now - self.last >= 120
        if self.text and not quiet:
            return self.text
        state = "💤" if quiet else PULSE[self.pulse]
        minutes = int((now - self.started) // 60)
        elapsed = tr("work.minutes", minutes=minutes) if minutes > 0 else ""
        details = "  ".join(part for part in (elapsed, self.step) if part)
        status = f"{state} {details}" if details else state
        suffix = f"  🤖 {agent_count}" if agent_count else ""
        limit = STATUS_LIMIT - len(suffix)
        if len(status) > limit:
            status = status[:limit - 1].rstrip() + "…"
        return status + suffix


def activity_batch(directory, session, generation, since, now, transcript, clean):
    rows = [row for row in read_events(directory / "activity-tools", session, generation, since=since, now=now)
            if row["_created_at"] > since]
    rows.extend(display_activity(directory / "activity", session, generation, since, now, clean))
    session_key = hashlib.sha256(session.encode()).hexdigest()[:16]
    for path in (directory / "activity").glob(f"*-{session_key}-*.stop.json"):
        try:
            if path.stat().st_size > 65536:
                continue
            row = json.loads(path.read_bytes())
            if (isinstance(row, dict) and row.get("hook_event_name") == "Stop"
                    and row.get("session_id") == generation and row.get("_kzc_id") == session
                    and not row.get("agent_id") and row.get("transcript_path") == transcript
                    and isinstance(row.get("_bridge_event_id"), str) and EVENT_ID_RE.fullmatch(row["_bridge_event_id"])
                    and type(row.get("_created_at")) in {int, float}
                    and since < row["_created_at"] <= now):
                marker = {key: row[key] for key in ("_created_at", "_bridge_event_id", "hook_event_name", "transcript_path")}
                if isinstance(row.get("turn_id"), str):
                    marker["turn_id"] = row["turn_id"][:256]
                rows.append(marker)
        except (OSError, ValueError, RecursionError):
            continue
    return sorted(rows, key=lambda row: row["_created_at"])


class WorkActivity:
    def __init__(self, bridge, clean):
        self.bridge = bridge
        self.clean = clean
        self.turns = {}
        self.cursors = {}
        self.background_agents = {}
        self.tasks = {}
        self.task_titles = {}
        self.scan_signatures = {}
        self.cleanup = json.loads(bridge.state.get_setting("work_card_messages") or "{}")
        self.last_cleanup = -math.inf
        self.last_sent = -math.inf
        self.owner_at: dict[str, int] = {}
        self.emoji_refused = False
        self.bot_at: dict[str, dict[int | None, int]] = {}
        self.general_owner_at = 0

    def record_owner_message(self, sid, *, general=False):
        stamp = time.monotonic_ns()
        if sid:
            self.owner_at[sid] = stamp
            # 08.12: a session gets its own topic once the owner talks to it.
            key = f"topic_wanted:{sid}"
            if self.bridge.state.get_setting(key) != "1":
                self.bridge.state.set_setting(key, "1")
        if general:
            self.general_owner_at = stamp

    def record_bot_message(self, sid, *, thread_id=None):
        self.bot_at.setdefault(sid, {})[thread_id] = time.monotonic_ns()

    async def remove_legacy_cards(self, bot):
        for token, address in list(self.cleanup.items()):
            try:
                if address[1]:
                    with self.bridge.outbound.activity_slot():
                        await bot.delete_message(chat_id=address[0], message_id=address[1])
            except BadRequest as exc:
                if "not found" not in str(exc).lower():
                    try:
                        with self.bridge.outbound.activity_slot():
                            await bot.edit_message_text(chat_id=address[0], message_id=address[1],
                                                        text=tr("work.ended"), reply_markup=None)
                    except BadRequest as fallback:
                        if not any(text in str(fallback).lower() for text in ("not modified", "not found")):
                            continue
                    except TelegramError:
                        continue
            except TelegramError:
                continue
            del self.cleanup[token]
            self.bridge.state.set_setting("work_card_messages", json.dumps(self.cleanup))

    def session_agents(self, sid, generation, turn):
        agents = self.background_agents.get((sid, generation), {}).copy()
        if turn:
            agents.update(turn.agents)
        return list(agents.values())

    def observe_stop(self, sid, generation, stamp, row):
        turn = self.turns.get(sid)
        turn_id = row.get("turn_id")
        if (not turn or turn.generation != generation or turn.last > stamp
                or (turn_id and turn.turn_id and turn.turn_id != turn_id)):
            return
        self.turns.pop(sid)
        if turn.agents:
            agents = self.background_agents.setdefault((sid, generation), {})
            agents.update(turn.agents)

    async def tick(self, bot):
        bridge = self.bridge
        now = time.time()
        if self.cleanup and now - self.last_cleanup >= 10:
            self.last_cleanup = now
            await self.remove_legacy_cards(bot)
        if not bridge.registry_available or bridge.registry_suspended or bridge.muted():
            for turn in self.turns.values():
                turn.idle_poll = None
            return
        owners = bridge.live_owners or {}
        for jobs in (self.background_agents, self.tasks, self.task_titles):
            for key in list(jobs):
                if (owners.get(key[0], {}).get("claude") or {}).get("sessionId") != key[1]:
                    del jobs[key]
        for sid in self.cursors.keys() - owners.keys():
            self.scan_signatures.pop(sid, None)
            self.cursors.pop(sid, None)
            self.turns.pop(sid, None)
        directory = bridge.config.data_dir
        # Producers publish through rename. Unchanged directory mtimes avoid
        # repeatedly opening the tail of every active session on idle polls.
        mtimes = []
        for name in ("activity-tools", "activity"):
            try:
                mtimes.append((directory / name).stat().st_mtime_ns)
            except FileNotFoundError:
                mtimes.append(0)
        # Pin the timestamps before the read cutoff, including after legacy cleanup.
        now = time.time()
        floor = max(bridge.work_discard_before, now - ACTIVITY_MAX_AGE)
        ready = []
        for sid, info in list(owners.items()):
            claude = info.get("claude") or {}
            generation = claude.get("sessionId")
            if not generation:
                continue
            cursor_gen, cursor = self.cursors.get(sid, (generation, floor))
            stopped = float(bridge.state.get_setting(f"display_previous_stop:{sid}:{generation}") or 0)
            since = max(floor, stopped, cursor if cursor_gen == generation else floor)
            signature = (*mtimes, generation, claude.get("transcript"))
            rows = []
            if signature != self.scan_signatures.get(sid):
                rows = await asyncio.to_thread(activity_batch, directory, sid, generation,
                                               since, now, claude.get("transcript"), self.clean)
                self.scan_signatures[sid] = signature
                # The recovery watcher can consume a Stop while the spool is read.
                stopped = float(bridge.state.get_setting(f"display_previous_stop:{sid}:{generation}") or 0)
                rows = [row for row in rows if row["_created_at"] > stopped]
            turn = self.turns.get(sid)
            if turn and (turn.generation != generation or turn.last < bridge.work_discard_before
                         or (turn.last < floor and not claude_is_free(claude)
                             and claude.get("status") not in {"busy", "waiting"})):
                self.turns.pop(sid)
                turn = None
            turn_floor = since
            for row in rows:
                stamp, turn_id = row["_created_at"], row.get("turn_id") or ""
                kind = row["hook_event_name"]
                if kind == "UserPromptSubmit":
                    if row.get("agent_id"):
                        continue
                    self.observe_stop(sid, generation, stamp, {})
                    turn = None
                    turn_floor = stamp
                    # Prompt hooks can precede the registry's first busy snapshot.
                if kind == "Stop":
                    turn_floor = stamp
                    self.observe_stop(sid, generation, stamp, row)
                    turn = self.turns.get(sid)
                    continue
                if kind in TASK:
                    tasks = self.tasks.setdefault((sid, generation), set())
                    if kind == "TaskCreated":
                        tasks.add(row["task_id"])
                    else:
                        tasks.discard(row["task_id"])
                        if not turn:
                            continue
                if kind == "SubagentStop":
                    background = self.background_agents.get((sid, generation), {})
                    agent = row.get("agent_id")
                    known_background = background.pop(agent, None)
                    if not turn:
                        continue
                    if (not known_background and agent not in turn.agents
                            and turn_id and turn.turn_id and turn_id != turn.turn_id):
                        continue
                if (turn and turn_id and turn.turn_id and turn_id != turn.turn_id
                        and not row.get("agent_id") and kind not in TASK):
                    self.observe_stop(sid, generation, stamp, {})
                    turn_floor = stamp
                    turn = None
                if turn is None:
                    started = max(turn_floor, row.get("started", stamp))
                    if claude.get("status") == "busy":
                        try:
                            busy_since = float(claude.get("statusUpdatedAt", 0)) / 1000
                        except (TypeError, ValueError):
                            busy_since = 0
                        if turn_floor <= busy_since <= started:
                            started = busy_since
                    titles = self.task_titles.setdefault((sid, generation), {})
                    turn = self.turns[sid] = WorkTurn(generation, turn_id, started, stamp, task_titles=titles)
                elif not turn.turn_id:
                    turn.turn_id = turn_id
                turn.observe(row, bridge.config.telegram_bot_token)
            self.cursors[sid] = (generation, rows[-1]["_created_at"] if rows else since)
            if turn is None:
                continue
            waiting = bridge._waiting_for_owner(sid, claude)
            if waiting or getattr(bridge, "registry_failures", 0) or not claude_is_free(claude):
                turn.idle_poll = None
            elif turn.idle_poll is None:
                turn.idle_poll = bridge.registry_polled_at
            elif turn.idle_poll != bridge.registry_polled_at:
                self.observe_stop(sid, generation, now, {})
                continue
            if not waiting and claude.get("status") == "busy":
                ready.append((sid, turn))
        # The chat-wide draft allowance goes to the least recently served turn.
        # A quiet turn that does not need a refresh leaves it to the next one.
        for sid, turn in sorted(ready, key=lambda pair: pair[1].sent_at):
            if monotonic() - self.last_sent < 1.5:
                break
            if await self.show(bot, sid, turn, now):
                return sid

    async def show(self, bot, sid, turn, now):
        if turn.disabled or now - turn.started < 5 or sid not in self.bot_at:
            return
        bridge = self.bridge
        chat = bridge.config.allowed_user_id
        thread = bridge._activity_thread(chat, sid)

        def current():
            owner = ((bridge.live_owners or {}).get(sid, {}).get("claude") or {})
            owner_at = self.owner_at.get(sid, 0)
            if thread is None:
                # General is shared by sessions without a topic.
                owner_at = max(owner_at, self.general_owner_at)
            # A General receipt cannot anchor a draft in a session topic.
            # 08.12: kept on purpose. A draft right after the owner's message
            # makes Telegram jump into its reply layout; removing the anchor
            # brought the jump back within an hour. Narration between tool
            # calls now reaches Telegram, so the anchor appears early in a turn.
            return (self.bot_at[sid].get(thread, 0) > owner_at
                    and bridge._activity_thread(chat, sid) == thread
                    and self.turns.get(sid) is turn and owner.get("status") == "busy"
                    and owner.get("sessionId") == turn.generation and bridge.registry_available
                    and not bridge.registry_suspended and not bridge.muted()
                    and bridge.state.owner_chat() == bridge.config.allowed_user_id
                    and not bridge.state.get_setting(f"waiting_card_id:{sid}")
                    and bridge.state.get_setting("delivery_paused") != "1"
                    and bridge.state.work_view_enabled()
                    and turn.last > float(bridge.state.get_setting(
                        f"display_previous_stop:{sid}:{turn.generation}") or 0))

        if not current():
            return
        agent_count = len(self.session_agents(sid, turn.generation, turn))
        agent_count += len(self.tasks.get((sid, turn.generation), ()))
        body = turn.render(now, agent_count)
        emoji = None if self.emoji_refused else getattr(bridge.config, "pulse_emoji_id", None)
        if emoji and body != turn.text and body[:1] in PULSE:
            # 08.12: the owner's animated Claude spinner replaces the static
            # frame; a fixed placeholder keeps the pulse from forcing updates.
            body = PULSE_PLACEHOLDER + body[1:]
        elapsed = monotonic() - turn.sent_at
        if elapsed < 1.5 or (body == turn.previous and elapsed < 18):
            return
        address = {"message_thread_id": thread} if thread is not None else {}
        data = {"chat_id": chat, "draft_id": turn.draft_id, "text": body, **address}
        if body != turn.text:
            # 07.12: the owner could not tell the status line from a message.
            # A quote bar with italics marks it as "not a message"; the typed
            # answer itself stays plain text.
            length = len(body.encode("utf-16-le")) // 2
            data["entities"] = [MessageEntity(MessageEntity.BLOCKQUOTE, 0, length),
                                MessageEntity(MessageEntity.ITALIC, 0, length)]
            if emoji and body.startswith(PULSE_PLACEHOLDER):
                data["entities"].append(MessageEntity(MessageEntity.CUSTOM_EMOJI, 0, PULSE_PLACEHOLDER_UNITS,
                                                      custom_emoji_id=emoji))

        async def send():
            method = getattr(bot, "send_message_draft", None)
            if method is not None:
                return await method(**data)
            return await bot._post("sendMessageDraft", data=data)

        try:
            with bridge.outbound.activity_slot():
                result = await bridge.outbound.guarded_call(
                    send,
                    endpoint="sendMessageDraft", data={"chat_id": chat}, guard=current)
        except ActivityFrameSkipped:
            return
        except BadRequest as exc:
            if emoji and not self.emoji_refused:
                # The animated star is decoration: without Premium on the bot
                # owner's account Telegram refuses it. Keep the status line.
                self.emoji_refused = True
                log.warning("Animated status star refused, using the plain one: %s", exc)
                return
            turn.disabled = True
            log.warning("Status line refused for this turn: %s", exc)
            return
        except Exception as exc:
            turn.disabled = True
            log.warning("Status line stopped for this turn: %s", type(exc).__name__)
            return
        if result is not None:
            self.last_sent = turn.sent_at = monotonic()
            turn.previous = body
            return True
