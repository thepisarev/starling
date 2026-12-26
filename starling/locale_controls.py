"""Session controls, queues and interactive replies."""

EN = {
    "bridge.display.parser_ok": "MessageDisplay parser self-check passed.",
    "bridge.display.parser_failed": "MessageDisplay parser self-check failed.",
    "bridge.display.version": "{session} · Claude Code {version} · consecutive turns without parsed MessageDisplay: {missing}/{threshold} · tool turns without parsed events: {tools}/{threshold}",
    "bridge.display.version_pending": "Waiting for the Claude Code version from a live transcript.",
    "bridge.display.tool_warning": "Claude Code {version} used tools in three turns without a readable tool event. Work cards may be incomplete.",
    "bridge.display.upgrade_warning": "After the Claude Code update to {version}, recovery and cards are unavailable. The bridge continues to deliver from the transcript.",
    "bridge.action.cancel": "Cancel",
    "bridge.action.unknown": "Unknown action or expired button.",
    "bridge.audit.ambiguous_arguments": "ambiguous slash-command arguments",
    "bridge.audit.ambiguous_command": "ambiguous slash-command audit record",
    "bridge.audit.ambiguous_result": "ambiguous local model command result",
    "bridge.audit.command_mismatch": "command mismatch: expected /{expected_kind}, recorded /{actual}",
    "bridge.audit.corrupt": "transcript audit is corrupt: {exc}",
    "bridge.audit.corrupt_unknown": "Status unknown. Check /context. Transcript audit is corrupt: {exc}",
    "bridge.audit.invalid_control": "invalid complete JSONL control record",
    "bridge.audit.invalid_offset": "invalid slash command audit offset",
    "bridge.audit.invalid_result": "invalid complete JSONL model result",
    "bridge.audit.multiple_commands": "multiple slash commands recorded: /{first} and /{actual}. Result is ambiguous",
    "bridge.audit.no_command": "Command not recorded. Status unknown. Check /context.",
    "bridge.audit.no_model_record": "Claude didn't record a verifiable /model command after the card appeared. Result unknown",
    "bridge.audit.no_record": "Claude didn't record a verifiable slash command within 5 seconds. Result unknown",
    "bridge.audit.no_transcript": "no safe transcript available to verify the slash command",
    "bridge.audit.truncated_control": "transcript was truncated during control audit",
    "bridge.audit.truncated_model": "transcript was truncated during model audit",
    "bridge.audit.unexpected_command": "command mismatch: expected /{kind}, recorded /{actual}",
    "bridge.audit.unexpected_model_command": "command mismatch: expected /model, recorded /{actual}",
    "bridge.audit.unknown_marker": "unknown",
    "bridge.audit.unsafe_transcript": "saved transcript is no longer safe to use",
    "bridge.audit.value_mismatch": "Recorded slash command has a different value. Status unknown. Check /context.",
    "bridge.audit.wrong_model": "recorded /model refers to a different model. Selection ignored",
    "bridge.capture.empty": "Terminal is empty.",
    "bridge.screen.refresh": "🔄 Refresh",
    "bridge.screen.close": "Close",
    "bridge.capture.failed": "Couldn't read terminal: {exc}",
    "bridge.card.truncated": (
        "\n"
        "… Open tmux for the full request."
    ),
    "bridge.compact.too_long": "Compaction instructions exceed 3,000 characters.",
    "bridge.context.no_data": "Claude hasn't sent status line data yet. Send a message to the session or try /context in a few seconds.",
    "bridge.control.already_accepted": "Command already accepted. See /queue for status.",
    "bridge.control.busy": "Claude is working. Wait for the reply or use /x.",
    "bridge.control.check_context": "Command result unconfirmed. Check /context or /cap.",
    "bridge.control.compacting": "Compaction already in progress.",
    "bridge.control.link_done": "/{command} done{result}",
    "bridge.control.link_failed": "/{command} was not run: {reason}",
    "bridge.control.waits_for_idle": "Claude is working. The command waits for the end of the turn; messages go through.",
    "bridge.control.confirm_failed": "Couldn't confirm /{kind}: {detail}",
    "bridge.control.cursor_failed": "Couldn't return to the input field: {exc}",
    "bridge.control.cursor_restored": "Input field focused. Messages can be sent.",
    "bridge.control.interrupt_failed": "Couldn't interrupt: {exc}",
    "bridge.control.interrupted": "Current Claude turn interrupted.",
    "bridge.control.interrupt_idle": "Nothing is running in this session.",
    "bridge.control.interrupt_unproven": "The stop key was sent, but the turn has not ended yet. See /cap.",
    "bridge.control.invalid_command": "Invalid control command.",
    "bridge.control.invalid_key": "Invalid control key.",
    "bridge.control.key_failed": "Couldn't send {tui_key_labels}: {exc}",
    "bridge.control.key_queued": "Keypress queued until the current send finishes.",
    "bridge.control.no_transcript": "no safe transcript available. Slash command wasn't sent",
    "bridge.control.paused": "Delivery paused. Use /on.",
    "bridge.control.pending_reply": "This session is waiting for Claude's reply.",
    "bridge.control.retry_when_free": "Waiting for the dialog to close or the input field to clear. Will retry automatically.",
    "bridge.control.retrying": "{detail} Command queued for automatic retry.",
    "bridge.control.state_changed": "Claude's state changed. Command wasn't sent.",
    "bridge.control.timeout": "Claude didn't confirm the command within 15 seconds. Status unknown. Check /context.",
    "bridge.control.tui_busy": "Claude's terminal shows work in progress. Command wasn't sent.",
    "bridge.control.unconfirmed": "result unconfirmed",
    "bridge.control.no_answer_in_time": "Claude did not answer in time.",
    "bridge.control.unconfirmed_notice": (
        "⚠️ /{control_kind} sent, but the result is unconfirmed: {detail}\n"
        "Queue resumed. Check /context."
    ),
    "bridge.effort.invalid": "Invalid effort level.",
    "bridge.effort.mismatch": "Claude reported a different effort level. Change unconfirmed.",
    "bridge.effort.picker": (
        "Current effort: {current}\n"
        "\n"
        "Choose a level:"
    ),
    "bridge.effort.selected": "✅ Effort set to {value} and saved as the default for new sessions.",
    "bridge.effort.unknown": "unknown",
    "bridge.effort.usage": "Effort levels: low, medium, high, xhigh, max.",
    "bridge.file.outside_workspace": "file must be in the selected session's working directory",
    "bridge.file.send_failed": "Couldn't send file: {exc}",
    "bridge.file.too_large": "file exceeds the Telegram bridge limit",
    "bridge.file.usage": "Usage: /file path/to/file",
    "bridge.forward.author": "[forwarded from: {name}]\n",
    "bridge.forward.hidden": "[forwarded, author hidden]\n",
    "bridge.health.cloud": "Telegram cloud",
    "bridge.health.failed": "Diagnostics failed: {exc}",
    "bridge.health.no_voice": "transcription not configured",
    "bridge.health.off": "off",
    "bridge.health.on": "on",
    "bridge.health.overview": (
        "{bridge_name} bridge\n"
        "Sessions: {active}/8 active, {busy} busy\n"
        "Free disk space: {disk} GB\n"
        "Pending hook events: {pending_events}\n"
        "Telegram: {muted}\n"
        "Attachments: up to {limit} MB via {api}\n"
        "Voice: {voice}\n"
        "Forward photos, videos, and files to this bot."
    ),
    "bridge.display.status": "/recovery {mode} · MessageDisplay mismatches: {count}",
    "bridge.display.recovered": "recovered: Claude Code did not write this to the transcript",
    "bridge.help.commands": (
        "{bridge_name} commands\n"
        "\n"
        "/sessions — choose a live session\n"
        "/projects or /new — start a session\n"
        "/resume — resume a Claude session\n"
        "/rename NAME — rename the session\n"
        "/status — show session status\n"
        "/context — show model, effort, and context use\n"
        "/history [full] — browse session history\n"
        "/model [model] — show or change the model\n"
        "/effort [level] — show or change effort\n"
        "/compact [instructions] — compact context\n"
        "/x or /esc — interrupt the current turn (Esc)\n"
        "/btw question — ask aside while Claude works\n"
        "/cap — terminal screen with keys (also /capture, /keys)\n"
        "/file PATH — download a workspace file\n"
        "/inbox — collect files without starting a turn\n"
        "/queue — view queued attachments and retry delivery\n"
        "/recovery on|off — restore missing replies (default off)\n"
        "/settings — live work, session topics, topic sidebar and bottom session keyboard\n"
        "/off — pause Telegram delivery\n"
        "/on — resume delivery and catch up\n"
        "/stop — stop the session after confirmation\n"
        "/health — check the bridge and server\n"
        "/cancel — cancel Claude's question\n"
        "\n"
        "{note}Text, voice messages, photos, and documents go to the selected session. Reply to a message to use its original session."
    ),
    "bridge.history.busy": "working",
    "bridge.history.context": " · context {percentage}%",
    "bridge.history.controls": "History controls:",
    "bridge.history.empty": "No text messages in this part of the transcript.",
    "bridge.history.full": " · full history",
    "bridge.history.idle": "waiting",
    "bridge.history.invalid_page": "Invalid history page.",
    "bridge.history.model_effort": " · {model} · effort {effort}",
    "bridge.history.newer": "Newer →",
    "bridge.history.older": "← Older",
    "bridge.history.open_failed": "Couldn't open session: {exc}",
    "bridge.history.page": (
        "\n"
        "History: page {page}{full}"
    ),
    "bridge.history.resume": "▶️ Resume session",
    "bridge.history.screen": "Current screen",
    "bridge.history.show_again": "Show again",
    "bridge.history.state": (
        "{title}\n"
        "Status: {status}"
    ),
    "bridge.history.stopped": "stopped",
    "bridge.history.transcript_missing": (
        "{title}\n"
        "\n"
        "This older session stopped before its transcript link was saved. Open project history with /resume."
    ),
    "bridge.history.you": "You",
    "bridge.inbox.answer_first": "Answer Claude's question or use /cancel before sharing the folder.",
    "bridge.inbox.collect_button": "Collect files",
    "bridge.inbox.collect_mode": "collect files without sending them to Claude",
    "bridge.inbox.empty_folder": "Folder is empty: {folder}",
    "bridge.inbox.file_count": "Files: {count}",
    "bridge.inbox.no_batch": "no batch yet — use /inbox on",
    "bridge.inbox.no_live": "No live Claude sessions. Try /sessions or /resume.",
    "bridge.inbox.overview": (
        "Session inbox:\n"
        "{folder_line}\n"
        "Files: {count}. Mode: {mode}.\n"
        "/inbox on — collect files · /inbox off — send individually · /inbox send — share the folder path once"
    ),
    "bridge.inbox.resume_button": "Send files to Claude again",
    "bridge.inbox.send_button": "Share folder with Claude",
    "bridge.inbox.send_mode": "send each file to Claude in a separate turn",
    "bridge.inbox.start_first": "No active batch. Use /inbox on, add files, then use /inbox send.",
    "bridge.inbox.usage": "Usage: /inbox · /inbox on · /inbox off · /inbox send",
    "bridge.keys.overview": (
        "Terminal controls → {title}\n"
        "Each tap sends one key. Use /cap to check the screen first."
    ),
    "bridge.keys.unavailable": "Controls unavailable: {exc}",
    "bridge.mcp.answered": "Answer sent to the MCP server.",
    "bridge.mcp.answered_elsewhere": "Request already answered elsewhere.",
    "bridge.mcp.denied": "MCP request denied.",
    "bridge.mcp.expired": "MCP request expired.",
    "bridge.mcp.send_failed": "Couldn't send MCP answer: {exc}",
    "bridge.message.bridge_off": "Telegram bridge is off. Use /on to enable it.",
    "bridge.message.unreadable": "Telegram delivered this message without text. The Bot API server may not support its formatting. Send plain text or a screenshot.",
    "bridge.modal.close_failed": "Couldn't close the dialog: {exc}",
    "bridge.model.already_switched": "✅ Already switched to {expected_target}.",
    "bridge.model.cancelled": "Model switch canceled. Current model kept.",
    "bridge.model.confirm_card": (
        "{title} · Confirm model switch\n"
        "\n"
        "Switch to {target}? The next reply will be slower as the new model reads the full history."
    ),
    "bridge.model.confirm_failed": "Couldn't confirm model switch: {detail}",
    "bridge.model.conflicting_notices": "Conflicting notifications. Status unknown. Check /context.",
    "bridge.model.dialog_changed": "a newer dialog is already asking to switch to {current_target}",
    "bridge.model.dialog_missing": "couldn't find the exact model confirmation dialog",
    "bridge.model.invalid": "Invalid model.",
    "bridge.model.invalid_choice": "Invalid model selection.",
    "bridge.model.invalid_session": "Claude returned an invalid session ID",
    "bridge.model.keep_button": "Keep current model",
    "bridge.model.missing_result": "Claude closed the dialog without recording a verifiable result within 15 seconds.",
    "bridge.model.next_reply": (
        "{result}\n"
        "The new model takes effect on the next reply."
    ),
    "bridge.model.no_credits": "Fable is unavailable. This account has no usage credits configured.",
    "bridge.model.no_dialog": "Claude didn't record /model or show a matching confirmation dialog within 5 seconds. Status unknown",
    "bridge.model.other": "another model",
    "bridge.model.picker": (
        "Current model: {current}\n"
        "\n"
        "Choose an alias or send /model <alias-or-model-id>."
    ),
    "bridge.model.saved_default": (
        "\n"
        "Claude also saved it as the default for new sessions."
    ),
    "bridge.model.status_detail": "the status line shows a different model",
    "bridge.model.status_mismatch": "Claude reported success, but the status line shows a different model. Current model unknown. Check /context.",
    "bridge.model.success": "✅ {line}{suffix}",
    "bridge.model.switch_button": "Switch to {target}",
    "bridge.model.unavailable": "This model is unavailable on this account.",
    "bridge.model.unchanged": "Claude kept the current model.",
    "bridge.model.unconfirmed": "Claude reported a different model. Requested model unconfirmed.",
    "bridge.model.unknown": "unknown",
    "bridge.model.unknown_state": "Claude reported success, but {detail}. Current model unknown. Check /context.",
    "bridge.model.unsafe_target": "Claude showed an unsafe model name",
    "bridge.model.usage": "Use /model opus, /model fable, /model sonnet, or a full model ID.",
    "bridge.model.wait_confirmation": "Claude is waiting for explicit confirmation. No keys were sent automatically.",
    "bridge.model.wrong_target": "the confirmation dialog refers to a different model",
    "bridge.permission.already_answered": "This request was answered elsewhere.",
    "bridge.permission.decision_failed": "Couldn't send decision: {exc}",
    "bridge.permission.denied": "Action denied.",
    "bridge.permission.expired": "Permission request expired. The action is still blocked.",
    "bridge.permission.granted": "Action allowed once.",
    "bridge.permission.prompt_failed": "This exact action is allowed once in the next 15 minutes. Ask Claude to retry. The instructions couldn't be delivered.",
    "bridge.permission.request_again": "Decision published. The hook hasn't confirmed the grant yet. If the hook has already exited, request the action again.",
    "bridge.permission.retry_after_window": "Decision published. The hook hasn't confirmed the grant yet. Once the window closes, retry the exact action from this card.",
    "bridge.permission.retry_queued": "This exact action is allowed once in the next 15 minutes. Retry instructions queued for Claude.",
    "bridge.project.folder_gone": "The folder for project “{project}” no longer exists.",
    "bridge.project.missing": "Project “{project}” wasn't found. Open /projects.",
    "bridge.project.outside_workspace": "Choose a folder in ~/workspaces or ~/worktrees.",
    "bridge.quarantine.attachment": "[attachment]",
    "bridge.quarantine.card": (
        "⚠️ Message #{update_id} was quarantined after repeated failures.\n"
        "{content}\n"
        "Full message: /queue\n"
        "Retry: /queue retry {update_id}\n"
        "Messages without a saved destination go to the current session on retry."
    ),
    "bridge.quarantine.document": "Full contents of message #{update_id}",
    "bridge.quarantine.missing": "No quarantined message with that number, or a retry is already pending.",
    "bridge.quarantine.pending": "Message #{update_id} is waiting for a retry.",
    "bridge.quarantine.retry_saved": "Retry queued. The original message is saved.",
    "bridge.quarantine.retry_unavailable": "Retry unavailable. The message is still in quarantine.",
    "bridge.quarantine.retry_usage": "To retry a saved message, send /queue retry NUMBER.",
    "bridge.question.answered": "Answer sent to Claude.",
    "bridge.question.answered_tmux": "This question was already answered in tmux.",
    "bridge.question.cancel_outdated": "Couldn't match this reply to a pending question. Reply to the latest card with /cancel.",
    "bridge.question.cancel_which": "Which question should be canceled? Reply to its card with /cancel.",
    "bridge.question.cancelled": "Question canceled.",
    "bridge.question.choose_option": "Choose an option",
    "bridge.question.expired": "Claude's question changed or expired.",
    "bridge.question.invalid": "Invalid question from Claude.",
    "bridge.question.invalid_id": "invalid question event id",
    "bridge.question.invalid_payload": "invalid question payload",
    "bridge.question.invalid_record": "invalid question",
    "bridge.question.json_prompt": "Reply with one JSON object matching the schema to answer in “{title}”. Example: {{\"field\": \"value\"}}. Use /cancel to decline.",
    "bridge.question.multiple": (
        "{text}\n"
        "\n"
        "To select several options, list them in a text reply."
    ),
    "bridge.question.none": "No pending question from Claude.",
    "bridge.question.none_card": "No pending question for this card.",
    "bridge.question.none_session": "No pending question for this session.",
    "bridge.question.ordinal": "Question {index}",
    "bridge.question.outdated": "This question changed or closed. Reply to the latest card.",
    "bridge.question.send_failed": "Couldn't send answer: {exc}",
    "bridge.question.text_button": "Answer in text",
    "bridge.question.text_prompt": "Reply to this message to send your answer to “{title}”. Use /cancel to cancel the question.",
    "bridge.question.unmatched": "Couldn't match this reply to a current question or session. Reply to the latest card.",
    "bridge.question.unrecognized": "Couldn't recognize that answer.",
    "bridge.question.which": "Which question are you answering? Pending: {titles}. Reply to the relevant question card.",
    "bridge.queue.why": "Why isn’t it sending?",
    "bridge.queue.diagnostic.session": "Queue for {title}",
    "bridge.queue.diagnostic.incoming": "To Claude: {count} waiting since {since}.\n{reason}",
    "bridge.queue.diagnostic.outgoing": "To Telegram: {count} waiting since {since}.\n{reason}",
    "bridge.queue.diagnostic.empty": "This session’s queue is empty.",
    "bridge.queue.diagnostic.probe_button": "Try sending",
    "bridge.queue.diagnostic.clear_button": "Remove from queue",
    "bridge.queue.diagnostic.probe_started": "The bridge will try the current queue again.",
    "bridge.queue.diagnostic.changed": "The queue has changed. Check /status or /queue again.",
    "bridge.queue.diagnostic.composer": "Claude is waiting for input or has an open dialog. Close the dialog or clear the draft in the terminal, then try sending.",
    "bridge.queue.diagnostic.journal": "The bridge is waiting for Claude’s journal so it can verify delivery.",
    "bridge.queue.diagnostic.uncertain": "Claude may have accepted the first message. Check the terminal before resending. Open /queue to confirm that it arrived.",
    "bridge.queue.diagnostic.claude_queued": "Claude has queued the first message itself. The bridge is waiting for confirmation.",
    "bridge.queue.diagnostic.inserting": "The bridge is waiting for confirmation from Claude.",
    "bridge.queue.diagnostic.failed": "The bridge could not deliver a message. {reason}",
    "bridge.queue.diagnostic.no_recipient": "The bridge is waiting to identify the session for the reply.",
    "bridge.queue.diagnostic.stopped": "The session is stopped or unavailable. Use /resume to reopen the conversation.",
    "bridge.queue.diagnostic.inbox": "Inbox mode is holding these messages. Use /inbox to manage them.",
    "bridge.queue.diagnostic.question": "The bridge is still applying the answer to Claude’s question.",
    "bridge.queue.diagnostic.download": "Waiting for the first attachment or its transcription.",
    "bridge.queue.diagnostic.pending": "Waiting for the next delivery attempt.",
    "bridge.queue.diagnostic.outgoing_paused": "The bridge paused delivery to Telegram after detecting a flood. Use /resume to resume delivery.",
    "bridge.queue.diagnostic.outgoing_unknown": "Telegram did not confirm receipt. Check the chat before retrying.",
    "bridge.queue.diagnostic.outgoing_failed": "The bridge could not send a file to Telegram.",
    "bridge.queue.already_empty": "Queue is already empty.",
    "bridge.queue.bridge_off": "Bridge is off. Message queued.",
    "bridge.queue.clear_button": "Clear queue",
    "bridge.queue.clear_confirm": "Remove {waiting} messages from the queue? Files will stay on disk.",
    "bridge.queue.cleared": "Queue cleared. Files are still on disk.",
    "bridge.queue.decision_saved": "Decision saved. See /queue for status.",
    "bridge.queue.empty_attachments": "Attachment queue is empty.",
    "bridge.queue.group": (
        "📎 Queued: {waiting} → {group}\n"
        "{names}"
    ),
    "bridge.queue.handled": "Already handled.",
    "bridge.queue.no_ack": "Claude did not acknowledge this exact prompt through UserPromptSubmit; acceptance is unproven",
    "bridge.queue.on_hint": (
        "{text}\n"
        "Delivery paused. Use /on."
    ),
    "bridge.queue.outgoing": "Outgoing messages: {parts}.",
    "bridge.queue.outgoing_paused": "Outgoing messages: {parts}. Delivery paused. Use /resume.",
    "bridge.queue.paused_saved": "Delivery paused. Use /on to send queued messages.",
    "bridge.queue.pick_live": "The destination session stopped. Choose a live session in /sessions.",
    "bridge.queue.pick_other": "Choose another live session in /sessions, then tap again.",
    "bridge.queue.retained_controls": "Control commands ({retained}: {controls}) stayed in their original session, {old} ({session_id}). See /queue for details.",
    "bridge.queue.saved": "Queue saved.",
    "bridge.queue.session_changed": "Session changed during the check. The queue is saved.",
    "bridge.queue.source_live": "The original session is live again. Tap Send now.",
    "bridge.duplicate.notice": "The conversation “{title}” is open in two sessions, so its replies do not reach Telegram. Stop the extra one with starling stop and its ID:\n{sessions}",
    "bridge.queue.duplicate": "This conversation is open in two sessions. The message is saved and will be delivered once the extra session is stopped.",
    "bridge.queue.stopped": "Session stopped. The queue is saved. You can forward it to the current session.",
    "bridge.queue.wait_answer": "Your answer is still being processed. Wait for confirmation before moving the queue.",
    "bridge.reply.no_text": "[reply to a message without text]\n",
    "bridge.reply.path": "[reply to: {item}]\n",
    "bridge.reply.quote": "[reply to: “{quoted}”]\n",
    "bridge.resume.apply_failed": "Couldn't apply selection: {exc}",
    "bridge.resume.cancelled": "Canceled. Your message is still in Claude's input field.",
    "bridge.resume.conversation": "Conversation resumed. Waiting message sent.",
    "bridge.resume.full": "Continuing with the full session.",
    "bridge.resume.invalid": "Invalid resume option.",
    "bridge.resume.new": "New conversation started. Waiting message sent.",
    "bridge.resume.summary": "Continuing from the session summary.",
    "bridge.screen.unavailable": "Screen preview unavailable. Use /cap.",
    "bridge.session.already_stopped": "session already stopped",
    "bridge.session.deselected": "Session is already deselected.",
    "bridge.session.error": "Error: {exc}",
    "bridge.session.invalid": "Invalid session.",
    "bridge.session.ready": "Session ready and selected: {generated_title}",
    "bridge.session.select_first": "Choose a session with /sessions first.",
    "bridge.session.start_failed": "Couldn't start session: {exc}",
    "bridge.session.start_interrupted": "session {session_id} stopped during startup",
    "bridge.session.stop_failed": "Couldn't stop session: {exc}",
    "bridge.session.stop_success": "Session stopped. Working files are saved. Choose a session with /sessions or continue this one with /resume.",
    "bridge.session.stopped_detail": "session stopped",
    "bridge.session.transcript_gone": "Session stopped and its transcript is unavailable. Open /resume.",
    "bridge.status.context": (
        "\n"
        "Context: {percentage}%"
    ),
    "bridge.settings.title": "Settings",
    "bridge.settings.live": "Show work live",
    "bridge.settings.topics": "Session topics",
    "bridge.settings.sidebar": "Topic sidebar",
    "bridge.settings.keyboard": "Bottom session keyboard",
    "bridge.settings.keyboard_off": "Session keyboard hidden.",
    "bridge.settings.cloud_error": "Could not reach Telegram settings. Try again.",
    "bridge.work_view.usage": "Use /v, /v on or /v off.",
    "bridge.work_view.all_on": "Work view enabled for all current and future sessions.",
    "bridge.work_view.all_off": "Work view disabled for all current and future sessions.",
    "bridge.status.not_running": "not running",
    "bridge.status.overview": (
        "{title}\n"
        "systemd: {service}\n"
        "Claude: {claude}\n"
        "RAM: {memory} MB\n"
        "Directory: {workdir}{context_line}{tui_line}"
    ),
    "bridge.status.tui": (
        "\n"
        "TUI: {tui_class}{hint}"
    ),
}

RU = {
    "bridge.display.parser_ok": "Самопроверка разбора MessageDisplay прошла.",
    "bridge.display.parser_failed": "Ошибка самопроверки разбора MessageDisplay.",
    "bridge.display.version": "{session} · Claude Code {version} · ходов подряд без разобранного MessageDisplay: {missing}/{threshold} · ходов с инструментами без событий: {tools}/{threshold}",
    "bridge.display.version_pending": "Ожидаю версию Claude Code из расшифровки активной сессии.",
    "bridge.display.tool_warning": "После обновления Claude Code до {version} три хода с инструментами прошли без событий. В карточках могут пропасть шаги.",
    "bridge.display.upgrade_warning": "После обновления Claude Code до {version} досылка и карточки не работают. Мост по-прежнему доставляет ответы из расшифровки.",
    "bridge.action.cancel": "Отмена",
    "bridge.action.unknown": "Неизвестное действие или старая кнопка.",
    "bridge.audit.ambiguous_arguments": "ambiguous slash-command arguments",
    "bridge.audit.ambiguous_command": "ambiguous slash-command audit record",
    "bridge.audit.ambiguous_result": "ambiguous local model command result",
    "bridge.audit.command_mismatch": "защитная проверка обнаружила другую slash-команду: ожидалась /{expected_kind}, записалась /{actual}",
    "bridge.audit.corrupt": "transcript audit повреждён: {exc}",
    "bridge.audit.corrupt_unknown": "Состояние неизвестно, смотри /context: transcript audit повреждён: {exc}",
    "bridge.audit.invalid_control": "invalid complete JSONL control record",
    "bridge.audit.invalid_offset": "неверная граница проверки slash-команды",
    "bridge.audit.invalid_result": "invalid complete JSONL model result",
    "bridge.audit.multiple_commands": "несколько slash-команд после отправки: /{first} и /{actual}; результат неоднозначен",
    "bridge.audit.no_command": "Состояние неизвестно, смотри /context: нет записи команды.",
    "bridge.audit.no_model_record": "Claude не записал проверяемую /model после создания карточки; результат считается неизвестным",
    "bridge.audit.no_record": "Claude не записал проверяемую slash-команду в transcript за 5 секунд; результат считается неизвестным",
    "bridge.audit.no_transcript": "нет безопасного transcript для проверки slash-команды",
    "bridge.audit.truncated_control": "transcript was truncated during control audit",
    "bridge.audit.truncated_model": "transcript was truncated during model audit",
    "bridge.audit.unexpected_command": "защитная проверка обнаружила другую slash-команду: ожидалась /{kind}, записалась /{actual}",
    "bridge.audit.unexpected_model_command": "защитная проверка обнаружила другую slash-команду: ожидалась /model, записалась /{actual}",
    "bridge.audit.unknown_marker": "неизвест",
    "bridge.audit.unsafe_transcript": "сохранённый transcript больше не является безопасным",
    "bridge.audit.value_mismatch": "Записанная slash-команда содержит другое значение; состояние неизвестно, смотри /context.",
    "bridge.audit.wrong_model": "записанная /model относится к другой модели; нажатие не засчитано",
    "bridge.capture.empty": "Терминал пуст.",
    "bridge.screen.refresh": "🔄 Обновить",
    "bridge.screen.close": "Закрыть",
    "bridge.capture.failed": "Не удалось прочитать терминал: {exc}",
    "bridge.card.truncated": (
        "\n"
        "… Текст сокращён; полный запрос доступен в tmux."
    ),
    "bridge.compact.too_long": "Инструкция для компакции длиннее 3000 символов.",
    "bridge.context.no_data": "Claude ещё не передал данные statusline. Отправь сообщение в сессию или повтори /context через несколько секунд.",
    "bridge.control.already_accepted": "Эта команда уже принята. Состояние — /queue.",
    "bridge.control.busy": "Claude сейчас работает. Дождись ответа или используй /x.",
    "bridge.control.check_context": "Результат команды не подтверждён; проверь /context или /cap.",
    "bridge.control.compacting": "В этой сессии уже идёт компакция.",
    "bridge.control.link_done": "/{command} выполнена{result}",
    "bridge.control.link_failed": "/{command} не выполнена: {reason}",
    "bridge.control.waits_for_idle": "Claude работает. Команда ждёт конца хода, сообщения проходят.",
    "bridge.control.confirm_failed": "Не удалось подтвердить /{kind}: {detail}",
    "bridge.control.cursor_failed": "Не удалось вернуть курсор: {exc}",
    "bridge.control.cursor_restored": "Курсор в поле ввода, сообщения уходят.",
    "bridge.control.interrupt_failed": "Не удалось прервать: {exc}",
    "bridge.control.interrupted": "Текущий ход Claude прерван.",
    "bridge.control.interrupt_idle": "Сейчас ничего не выполняется.",
    "bridge.control.interrupt_unproven": "Клавиша нажата, но ход ещё не закончился. Проверь /cap.",
    "bridge.control.invalid_command": "Некорректная команда управления.",
    "bridge.control.invalid_key": "Некорректная клавиша управления.",
    "bridge.control.key_failed": "Не удалось отправить {tui_key_labels}: {exc}",
    "bridge.control.key_queued": "Нажатие ждёт окончания отправки в сессию.",
    "bridge.control.no_transcript": "нет безопасного transcript; slash-команда не отправлена",
    "bridge.control.paused": "Доставка приостановлена: /on",
    "bridge.control.pending_reply": "В этой сессии ещё ожидается ответ Claude.",
    "bridge.control.retry_when_free": "Команда ждёт закрытия окна или освобождения поля ввода; повторю автоматически.",
    "bridge.control.retrying": "{detail} Команда ждёт; повторю автоматически.",
    "bridge.control.state_changed": "Состояние Claude изменилось; команда не отправлена.",
    "bridge.control.timeout": "Состояние неизвестно, смотри /context: Claude не подтвердил команду за 15 секунд.",
    "bridge.control.tui_busy": "TUI Claude показывает активную работу; команда не отправлена.",
    "bridge.control.unconfirmed": "результат не подтверждён",
    "bridge.control.no_answer_in_time": "Claude не ответил вовремя.",
    "bridge.control.unconfirmed_notice": (
        "⚠️ /{control_kind} отправлена, но результат не подтверждён: {detail}\n"
        "Очередь продолжена. Проверь /context."
    ),
    "bridge.effort.invalid": "Некорректный effort.",
    "bridge.effort.mismatch": "Claude сообщил о другом уровне effort; изменение не подтверждено.",
    "bridge.effort.picker": (
        "Текущий effort: {current}\n"
        "\n"
        "Выбери уровень:"
    ),
    "bridge.effort.selected": "✅ Effort выбран: {value} и сохранён Claude Code по умолчанию для новых сессий.",
    "bridge.effort.unknown": "неизвестен",
    "bridge.effort.usage": "Effort: low, medium, high, xhigh или max.",
    "bridge.file.outside_workspace": "файл должен находиться в рабочей папке выбранной сессии",
    "bridge.file.send_failed": "Не удалось отправить файл: {exc}",
    "bridge.file.too_large": "файл превышает лимит Telegram-моста",
    "bridge.file.usage": "Использование: /file путь/к/файлу",
    "bridge.forward.author": "[переслано от: {name}]\n",
    "bridge.forward.hidden": "[переслано, автор скрыт]\n",
    "bridge.health.cloud": "облако Telegram",
    "bridge.health.failed": "Диагностика не удалась: {exc}",
    "bridge.health.no_voice": "расшифровка не настроена",
    "bridge.health.off": "выключен",
    "bridge.health.on": "включён",
    "bridge.health.overview": (
        "{bridge_name} bridge\n"
        "Сессии: {active}/8 активны, {busy} работают\n"
        "Диск: {disk} ГБ свободно\n"
        "События hooks в очереди: {pending_events}\n"
        "Telegram: {muted}\n"
        "Вложения: до {limit} МБ через {api}\n"
        "Голос: {voice}\n"
        "Фото, видео и файлы можно пересылать боту"
    ),
    "bridge.display.status": "/recovery {mode} · Расхождения MessageDisplay: {count}",
    "bridge.display.recovered": "восстановлено: Claude Code не записал это в расшифровку",
    "bridge.help.commands": (
        "Управление {bridge_name}:\n"
        "\n"
        "/sessions — выбрать живую сессию\n"
        "/projects или /new — запустить новую\n"
        "/resume — продолжить старую Claude-сессию\n"
        "/rename Название — переименовать\n"
        "/status — состояние выбранной сессии\n"
        "/context — модель, effort и заполнение контекста\n"
        "/history [full] — история выбранной сессии\n"
        "/model [модель] — посмотреть или сменить модель\n"
        "/effort [уровень] — посмотреть или сменить effort\n"
        "/compact [инструкции] — сжать контекст\n"
        "/x или /esc — прервать текущий ход (Esc)\n"
        "/btw вопрос — спросить сбоку, пока Claude работает\n"
        "/cap — экран терминала с клавишами (то же: /capture, /keys)\n"
        "/file путь — скачать файл из рабочей папки\n"
        "/inbox — складывать файлы в папку без хода Claude\n"
        "/queue — очередь вложений и повтор доставки\n"
        "/recovery on|off — досылать пропущенные ответы (по умолчанию выключено)\n"
        "/settings — показ работы вживую, ветки по сессиям, боковая панель веток и нижняя клавиатура сессий\n"
        "/off — приостановить доставку сообщений в Telegram\n"
        "/on — снова получать сообщения и подхватить историю\n"
        "/stop — остановить с подтверждением\n"
        "/health — состояние моста и сервера\n"
        "/cancel — отменить вопрос Claude\n"
        "\n"
        "{note}Обычный текст, голосовые, фото и документы отправляются в выбранную сессию. Reply направляет ответ в сессию исходного сообщения."
    ),
    "bridge.history.busy": "работает",
    "bridge.history.context": " · контекст {percentage}%",
    "bridge.history.controls": "Управление историей:",
    "bridge.history.empty": "В этой части транскрипта нет текстовых реплик.",
    "bridge.history.full": " · полный режим",
    "bridge.history.idle": "ждёт",
    "bridge.history.invalid_page": "Некорректная страница истории.",
    "bridge.history.model_effort": " · {model} · effort {effort}",
    "bridge.history.newer": "Позже →",
    "bridge.history.older": "← Раньше",
    "bridge.history.open_failed": "Не удалось открыть сессию: {exc}",
    "bridge.history.page": (
        "\n"
        "История: страница {page}{full}"
    ),
    "bridge.history.resume": "▶️ Возобновить сессию",
    "bridge.history.screen": "Экран сейчас",
    "bridge.history.show_again": "Показать ещё раз",
    "bridge.history.state": (
        "{title}\n"
        "Состояние: {status}"
    ),
    "bridge.history.stopped": "остановлена",
    "bridge.history.transcript_missing": (
        "{title}\n"
        "\n"
        "Для этой старой остановленной сессии точная привязка к транскрипту не была сохранена. Историю проекта можно открыть через /resume."
    ),
    "bridge.history.you": "Ты",
    "bridge.inbox.answer_first": "Сначала ответь на вопрос Claude или нажми /cancel — потом можно отдать папку.",
    "bridge.inbox.collect_button": "Только складывать",
    "bridge.inbox.collect_mode": "только складывает файлы, Claude их не видит",
    "bridge.inbox.empty_folder": "В папке пусто: {folder}",
    "bridge.inbox.file_count": "{count} файлов",
    "bridge.inbox.no_batch": "пачки нет — /inbox on",
    "bridge.inbox.no_live": "Живых Claude-сессий нет. Сначала /sessions или /resume.",
    "bridge.inbox.overview": (
        "Входящие файлы сессии:\n"
        "{folder_line}\n"
        "Сейчас {count} шт. Режим: {mode}.\n"
        "/inbox on — пачка без хода · /inbox off — как раньше · /inbox send — один раз отдать путь к папке"
    ),
    "bridge.inbox.resume_button": "Снова отправлять в Claude",
    "bridge.inbox.send_button": "Отдать папку Claude",
    "bridge.inbox.send_mode": "каждый файл уходит в Claude отдельным ходом",
    "bridge.inbox.start_first": "Нет активной пачки. Сначала /inbox on, сложи файлы, потом /inbox send.",
    "bridge.inbox.usage": "Использование: /inbox · /inbox on · /inbox off · /inbox send",
    "bridge.keys.overview": (
        "Аварийное управление → {title}\n"
        "Каждое нажатие отправляет ровно одну клавишу. Сначала можно проверить экран через /capture."
    ),
    "bridge.keys.unavailable": "Управление недоступно: {exc}",
    "bridge.mcp.answered": "Ответ передан MCP-серверу.",
    "bridge.mcp.answered_elsewhere": "На запрос уже ответили в другом интерфейсе.",
    "bridge.mcp.denied": "Запрос MCP отклонён.",
    "bridge.mcp.expired": "Запрос MCP уже истёк.",
    "bridge.mcp.send_failed": "Не удалось передать ответ MCP: {exc}",
    "bridge.message.bridge_off": "Telegram-мост выключен. Включить: /on",
    "bridge.message.unreadable": "Это сообщение дошло без текста — Telegram передал только оболочку. Так бывает с разметкой, которую не понимает промежуточный сервер. Пришли текстом или скриншотом.",
    "bridge.modal.close_failed": "Не удалось закрыть окно: {exc}",
    "bridge.model.already_switched": "✅ Модель уже переключена на {expected_target}.",
    "bridge.model.cancelled": "Смена модели отменена; прежняя модель сохранена.",
    "bridge.model.confirm_card": (
        "{title} · Claude просит подтвердить смену модели\n"
        "\n"
        "Переключить эту сессию на {target}? Следующий ответ будет медленнее и заново прочитает полную историю."
    ),
    "bridge.model.confirm_failed": "Не удалось подтвердить смену модели: {detail}",
    "bridge.model.conflicting_notices": "Противоречивые уведомления; состояние неизвестно, смотри /context.",
    "bridge.model.dialog_changed": "после этой карточки уже открыт новый диалог смены модели на {current_target}",
    "bridge.model.dialog_missing": "точный диалог подтверждения модели не найден",
    "bridge.model.invalid": "Некорректная модель.",
    "bridge.model.invalid_choice": "Некорректный выбор смены модели.",
    "bridge.model.invalid_session": "Claude вернул некорректный id сессии",
    "bridge.model.keep_button": "Нет, оставить прежнюю",
    "bridge.model.missing_result": "Claude закрыл диалог, но не записал проверяемый результат смены модели за 15 секунд.",
    "bridge.model.next_reply": (
        "{result}\n"
        "Модель переключена и начнёт работать со следующего ответа."
    ),
    "bridge.model.no_credits": "Fable сейчас недоступен: на аккаунте не настроены usage credits.",
    "bridge.model.no_dialog": "Claude не записал /model и не показал точный диалог подтверждения за 5 секунд; состояние считается неизвестным",
    "bridge.model.other": "другую цель",
    "bridge.model.picker": (
        "Текущая модель: {current}\n"
        "\n"
        "Выбери алиас или пришли /model <алиас|полный-ID>."
    ),
    "bridge.model.saved_default": (
        "\n"
        "Claude также сохранил её как модель по умолчанию для новых сессий."
    ),
    "bridge.model.status_detail": "statusline показывает другую модель",
    "bridge.model.status_mismatch": "Claude записал успех, но statusline показывает другую модель; состояние модели неизвестно, смотри /context",
    "bridge.model.success": "✅ {line}{suffix}",
    "bridge.model.switch_button": "Да, переключить на {target}",
    "bridge.model.unavailable": "Выбранная модель недоступна этому аккаунту.",
    "bridge.model.unchanged": "Claude оставил прежнюю модель.",
    "bridge.model.unconfirmed": "Claude сообщил о переключении на другую модель; ожидаемая модель не подтверждена.",
    "bridge.model.unknown": "неизвестна",
    "bridge.model.unknown_state": "Claude показал успех, но {detail}; состояние модели неизвестно, смотри /context",
    "bridge.model.unsafe_target": "Claude показал небезопасное имя целевой модели",
    "bridge.model.usage": "Использование: /model opus, /model fable, /model sonnet или полный ID модели.",
    "bridge.model.wait_confirmation": "Claude ждёт явного подтверждения смены модели; клавиши автоматически не отправлялись.",
    "bridge.model.wrong_target": "диалог подтверждает другую модель, не ту, что была запрошена",
    "bridge.permission.already_answered": "На этот запрос уже ответили в другом интерфейсе.",
    "bridge.permission.decision_failed": "Не удалось передать решение: {exc}",
    "bridge.permission.denied": "Действие отклонено.",
    "bridge.permission.expired": "Запрос разрешения уже истёк; действие осталось запрещённым.",
    "bridge.permission.granted": "Действие разрешено один раз.",
    "bridge.permission.prompt_failed": "Разрешение на точное действие выдано на 15 минут (один раз). Попроси Claude повторить это действие: подсказка не доставлена.",
    "bridge.permission.request_again": "Решение опубликовано; выдача разрешения хуком пока не подтверждена. Если хук уже завершился, запроси действие заново.",
    "bridge.permission.retry_after_window": "Решение опубликовано; выдача разрешения хуком пока не подтверждена. После окончания окна можно нажать точный повтор на этой карточке.",
    "bridge.permission.retry_queued": "Разрешение на точное действие выдано на 15 минут (один раз). Подсказка повтора сохранена в очереди Claude.",
    "bridge.project.folder_gone": "Каталог проекта «{project}» больше не существует.",
    "bridge.project.missing": "Проект «{project}» не найден. Открой /projects.",
    "bridge.project.outside_workspace": "Выбери папку в ~/workspaces или ~/worktrees.",
    "bridge.quarantine.attachment": "[вложение]",
    "bridge.quarantine.card": (
        "⚠️ Сообщение #{update_id} сохранено в карантине после повторяющейся ошибки.\n"
        "{content}\n"
        "Полное содержимое: /queue\n"
        "Повторить: /queue retry {update_id}\n"
        "При повторе сообщения без закреплённого адресата используется текущая сессия."
    ),
    "bridge.quarantine.document": "Полное содержимое сообщения #{update_id}",
    "bridge.quarantine.missing": "Этот номер не в карантине или повтор уже запрошен.",
    "bridge.quarantine.pending": "Сообщение #{update_id}: повтор ожидает обработки.",
    "bridge.quarantine.retry_saved": "Повтор поставлен в очередь; исходное сообщение сохранено.",
    "bridge.quarantine.retry_unavailable": "Повтор сейчас недоступен. Сообщение остаётся в карантине.",
    "bridge.quarantine.retry_usage": "Повторить сохранённое сообщение: /queue retry НОМЕР",
    "bridge.question.answered": "Ответ передан Claude.",
    "bridge.question.answered_tmux": "На вопрос уже ответили в tmux.",
    "bridge.question.cancel_outdated": "Не удалось связать Reply с актуальным вопросом. Ответь /cancel на актуальную карточку.",
    "bridge.question.cancel_which": "Какой вопрос отменить? Пришли /cancel через Reply на нужную карточку вопроса.",
    "bridge.question.cancelled": "Вопрос Claude отменён.",
    "bridge.question.choose_option": "Claude просит выбрать вариант",
    "bridge.question.expired": "Вопрос Claude уже изменился или истёк.",
    "bridge.question.invalid": "Некорректный вопрос Claude.",
    "bridge.question.invalid_id": "invalid question event id",
    "bridge.question.invalid_payload": "invalid question payload",
    "bridge.question.invalid_record": "invalid question",
    "bridge.question.json_prompt": "Ответ пойдёт в «{title}». Ответь через Reply на это сообщение одним JSON-объектом согласно схеме. Например: {{\"field\": \"value\"}}. /cancel — отказаться.",
    "bridge.question.multiple": (
        "{text}\n"
        "\n"
        "Можно перечислить несколько вариантов текстом."
    ),
    "bridge.question.none": "Нет ожидающего вопроса Claude.",
    "bridge.question.none_card": "Нет ожидающего вопроса Claude для этой карточки.",
    "bridge.question.none_session": "Нет ожидающего вопроса Claude для этой сессии.",
    "bridge.question.ordinal": "Вопрос {index}",
    "bridge.question.outdated": "Этот вопрос уже изменился или закрыт. Ответь на актуальную карточку.",
    "bridge.question.send_failed": "Не удалось передать ответ: {exc}",
    "bridge.question.text_button": "Ответить текстом",
    "bridge.question.text_prompt": "Ответ пойдёт в «{title}». Ответь на это сообщение через Reply. /cancel — отменить вопрос.",
    "bridge.question.unmatched": "Не удалось связать Reply с актуальным вопросом или сессией. Ответь на актуальную карточку.",
    "bridge.question.unrecognized": "Не удалось распознать ответ.",
    "bridge.question.which": "Какому вопросу ответить? Ждут: {titles}. Пришли ответ через Reply на нужную карточку вопроса.",
    "bridge.queue.why": "Почему не уходит?",
    "bridge.queue.diagnostic.session": "Очередь сессии «{title}»",
    "bridge.queue.diagnostic.incoming": "В Claude ждут сообщения: {count}, с {since}.\n{reason}",
    "bridge.queue.diagnostic.outgoing": "В Telegram ждут ответы: {count}, с {since}.\n{reason}",
    "bridge.queue.diagnostic.empty": "В этой сессии очередь пуста.",
    "bridge.queue.diagnostic.probe_button": "Отправить пробное",
    "bridge.queue.diagnostic.clear_button": "Снять с очереди",
    "bridge.queue.diagnostic.probe_started": "Мост повторит попытку отправки из текущей очереди.",
    "bridge.queue.diagnostic.changed": "Очередь изменилась. Проверь /status или /queue ещё раз.",
    "bridge.queue.diagnostic.composer": "Claude ждёт ввода или открыл диалог. Закрой диалог или очисти черновик в терминале и повтори отправку.",
    "bridge.queue.diagnostic.journal": "Мост ждёт журнал Claude, чтобы подтвердить доставку.",
    "bridge.queue.diagnostic.uncertain": "Первое сообщение могло дойти до Claude. Проверь терминал перед повторной отправкой. Подтвердить доставку можно через /queue.",
    "bridge.queue.diagnostic.claude_queued": "Claude поставил первое сообщение в свою очередь. Мост ждёт подтверждения.",
    "bridge.queue.diagnostic.inserting": "Мост ждёт подтверждения от Claude.",
    "bridge.queue.diagnostic.failed": "Мост не смог доставить сообщение. {reason}",
    "bridge.queue.diagnostic.no_recipient": "Мост пока не знает, в какую сессию направить ответ.",
    "bridge.queue.diagnostic.stopped": "Сессия остановлена или недоступна. Продолжить разговор можно через /resume.",
    "bridge.queue.diagnostic.inbox": "Сообщения ждут в режиме входящих. Управление через /inbox.",
    "bridge.queue.diagnostic.question": "Мост ещё передаёт Claude ответ на его вопрос.",
    "bridge.queue.diagnostic.download": "Мост ждёт первое вложение или его расшифровку.",
    "bridge.queue.diagnostic.pending": "В очереди до следующей попытки отправки.",
    "bridge.queue.diagnostic.outgoing_paused": "Мост остановил доставку в Telegram из-за потока сообщений. Возобновить можно через /resume.",
    "bridge.queue.diagnostic.outgoing_unknown": "Telegram не подтвердил доставку. Перед повтором проверь чат.",
    "bridge.queue.diagnostic.outgoing_failed": "Мост не смог отправить файл в Telegram.",
    "bridge.queue.already_empty": "Очередь уже пуста.",
    "bridge.queue.bridge_off": "Мост выключен; сообщение сохранено в очереди",
    "bridge.queue.clear_button": "Да, очистить",
    "bridge.queue.clear_confirm": "Снять с очереди {waiting} сообщений? Файлы на диске останутся.",
    "bridge.queue.cleared": "Очередь очищена; файлы на диске сохранены.",
    "bridge.queue.decision_saved": "Решение сохранено. Состояние очереди — /queue.",
    "bridge.queue.empty_attachments": "Очередь вложений пуста.",
    "bridge.queue.group": (
        "📎 В очереди {waiting} → {group}\n"
        "{names}"
    ),
    "bridge.queue.handled": "Уже обработано.",
    "bridge.queue.no_ack": "Claude did not acknowledge this exact prompt through UserPromptSubmit; acceptance is unproven",
    "bridge.queue.on_hint": (
        "{text}\n"
        "Доставка приостановлена: /on"
    ),
    "bridge.queue.outgoing": "Исходящая очередь: {parts} сообщений.",
    "bridge.queue.outgoing_paused": "Исходящая очередь: {parts} сообщений. Доставка приостановлена: /resume",
    "bridge.queue.paused_saved": "Доставка приостановлена. Сначала /on; очередь сохранена.",
    "bridge.queue.pick_live": "Текущий получатель остановлен. Выбери живую сессию через /sessions.",
    "bridge.queue.pick_other": "Сначала выбери другого живого получателя через /sessions, затем нажми кнопку ещё раз.",
    "bridge.queue.retained_controls": "Управляющие команды ({retained}: {controls}) оставлены в исходной сессии «{old}» ({session_id}); они не перенесены. /queue — посмотреть оставшиеся команды.",
    "bridge.queue.saved": "Очередь сохранена.",
    "bridge.queue.session_changed": "Сессия изменилась во время проверки; очередь сохранена",
    "bridge.queue.source_live": "Исходная сессия снова жива; используй «Дослать сейчас».",
    "bridge.duplicate.notice": "Разговор «{title}» открыт сразу в двух сессиях, поэтому ответы из него не приходят в Telegram. Остановите лишнюю командой starling stop и её номером:\n{sessions}",
    "bridge.queue.duplicate": "Этот разговор открыт сразу в двух сессиях. Сообщение сохранено и уйдёт, когда лишняя сессия будет остановлена.",
    "bridge.queue.stopped": "Сессия остановлена. Очередь сохранена; можно переслать текущему получателю.",
    "bridge.queue.wait_answer": "Ответ на вопрос ещё обрабатывается. Дождись квитанции и повтори перенос.",
    "bridge.reply.no_text": "[ответ на сообщение без текста]\n",
    "bridge.reply.path": "[ответ на: {item}]\n",
    "bridge.reply.quote": "[ответ на: «{quoted}»]\n",
    "bridge.resume.apply_failed": "Не удалось применить выбор: {exc}",
    "bridge.resume.cancelled": "Отменено. Сообщение осталось в поле ввода Claude.",
    "bridge.resume.conversation": "Продолжаю беседу; ждавшее сообщение отправлено.",
    "bridge.resume.full": "Продолжаю полную сессию как есть.",
    "bridge.resume.invalid": "Некорректный выбор продолжения сессии.",
    "bridge.resume.new": "Начинаю новую беседу; ждавшее сообщение отправлено в неё.",
    "bridge.resume.summary": "Продолжаю сессию из summary.",
    "bridge.screen.unavailable": "Снимок экрана недоступен; открой /cap.",
    "bridge.session.already_stopped": "сессия уже остановлена",
    "bridge.session.deselected": "Сессия уже не выбрана.",
    "bridge.session.error": "Ошибка: {exc}",
    "bridge.session.invalid": "Некорректная сессия.",
    "bridge.session.ready": "Сессия готова и выбрана: {generated_title}",
    "bridge.session.select_first": "Сначала выбери /sessions.",
    "bridge.session.start_failed": "Не удалось запустить: {exc}",
    "bridge.session.start_interrupted": "сессия {session_id} остановилась во время запуска",
    "bridge.session.stop_failed": "Не удалось остановить: {exc}",
    "bridge.session.stop_success": "Сессия остановлена. Рабочие файлы сохранены. Выбери получателя через /sessions; продолжить эту сессию — /resume.",
    "bridge.session.stopped_detail": "сессия остановлена",
    "bridge.session.transcript_gone": "Сессия уже остановилась и её transcript недоступен. Открой /resume.",
    "bridge.status.context": (
        "\n"
        "Контекст: {percentage}%"
    ),
    "bridge.settings.title": "Настройки",
    "bridge.settings.live": "Показывать работу вживую",
    "bridge.settings.topics": "Ветки по сессиям",
    "bridge.settings.sidebar": "Боковая панель веток",
    "bridge.settings.keyboard": "Нижняя клавиатура сессий",
    "bridge.settings.keyboard_off": "Нижняя клавиатура сессий скрыта.",
    "bridge.settings.cloud_error": "Не удалось получить настройки Telegram. Попробуй ещё раз.",
    "bridge.work_view.usage": "Используй /v, /v on или /v off.",
    "bridge.work_view.all_on": "Показ работы включён для всех текущих и новых сессий.",
    "bridge.work_view.all_off": "Показ работы выключен для всех текущих и новых сессий.",
    "bridge.status.not_running": "не запущен",
    "bridge.status.overview": (
        "{title}\n"
        "systemd: {service}\n"
        "Claude: {claude}\n"
        "RAM: {memory} МБ\n"
        "Каталог: {workdir}{context_line}{tui_line}"
    ),
    "bridge.status.tui": (
        "\n"
        "TUI: {tui_class}{hint}"
    ),
}
