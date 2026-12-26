<div align="center">

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/wordmark-dark.svg">
  <img alt="Starling" src="docs/assets/wordmark-light.svg" width="360">
</picture>

**The Telegram bridge for Claude Code, done properly.**

Run many live Claude Code sessions from your phone — real CLI, voice, large files, no lost messages. Self-hosted.

[Quick start](#quick-start) · [Features](#features) · [How it compares](#how-it-compares) · [Security](#security) · [Русский](README.ru.md)

</div>

https://github.com/user-attachments/assets/cb02c581-dfaa-4bb5-ac0b-eacd4dfd87ea

> **v0.13 — early release.** Used daily by its author for months, new to everyone else. If install fails, please [open an issue](../../issues) — it gets fixed fast.

---

You started a refactor in one Claude Code session, a doc rewrite in another and a test hunt in a third. Then you left the desk.

Starling turns one private Telegram bot into a remote for **all of them**. Switch between sessions, answer Claude's questions, approve tools, dictate the next task by voice, drop in a 1 GB screen recording — and know every message arrived, because Starling confirms each one.

It drives the **real interactive `claude`** in tmux on your own server. Not `claude -p`, not an SDK wrapper. Your subscription, `CLAUDE.md`, hooks, MCP servers, skills and statusline work exactly as they do at your desk.

## Why Starling

Most Telegram bridges for Claude Code are weekend scripts: one session, plain text, and messages that vanish when Claude is busy. Starling started the same way — then it ran real development work every day, for months, and got fixed every time something was annoying:

- **Many sessions, one chat.** Each session can get its own Telegram topic: write in a topic and it goes to that session, no switching. Or keep one chat with a session keyboard. Start, resume, rename, interrupt and stop sessions; reply to any message and it goes to the session that wrote it.
- **See it work.** While Claude works, its topic shows one quiet status line — the Claude star, the current step and running agents. It is a Telegram draft, not a message: nothing piles up in the chat.
- **Nothing gets lost.** Every incoming message is confirmed by Claude Code's own hooks, with a transcript watcher as a fallback. Messages sent while Claude is busy or compacting go into Claude's own queue. Restarts resume where they stopped.
- **The real CLI.** Starling types into the session you would use yourself, so nothing is reimplemented and nothing is missing.
- **Light.** One Python process and SQLite. Comfortable on a 2-CPU / 4 GB VPS next to several Claude sessions.
- **Yours.** Your server, your bot token, your Telegram account. No third-party relay, no telemetry, no account with us.

## Features

| | |
|---|---|
| **Sessions** | list, switch, start, resume by ID, rename, interrupt, stop; per-session history with paging |
| **Topics** | optional: one Telegram topic per session, created on its first message and closed when the session ends; typing indicator in every busy topic |
| **Live status** | a one-line draft in the session's topic: the Claude star pulses on every step, `✎ ⌕ ❯ ≡ ⇢` show what Claude is doing in plain words, `✗` marks a failed step, `🤖 N` counts running agents |
| **Messaging** | text routed to the selected session; Reply routes to the source session; busy-session queueing |
| **Delivery** | per-message confirmation via hooks; transcript fallback; pacing and an emergency brake against floods; text Claude Code showed on screen but never wrote to the transcript is detected and, with `/recovery on`, delivered |
| **Questions & approvals** | `AskUserQuestion`, MCP elicitation and tool permissions as one-time colored buttons (allow in green, deny in red); the chosen option stays visible, the rest turn grey; when Claude stops on any other terminal prompt, you get a card with its options |
| **Voice** | voice notes transcribed by any OpenAI-compatible endpoint — Groq, OpenAI or your local Whisper |
| **Files** | photos, videos, documents up to 20 MB with the cloud Bot API, up to 2 GB with a local Bot API server; files are stored outside your repo and passed to Claude as paths |
| **Files back** | Claude can send you images and documents; `/file <path>` fetches one on demand |
| **Control** | `/model`, `/effort`, `/compact`, `/context` with warnings at 70/85/95%; one warning when 80% and 95% of the 5-hour or weekly limit is used |
| **Side questions** | `/btw what are you doing now?` — a copy of the conversation answers in seconds; the running turn is not interrupted |
| **Rich answers** | Claude's Markdown — bold, code, lists and real tables — renders natively in Telegram |
| **Terminal** | `/cap` — the live terminal with arrow, Enter, Esc, Tab and 1–9 keys in one message that redraws after each tap; `/x` interrupts the turn and says so only once it has ended |
| **Settings** | `/settings` — one message with switches: live status, topics per session, topic sidebar, session keyboard |
| **Ops** | `/status`, `/health`, `/queue`, `/off` · `/on` to pause the mirror without stopping Claude; the menu shows the everyday commands, `/help` lists all |

## Quick start

> The bot speaks English by default; set `BOT_LANG=ru` for Russian. More languages are a single JSON file away — PRs welcome.

Requirements: Linux with a systemd user manager, Python 3.11+ (with venv), tmux, git, curl, jq, flock, [Claude Code](https://docs.anthropic.com/en/docs/claude-code) signed in, a bot token from [@BotFather](https://t.me/BotFather) and your numeric Telegram user ID.

```sh
git clone https://github.com/thepisarev/starling && cd starling
python3 install.py                 # safe to re-run; keeps your Claude settings
~/.local/bin/starling-bot-connect  # bot token + your Telegram ID
starling new my-project            # a Claude Code session Starling can see
```

Send `/start` to your bot. That's it.


## Updating

```sh
cd starling                      # the folder you cloned it into
git checkout main && git pull
python3 install.py
```

Then type `/restart` in every open Claude Code session. Settings, the bot token and the message queue are kept. The installer prints a `Backup:` path; `python3 install.py --rollback <that path>` brings the previous version back.

## How it compares

Most tools make you pick a compromise: weekend scripts drop messages when Claude is busy, official remotes give you one session through someone else's servers. Starling drives your own tmux sessions directly, with nothing in between but Telegram.

| | **Starling** | Simple Telegram bots | Anthropic Remote Control | Anthropic Channels (Telegram) | Happy |
|---|---|---|---|---|---|
| Sessions from one chat | **many** | usually one | one per connection | one per bot | many |
| One Telegram topic per session | **yes** | no | — | no | — |
| Live status of the running turn | **yes** | no | in the Claude app | no | in the Happy app |
| Attaches to your live tmux sessions | **yes** | rarely | its own session | its own session | no, sessions start via `happy` |
| Real interactive CLI (hooks, MCP, statusline) | **yes** | often `claude -p` / SDK | yes | yes | wrapper |
| Delivery confirmation per message | **yes** | no | — | no | — |
| Voice notes | **yes** | rarely | no | no | separate voice assistant |
| Files up to 2 GB | **yes** | no | no | no | — |
| Claude's Markdown and tables rendered | **yes** | rarely | yes (in Claude app) | — | yes (in Happy app) |
| Tool approvals as buttons | **yes** | some | yes | yes | yes |
| Who sits in the middle | **only Telegram** | only Telegram | Anthropic servers | Anthropic + Telegram | Happy relay (self-hostable) |
| Needs | your server + bot | your server + bot | claude.ai account and app | Bun, research preview | app + relay |

**When to pick something else.** One session on your laptop and you are fine with Anthropic in the middle? Use the official Remote Control — it needs no setup. Want native mobile apps and a team workspace? Look at Happy. Starling is for people who keep several long-running Claude Code sessions on a server and want to drive them from a messenger they already use.

## Security

Starling gives a Telegram chat control over a shell. It is built with that in mind:

- exactly **one** Telegram user ID is allowed, private chat only;
- buttons carry short random tokens with a TTL; choosing one invalidates the others;
- a tool approval is single-use, bound to the session, tool and input, and expires in 60 seconds; timeouts **deny**;
- hooks do nothing unless the bridge is alive (heartbeat) and the process belongs to a Starling session;
- secrets in events are redacted; the systemd unit runs with `NoNewPrivileges` and a read-only home except for its own directories.

See [SECURITY.md](SECURITY.md) for the threat model and how to report a vulnerability.

## How it works

```
Telegram ──► Starling (one Python process, SQLite)
                │  routes text / voice / files, renders buttons
                ▼
           the link mod, inside your real interactive `claude` in tmux
                │  puts the exact text in the prompt box, runs /model,
                │  /effort and /compact, reports busy / waiting / idle
                ▼
   hooks ────► UserPromptSubmit / Stop / PreToolUse confirm delivery,
               carry answers, questions and approvals back to Telegram;
               tiny async tool hooks feed the live status line
```

Starling does not guess from the screen whether Claude Code took a message. The installer adds a small [Claude Code mod](link-mod/hooks/register.ts) (`~/.claude/skills/starling-link`) that says so: accepted, not sent, or waiting in Claude's own queue. It never touches a draft you are typing, and it submits with a key that works only in the prompt box (`ctrl+x ctrl+f`, added to `~/.claude/keybindings.json`), so a message can never answer a permission dialog.

Sessions that were already open pick the mod up after `/restart`. Tested with Claude Code 2.1.358; a session without the mod uses the earlier paste path.

## Contributing

Starling is used daily and maintained in the open. Good first issues are labelled [`good first issue`](../../labels/good%20first%20issue) — macOS (launchd) support, more languages and more transcription backends are open right now. See [CONTRIBUTING.md](CONTRIBUTING.md).

## License

MIT. Starling is an independent project and is not affiliated with Anthropic or Telegram.
