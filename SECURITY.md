# Security

Starling lets a Telegram chat drive Claude Code sessions, and Claude Code can run commands on your server.
Treat the bot token like an SSH key.

## Threat model

| Threat | What Starling does |
|---|---|
| Someone else messages your bot | Only one numeric Telegram user ID is accepted, in a private chat. Everything else is ignored. |
| A stolen or replayed button press | Buttons carry short random tokens with a TTL; pressing one invalidates the others. |
| A tool approval reused for something else | Approvals are single-use, bound to session + tool + input, expire after 60 s; a timeout denies. |
| The bridge dies while Claude waits on it | Hooks require a fresh heartbeat from the bridge and fall back to Claude's normal behaviour. |
| Hooks firing in unrelated Claude sessions | Hooks act only inside sessions started by Starling. |
| Secrets leaking into Telegram | Secret-looking strings in events are redacted before sending. |
| A compromised bridge process | The systemd user unit runs with `NoNewPrivileges` and a read-only home except Starling's own directories. |

What Starling does **not** protect against: a compromised Telegram account, a leaked bot token (revoke it in @BotFather),
or anything Claude itself is allowed to do in your sessions — keep Claude Code's own permission settings sensible.

Voice notes are sent to the transcription endpoint you configure. Use a local Whisper server if audio must stay on your machine.

## Reporting a vulnerability

Please use GitHub's private vulnerability reporting ("Report a vulnerability" on the Security tab).
Do not open a public issue for security problems.
