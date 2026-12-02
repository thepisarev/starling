# Contributing

Thanks for looking! Starling is used daily and maintained in the open; issues and PRs are welcome.

## Good places to start

Issues labelled [`good first issue`](../../labels/good%20first%20issue) are small and self-contained. Right now:
macOS (launchd) support, more bot languages, more transcription backends, install on more distros.

## Development

```sh
git clone https://github.com/thepisarev/starling && cd starling
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt pytest
python -m pytest
```

Tests do not need a real bot, Telegram or Claude: they use fakes. Please add a test with each fix.

## The bridge runs sandboxed

The installed service (`config/starling-telegram.service`) runs with `ProtectHome=read-only`.
It can write only to:

- `~/.local/share/starling-telegram` — its data dir (state, inbox, outbox, `tmp/`); put caches and downloaded models here, e.g. `models/`;
- `~/.local/state/starling`;
- `~/workspaces` and `~/worktrees`.

Anything else under `$HOME` (for example `~/.cache`) is read-only for the bridge, even though it works when you run tests from a shell.

The bridge has its own virtualenv at `~/.local/share/starling-telegram/venv`. Optional dependencies must be installed with
`~/.local/share/starling-telegram/venv/bin/pip install …`, then `systemctl --user restart starling-telegram`.

## Ground rules

- **Never lose a message.** Delivery changes need a test that shows the message arrives exactly once.
- Keep it light: one process, SQLite, no new heavy dependencies without a reason.
- No secrets, tokens or personal data in code, tests or issues.
- Small PRs with a clear "why" are reviewed fastest.
