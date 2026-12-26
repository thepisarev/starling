## Install

On Linux with a systemd user manager, install Python 3.11+ with venv, Bash, tmux, Git, flock (util-linux), curl, jq, and Claude Code. Sign in to Claude Code and ensure its launcher is available at `~/.local/bin/claude`. From this directory run:

```sh
python3 install.py
```

Run `~/.local/bin/starling-bot-connect` to connect the bot token and your numeric Telegram user ID. Existing Claude settings are preserved.

### Updating

```sh
cd starling                      # the folder you cloned it into
git checkout main && git pull
python3 install.py
```

Then type `/restart` in every open Claude Code session. Settings, the bot token and the message queue are kept. The installer prints a `Backup:` path; `python3 install.py --rollback <that path>` brings the previous version back.

Start a session with `starling new <project-or-path> [title]`. Fleet Marshal can use the installed `kzc` command to find and control the same sessions.

For voice transcription, set `STT_BASE_URL`, `STT_API_KEY`, and `STT_MODEL` in `~/.config/starling-telegram/env`, then run `systemctl --user restart starling-telegram.service`. See `env.example` for the optional local Telegram Bot API setting.

The Telegram interface defaults to English. Set `BOT_LANG=ru` or `BOT_LANG=en` in the bot’s environment file and restart the service to switch languages. `STARLING_LANG` is an alias. If both are set, `BOT_LANG` takes precedence.

The installer adds a rule to `~/.claude/CLAUDE.md` asking Claude to describe Bash steps in the bot’s language for the live Telegram status. Run the installer again after changing the language to update the rule. Run `STARLING_NO_CLAUDE_MD=1 python3 install.py` to remove the managed rule or keep it out of a new installation.

Open `/settings` in the bot to toggle live work previews, session topics, the topic sidebar, and the session keyboard in the general chat. Live previews start off and the session keyboard starts on.
