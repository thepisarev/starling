## Install

On Linux with a systemd user manager, install Python 3.11+ with venv, Bash, tmux, Git, flock (util-linux), curl, jq, and Claude Code. Sign in to Claude Code and ensure its launcher is available at `~/.local/bin/claude`. From this directory run:

```sh
python3 install.py
```

Run `~/.local/bin/starling-bot-connect` to connect the bot token and your numeric Telegram user ID. Run the installer again to update. Existing Claude settings and bot credentials are preserved.

For voice transcription, set `STT_BASE_URL`, `STT_API_KEY`, and `STT_MODEL` in `~/.config/starling-telegram/env`, then run `systemctl --user restart starling-telegram.service`. See `env.example` for the optional local Telegram Bot API setting.

The Telegram interface defaults to English. Set `BOT_LANG=ru` or `BOT_LANG=en` in the bot’s environment file and restart the service to switch languages. `STARLING_LANG` is an alias. If both are set, `BOT_LANG` takes precedence.

Open `/settings` in the bot to toggle live work previews, session topics, the topic sidebar, and the session keyboard in the general chat. Live previews start off and the session keyboard starts on.
