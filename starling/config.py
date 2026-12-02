from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse


CLOUD_ATTACHMENT_BYTES = 20 * 1024 * 1024
LOCAL_ATTACHMENT_BYTES = 2 * 1024 * 1024 * 1024


def _required(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ValueError(f"{name} is required")
    return value


def local_telegram_api_base(value: str) -> str:
    """Accept only a loopback Bot API origin. Token must never leave the host."""
    parsed = urlparse(value.strip())
    if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "localhost"}:
        raise ValueError("TELEGRAM_API_BASE must be http://127.0.0.1:PORT")
    if parsed.path not in {"", "/"}:
        raise ValueError("TELEGRAM_API_BASE must be an origin without a path")
    port = parsed.port or 8081
    return f"http://{parsed.hostname}:{port}"


def _attachment_limit(api_base: str | None) -> int:
    configured = os.environ.get("MAX_ATTACHMENT_BYTES", "").strip()
    if configured:
        return int(configured)
    return LOCAL_ATTACHMENT_BYTES if api_base else CLOUD_ATTACHMENT_BYTES


def _local_stt_model() -> str | None:
    raw = os.environ.get("STT_LOCAL_MODEL", "").strip()
    if raw.lower() in {"off", "none", "disabled"}:
        return None
    return raw or "tiny"


@dataclass(frozen=True)
class Config:
    telegram_bot_token: str
    allowed_user_id: int
    starling_bin: Path
    data_dir: Path
    groq_api_key: str
    groq_base_url: str
    groq_model: str
    max_voice_seconds: int
    max_voice_bytes: int
    poll_seconds: float
    local_stt_model: str | None = "tiny"
    workspaces_dir: Path = Path("~/workspaces")
    claude_projects_dir: Path = Path("~/.claude/projects")
    status_dir: Path = Path("~/.local/state/starling/statusline")
    max_attachment_bytes: int = CLOUD_ATTACHMENT_BYTES
    telegram_api_base: str | None = None

    @property
    def state_db(self) -> Path:
        return self.data_dir / "state.sqlite3"

    @property
    def inbox_dir(self) -> Path:
        return self.data_dir / "inbox"

    @property
    def outbox_dir(self) -> Path:
        return self.data_dir / "outbox"

    @property
    def events_dir(self) -> Path:
        return self.data_dir / "events"

    @property
    def decisions_dir(self) -> Path:
        return self.data_dir / "decisions"

    @property
    def questions_dir(self) -> Path:
        return self.data_dir / "questions"

    @classmethod
    def from_env(cls) -> Config:
        data_dir = Path(
            os.environ.get(
                "STARLING_TELEGRAM_DATA_DIR",
                "~/.local/share/starling-telegram",
            )
        ).expanduser()
        raw_api = os.environ.get("TELEGRAM_API_BASE", "").strip()
        api_base = local_telegram_api_base(raw_api) if raw_api else None
        return cls(
            telegram_bot_token=_required("TELEGRAM_BOT_TOKEN"),
            allowed_user_id=int(_required("ALLOWED_USER_ID")),
            starling_bin=Path(
                os.environ.get("STARLING_BIN", "~/.local/bin/starling")
            ).expanduser(),
            data_dir=data_dir,
            groq_api_key=os.environ.get("STT_API_KEY", os.environ.get("GROQ_API_KEY", "")).strip(),
            groq_base_url=os.environ.get(
                "STT_BASE_URL", os.environ.get("GROQ_BASE_URL", "https://api.groq.com/openai/v1")
            ).rstrip("/"),
            groq_model=os.environ.get(
                "STT_MODEL", os.environ.get("GROQ_WHISPER_MODEL", "whisper-large-v3-turbo")
            ),
            # Long recordings are cut into pieces: only Telegram's file cap applies.
            max_voice_seconds=int(os.environ.get("MAX_VOICE_SECONDS", str(24 * 3600))),
            max_voice_bytes=int(os.environ.get("MAX_VOICE_BYTES", str(_attachment_limit(api_base)))),
            poll_seconds=max(
                1.0, float(os.environ.get("STARLING_POLL_SECONDS", "2.0"))
            ),
            # No STT endpoint: transcribe on-device with faster-whisper.
            # STT_LOCAL_MODEL picks the model (tiny by default); off disables voice.
            local_stt_model=_local_stt_model(),
            workspaces_dir=Path(
                os.environ.get("STARLING_WORKSPACES_DIR", "~/workspaces")
            ).expanduser(),
            claude_projects_dir=Path(
                os.environ.get("CLAUDE_PROJECTS_DIR", "~/.claude/projects")
            ).expanduser(),
            status_dir=Path(
                os.environ.get(
                    "STARLING_STATUS_DIR", "~/.local/state/starling/statusline"
                )
            ).expanduser(),
            max_attachment_bytes=_attachment_limit(api_base),
            telegram_api_base=api_base,
        )
