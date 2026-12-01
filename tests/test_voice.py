import tempfile
import unittest
from pathlib import Path

import httpx

from starling.voice import GroqWhisper, TranscriptionError


class VoiceTests(unittest.IsolatedAsyncioTestCase):
    async def test_sends_ogg_to_groq_and_returns_text(self) -> None:
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            self.assertEqual(request.headers["authorization"], "Bearer key")
            self.assertIn(b"whisper-large-v3-turbo", request.content)
            return httpx.Response(200, json={"text": "Привет, Claude"})

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "voice.ogg"
            path.write_bytes(b"OggS-test")
            whisper = GroqWhisper(
                "key",
                "https://api.example/v1",
                "whisper-large-v3-turbo",
                transport=httpx.MockTransport(handler),
            )
            self.assertEqual(await whisper.transcribe(path), "Привет, Claude")
            self.assertEqual(calls, 1)

    async def test_auth_error_is_not_retried(self) -> None:
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(401, json={"error": "bad key"})

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "voice.ogg"
            path.write_bytes(b"OggS-test")
            whisper = GroqWhisper(
                "bad",
                "https://api.example/v1",
                "model",
                transport=httpx.MockTransport(handler),
            )
            with self.assertRaises(TranscriptionError):
                await whisper.transcribe(path)
            self.assertEqual(calls, 1)


if __name__ == "__main__":
    unittest.main()


def test_optional_stt_and_legacy_environment(monkeypatch):
    from starling.config import Config

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test")
    monkeypatch.setenv("ALLOWED_USER_ID", "42")
    monkeypatch.delenv("STT_API_KEY", raising=False)
    monkeypatch.delenv("GROQ_API_KEY", raising=False)
    assert Config.from_env().groq_api_key == ""
    for neutral, legacy, attr in (
        ("STT_API_KEY", "GROQ_API_KEY", "groq_api_key"),
        ("STT_BASE_URL", "GROQ_BASE_URL", "groq_base_url"),
        ("STT_MODEL", "GROQ_WHISPER_MODEL", "groq_model"),
    ):
        monkeypatch.delenv(neutral, raising=False)
        monkeypatch.setenv(legacy, "legacy")
        assert getattr(Config.from_env(), attr) == "legacy"
        monkeypatch.setenv(neutral, "preferred")
        assert getattr(Config.from_env(), attr) == "preferred"
