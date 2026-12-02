import asyncio
import tempfile
import unittest
from pathlib import Path

import httpx
import pytest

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


class _Segment:
    def __init__(self, text):
        self.text = text


class _FakeModel:
    """Stands in for faster_whisper.WhisperModel: canned segments per call."""

    def __init__(self, results):
        self.results = list(results)
        self.paths = []

    def transcribe(self, path):
        self.paths.append(path)
        texts = self.results.pop(0) if self.results else []
        return ([_Segment(text) for text in texts], None)


def _factory_for(fake, seen):
    def factory(model, device, compute_type):
        seen.update(model=model, device=device, compute_type=compute_type)
        return fake

    return factory


def test_local_whisper_returns_joined_segments(tmp_path):
    from starling.voice import LocalWhisper

    fake = _FakeModel([["Hello", " world "]])
    seen = {}
    path = tmp_path / "voice.ogg"
    path.write_bytes(b"OggS-test")
    whisper = LocalWhisper(model_factory=_factory_for(fake, seen))
    assert asyncio.run(whisper.transcribe(path)) == "Hello world"
    assert seen == {"model": "tiny", "device": "auto", "compute_type": "default"}
    assert fake.paths == [str(path)]


def test_local_whisper_silence_is_an_error(tmp_path):
    from starling.i18n import tr
    from starling.voice import LocalWhisper

    path = tmp_path / "voice.ogg"
    path.write_bytes(b"OggS-test")
    whisper = LocalWhisper(model_factory=lambda *args: _FakeModel([[]]))
    with pytest.raises(TranscriptionError) as excinfo:
        asyncio.run(whisper.transcribe(path))
    assert str(excinfo.value) == tr("audio_silent")


def test_local_whisper_without_package_is_a_clear_error(tmp_path, monkeypatch):
    import sys

    from starling.i18n import tr
    from starling.voice import LocalWhisper

    path = tmp_path / "voice.ogg"
    path.write_bytes(b"OggS-test")
    whisper = LocalWhisper()  # constructing must not raise: the import is lazy
    monkeypatch.setitem(sys.modules, "faster_whisper", None)
    with pytest.raises(TranscriptionError) as excinfo:
        asyncio.run(whisper.transcribe(path))
    assert str(excinfo.value) == tr("audio_local_unavailable")


def test_local_whisper_uses_explicit_model(tmp_path):
    from starling.voice import LocalWhisper

    fake = _FakeModel([["ok"]])
    seen = {}
    path = tmp_path / "voice.ogg"
    path.write_bytes(b"OggS-test")
    whisper = LocalWhisper("base", model_factory=_factory_for(fake, seen))
    assert asyncio.run(whisper.transcribe(path)) == "ok"
    assert seen["model"] == "base"
    assert whisper.label == "base (local)"


def test_build_transcriber_picks_backend():
    from types import SimpleNamespace

    from starling.voice import GroqWhisper, LocalWhisper, build_transcriber

    endpoint = SimpleNamespace(
        groq_api_key="key",
        groq_base_url="https://example.invalid/v1",
        groq_model="m",
        local_stt_model="tiny",
    )
    assert isinstance(build_transcriber(endpoint), GroqWhisper)
    local = SimpleNamespace(
        groq_api_key="",
        groq_base_url="https://example.invalid/v1",
        groq_model="m",
        local_stt_model="tiny",
    )
    backend = build_transcriber(local)
    assert isinstance(backend, LocalWhisper)
    assert backend.label == "tiny (local)"
    off = SimpleNamespace(
        groq_api_key="",
        groq_base_url="https://example.invalid/v1",
        groq_model="m",
        local_stt_model=None,
    )
    assert build_transcriber(off) is None


def test_local_stt_model_env(monkeypatch):
    from starling.config import Config

    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test")
    monkeypatch.setenv("ALLOWED_USER_ID", "42")
    monkeypatch.delenv("STT_LOCAL_MODEL", raising=False)
    assert Config.from_env().local_stt_model == "tiny"
    monkeypatch.setenv("STT_LOCAL_MODEL", "base")
    assert Config.from_env().local_stt_model == "base"
    monkeypatch.setenv("STT_LOCAL_MODEL", "off")
    assert Config.from_env().local_stt_model is None
