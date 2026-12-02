import array
import asyncio
import math
from pathlib import Path

import httpx
import pytest

av = pytest.importorskip("av")

from starling import voice
from starling.voice import GroqWhisper, TranscriptionError, needs_split, split_audio


def make_m4a(path: Path, seconds: float, rate: int = 8000) -> None:
    with av.open(str(path), "w", format="mp4") as out:
        stream = out.add_stream("aac", rate=rate, layout="mono")
        total = int(seconds * rate)
        second = array.array("h", (int(6500 * math.sin(2 * math.pi * 440 * i / rate)) for i in range(rate))).tobytes()
        for start in range(0, total, rate):
            n = min(rate, total - start)
            frame = av.AudioFrame(format="s16", layout="mono", samples=n)
            frame.planes[0].update(second[: 2 * n])
            frame.rate = rate
            for packet in stream.encode(frame):
                out.mux(packet)
        for packet in stream.encode(None):
            out.mux(packet)


def duration(path: Path) -> float:
    with av.open(str(path)) as container:
        return container.duration / 1_000_000


def test_long_recording_is_split_into_ten_minute_pieces(tmp_path):
    source = tmp_path / "long.m4a"
    make_m4a(source, 25 * 60)
    assert needs_split(source)
    pieces = split_audio(source, tmp_path)
    lengths = [duration(piece) for piece in pieces]
    assert len(pieces) == 3
    assert all(abs(length - 600) < 2 for length in lengths[:2])
    assert abs(sum(lengths) - 1500) < 3
    assert all(piece.stat().st_size < voice.SINGLE_REQUEST_BYTES for piece in pieces)


def test_exact_multiple_leaves_no_tiny_last_piece(tmp_path):
    source = tmp_path / "exact.m4a"
    make_m4a(source, 20 * 60)
    pieces = split_audio(source, tmp_path)
    assert len(pieces) == 2
    assert all(duration(piece) > 590 for piece in pieces)


def test_short_voice_is_sent_whole(tmp_path):
    source = tmp_path / "short.m4a"
    make_m4a(source, 30)
    assert not needs_split(source)


def test_long_transcript_joins_pieces_in_order_and_skips_silence(tmp_path):
    source = tmp_path / "long.m4a"
    make_m4a(source, 25 * 60)
    texts = iter(["первый", "", "третий"])
    calls = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(200, json={"text": next(texts)})

    whisper = GroqWhisper("k", "https://example.invalid/v1", "m", transport=httpx.MockTransport(handler))
    assert asyncio.run(whisper.transcribe(source)) == "первый\nтретий"
    assert len(calls) == 3
    assert not [entry for entry in tmp_path.iterdir() if entry.name.startswith(".long.m4a-parts-")]


def test_rate_limit_is_waited_out(tmp_path, monkeypatch):
    source = tmp_path / "short.m4a"
    make_m4a(source, 5)
    calls = []

    async def no_sleep(_delay):
        return None

    monkeypatch.setattr(voice.asyncio, "sleep", no_sleep)

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        if len(calls) < 5:
            return httpx.Response(429, headers={"retry-after": "1"})
        return httpx.Response(200, json={"text": "готово"})

    whisper = GroqWhisper("k", "https://example.invalid/v1", "m", transport=httpx.MockTransport(handler))
    assert asyncio.run(whisper.transcribe(source)) == "готово"
    assert len(calls) == 5


def test_unreadable_large_file_is_a_refusal(tmp_path):
    source = tmp_path / "junk.m4a"
    source.write_bytes(b"\0" * (voice.SINGLE_REQUEST_BYTES + 1))
    whisper = GroqWhisper(
        "k", "https://example.invalid/v1", "m",
        transport=httpx.MockTransport(lambda request: httpx.Response(200, json={"text": "x"})),
    )
    with pytest.raises(TranscriptionError):
        asyncio.run(whisper.transcribe(source))


def test_local_whisper_splits_long_recording(tmp_path):
    from starling.voice import LocalWhisper

    source = tmp_path / "long.m4a"
    make_m4a(source, 25 * 60)
    texts = iter([["первый"], [], ["третий"]])
    calls = []

    class Segment:
        def __init__(self, text):
            self.text = text

    class FakeModel:
        def transcribe(self, path):
            calls.append(path)
            return ([Segment(text) for text in next(texts)], None)

    whisper = LocalWhisper(model_factory=lambda *args: FakeModel())
    assert asyncio.run(whisper.transcribe(source)) == "первый\nтретий"
    assert len(calls) == 3
    assert all(str(path).endswith(".flac") for path in calls)
    assert not [entry for entry in tmp_path.iterdir() if entry.name.startswith(".long.m4a-parts-")]
