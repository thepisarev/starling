from __future__ import annotations

import asyncio
import shutil
import tempfile
from pathlib import Path


import httpx

from .i18n import tr


class TranscriptionError(RuntimeError):
    pass


class TemporaryTranscriptionError(TranscriptionError):
    """The provider or the network failed; the same audio may succeed later."""


AUDIO_TYPES = {".ogg": "audio/ogg", ".oga": "audio/ogg", ".opus": "audio/ogg", ".mp3": "audio/mpeg",
               ".m4a": "audio/mp4", ".mp4": "audio/mp4", ".wav": "audio/wav", ".flac": "audio/flac",
               ".webm": "audio/webm"}


# One request to the provider takes at most 25 MB. Larger or longer recordings
# are re-encoded to 16 kHz mono FLAC and sent in ten-minute pieces.
SINGLE_REQUEST_BYTES = 20 * 1024 * 1024
SINGLE_REQUEST_SECONDS = 15 * 60
CHUNK_SECONDS = 10 * 60
CHUNK_RATE = 16000


def audio_duration(path: Path) -> float | None:
    try:
        import av
    except ImportError:
        return None
    try:
        with av.open(str(path)) as container:
            if container.duration:
                return container.duration / 1_000_000
            stream = next(iter(container.streams.audio), None)
            if stream is not None and stream.duration and stream.time_base:
                return float(stream.duration * stream.time_base)
    except Exception:
        return None
    return None


def needs_split(path: Path) -> bool:
    if path.stat().st_size > SINGLE_REQUEST_BYTES:
        return True
    duration = audio_duration(path)
    return duration is not None and duration > SINGLE_REQUEST_SECONDS


def split_audio(path: Path, directory: Path, chunk_seconds: int = CHUNK_SECONDS) -> list[Path]:
    """Decode any audio once and write consecutive mono FLAC pieces."""
    try:
        import av
    except ImportError:
        raise TranscriptionError(tr('audio_split')) from None
    pieces: list[Path] = []
    limit = chunk_seconds * CHUNK_RATE
    output = stream = None
    written = 0

    def close() -> None:
        nonlocal output, stream
        if output is not None:
            for packet in stream.encode(None):
                output.mux(packet)
            output.close()
        output = stream = None

    def open_next() -> None:
        nonlocal output, stream, written
        piece = directory / f"part-{len(pieces):04d}.flac"
        pieces.append(piece)
        output = av.open(str(piece), "w", format="flac")
        stream = output.add_stream("flac", rate=CHUNK_RATE, layout="mono")
        written = 0

    try:
        with av.open(str(path)) as source:
            audio = next(iter(source.streams.audio), None)
            if audio is None:
                raise TranscriptionError(tr('audio_track'))
            resampler = av.AudioResampler(format="s16", layout="mono", rate=CHUNK_RATE)
            for frame in source.decode(audio):
                frame.pts = None
                for chunk in resampler.resample(frame):
                    if output is None or written >= limit:
                        close()
                        open_next()
                    for packet in stream.encode(chunk):
                        output.mux(packet)
                    written += chunk.samples
            for chunk in resampler.resample(None):
                # The resampler tail belongs to the current piece.
                if output is None:
                    open_next()
                for packet in stream.encode(chunk):
                    output.mux(packet)
                written += chunk.samples
        close()
        # A piece of a fraction of a second (the last frame after an exact
        # multiple of ten minutes) is refused by the provider: drop it.
        if len(pieces) > 1 and written < CHUNK_RATE:
            pieces.pop().unlink(missing_ok=True)
    except TranscriptionError:
        raise
    except Exception:
        raise TranscriptionError(tr('audio_read')) from None
    if not pieces:
        raise TranscriptionError(tr('audio_empty'))
    return pieces


async def _transcribe_in_pieces(transcribe_one, path: Path) -> str:
    """Transcribe a recording, splitting it into pieces when it is too large or long.

    Shared by every backend: a short recording goes straight through, a long
    one is re-encoded into ten-minute FLAC pieces and the per-piece texts are
    joined in order. A silent piece inside a long recording is normal and
    skipped; silence everywhere is an error.
    """
    if not await asyncio.to_thread(needs_split, path):
        return await transcribe_one(path)
    directory = Path(tempfile.mkdtemp(prefix=f".{path.name}-parts-", dir=path.parent))
    try:
        pieces = await asyncio.to_thread(split_audio, path, directory)
        texts = []
        for piece in pieces:
            try:
                texts.append(await transcribe_one(piece))
            except TranscriptionError as exc:
                # A silent piece is normal inside a long recording.
                if type(exc) is not TranscriptionError or str(exc) != tr("audio_silent"):
                    raise
        if not texts:
            raise TranscriptionError(tr('audio_silent'))
        return "\n".join(texts)
    finally:
        shutil.rmtree(directory, ignore_errors=True)


class GroqWhisper:
    def __init__(
        self,
        api_key: str,
        base_url: str,
        model: str,
        *,
        transport: httpx.AsyncBaseTransport | None = None,
        total_timeout: float = 600.0,
    ) -> None:
        self._api_key = api_key
        self._url = f"{base_url.rstrip('/')}/audio/transcriptions"
        self._model = model
        self._transport = transport
        self._total_timeout = total_timeout

    @property
    def label(self) -> str:
        return self._model

    async def transcribe(self, path: Path) -> str:
        return await _transcribe_in_pieces(self._transcribe_one, path)

    async def _transcribe_one(self, path: Path) -> str:
        try:
            return await asyncio.wait_for(self._transcribe(path), self._total_timeout)
        except asyncio.TimeoutError:
            raise TemporaryTranscriptionError(tr('audio_timeout')) from None

    async def _transcribe(self, path: Path) -> str:
        refused = False
        attempts = 3
        attempt = 0
        while attempt < attempts:
            attempt += 1
            try:
                async with httpx.AsyncClient(
                    timeout=90.0, transport=self._transport
                ) as client:
                    with path.open("rb") as audio:
                        response = await client.post(
                            self._url,
                            headers={"Authorization": f"Bearer {self._api_key}"},
                            data={"model": self._model, "response_format": "json"},
                            files={"file": (path.name, audio,
                                            AUDIO_TYPES.get(path.suffix.lower(), "audio/ogg"))},
                        )
                response.raise_for_status()
                text = str(response.json().get("text") or "").strip()
                if not text:
                    raise TranscriptionError(tr('audio_silent'))
                return text
            except TranscriptionError:
                raise
            except httpx.HTTPStatusError as exc:
                status = exc.response.status_code
                if 400 <= status < 500 and status != 429:
                    refused = True
                    break
                if status == 429:
                    # Rate limits are per hour of audio: long recordings wait them out.
                    attempts = 8
                    try:
                        delay = float(exc.response.headers.get("retry-after") or 0)
                    except ValueError:
                        delay = 0.0
                    if attempt < attempts:
                        await asyncio.sleep(min(60.0, max(2.0 ** min(attempt, 5), delay)))
                    continue
                if attempt < attempts:
                    await asyncio.sleep(2 ** (attempt - 1))
            except (httpx.HTTPError, OSError, ValueError):
                if attempt < attempts:
                    await asyncio.sleep(2 ** (attempt - 1))
        # Provider errors may embed URLs or credentials. Keep them out of the
        # public exception chain (the caller can safely log this exception).
        if refused:
            raise TranscriptionError(tr('audio_rejected')) from None
        raise TemporaryTranscriptionError(tr('audio_failed')) from None


class LocalWhisper:
    """On-device transcription with faster-whisper (no network, no API key).

    The faster-whisper package is an optional dependency: it is imported
    lazily on the first transcription, so the bot still starts without it.
    The model downloads on first use (~75 MB for ``tiny``) and is cached by
    faster-whisper. Pass ``model_factory`` in tests to avoid the real model.
    """

    def __init__(
        self,
        model: str = "tiny",
        *,
        device: str = "auto",
        compute_type: str = "default",
        model_factory=None,
    ) -> None:
        self._model_name = model
        self._device = device
        self._compute_type = compute_type
        self._model_factory = model_factory
        self._model = None

    @property
    def label(self) -> str:
        return f"{self._model_name} (local)"

    def _ensure_model(self):
        if self._model is None:
            if self._model_factory is not None:
                self._model = self._model_factory(
                    self._model_name, self._device, self._compute_type
                )
            else:
                try:
                    from faster_whisper import WhisperModel
                except ImportError:
                    raise TranscriptionError(tr("audio_local_unavailable")) from None
                try:
                    self._model = WhisperModel(
                        self._model_name, device=self._device, compute_type=self._compute_type
                    )
                except Exception:
                    raise TranscriptionError(tr("audio_failed")) from None
        return self._model

    async def transcribe(self, path: Path) -> str:
        return await _transcribe_in_pieces(self._transcribe_one, path)

    async def _transcribe_one(self, path: Path) -> str:
        model = await asyncio.to_thread(self._ensure_model)
        try:
            text = await asyncio.to_thread(self._transcribe_sync, model, path)
        except TranscriptionError:
            raise
        except Exception:
            raise TranscriptionError(tr("audio_failed")) from None
        if not text:
            raise TranscriptionError(tr("audio_silent"))
        return text

    @staticmethod
    def _transcribe_sync(model, path: Path) -> str:
        # Consume the segment generator inside the worker thread: iterating
        # it is where the inference happens.
        segments, _info = model.transcribe(str(path))
        return " ".join(segment.text.strip() for segment in segments).strip()


def build_transcriber(config):
    """Pick the transcription backend for a config.

    An STT endpoint (STT_API_KEY) wins; without one, voice notes are
    transcribed on-device with faster-whisper; ``local_stt_model`` None
    (STT_LOCAL_MODEL=off) means text only.
    """
    if config.groq_api_key:
        return GroqWhisper(config.groq_api_key, config.groq_base_url, config.groq_model)
    if config.local_stt_model:
        return LocalWhisper(config.local_stt_model)
    return None
