"""Voice-note conversion: browser audio -> channel-compatible audio.

WhatsApp voice notes require OGG/Opus; Messenger takes MP3.
Requires FFmpeg on PATH.
"""
from __future__ import annotations

import shutil
import subprocess
from dataclasses import dataclass
from datetime import datetime, timezone

from ..core.enums import Channel

MAX_MEDIA_SIZE = 20 * 1024 * 1024


class VoiceConversionError(Exception):
    """Raised when voice audio cannot be converted."""


@dataclass(frozen=True)
class VoiceAttachment:
    """Converted voice audio ready to store and send."""
    content: bytes
    filename: str
    mime_type: str


def _ffmpeg_path() -> str:
    """Locate the FFmpeg executable or raise VoiceConversionError."""
    path = shutil.which("ffmpeg")
    if not path:
        raise VoiceConversionError(
            "FFmpeg is not installed or is not available in PATH")
    return path


def _run_ffmpeg(command: list[str], audio_data: bytes) -> bytes:
    """Run FFmpeg over audio bytes and return its output."""
    try:
        result = subprocess.run(
            [_ffmpeg_path(), *command], input=audio_data,
            stdout=subprocess.PIPE, stderr=subprocess.PIPE,
            check=False, timeout=60)
    except subprocess.TimeoutExpired as error:
        raise VoiceConversionError("Audio conversion timed out") from error
    except OSError as error:
        raise VoiceConversionError("Could not start FFmpeg") from error
    if result.returncode != 0 or not result.stdout:
        details = result.stderr.decode("utf-8", errors="replace").strip()
        raise VoiceConversionError(
            details or "FFmpeg could not convert the voice recording")
    return result.stdout


def _decode_to_wav(audio_data: bytes) -> bytes:
    """Decode recorded audio into WAV for conversion."""
    return _run_ffmpeg([
        "-hide_banner", "-loglevel", "error", "-i", "pipe:0",
        "-map", "0:a:0", "-map_metadata", "-1", "-vn",
        "-ac", "1", "-ar", "48000", "-c:a", "pcm_s16le",
        "-f", "wav", "pipe:1",
    ], audio_data)


def convert_to_ogg_opus(audio_data: bytes) -> bytes:
    """Convert browser audio into WhatsApp-compatible OGG/Opus."""
    if not audio_data:
        raise ValueError("Voice recording is empty")
    ogg = _run_ffmpeg([
        "-hide_banner", "-loglevel", "error", "-f", "wav", "-i", "pipe:0",
        "-map", "0:a:0", "-map_metadata", "-1", "-vn",
        "-ac", "1", "-ar", "48000", "-c:a", "libopus", "-b:a", "32k",
        "-vbr", "on", "-compression_level", "10", "-frame_duration", "20",
        "-application", "voip", "-f", "ogg", "pipe:1",
    ], _decode_to_wav(audio_data))
    if not ogg.startswith(b"OggS"):
        raise VoiceConversionError("FFmpeg output is not a valid OGG container")
    return ogg


def convert_to_mp3(audio_data: bytes) -> bytes:
    """Convert browser audio into an MP3 attachment for Messenger."""
    if not audio_data:
        raise ValueError("Voice recording is empty")
    mp3 = _run_ffmpeg([
        "-hide_banner", "-loglevel", "error", "-f", "wav", "-i", "pipe:0",
        "-map", "0:a:0", "-map_metadata", "-1", "-vn",
        "-ac", "1", "-ar", "44100", "-c:a", "libmp3lame", "-b:a", "64k",
        "-f", "mp3", "pipe:1",
    ], _decode_to_wav(audio_data))
    if not mp3:
        raise VoiceConversionError("FFmpeg produced an empty MP3 file")
    return mp3


def create_voice_attachment(file_data: bytes, filename: str,
                            mime_type: str | None,
                            channel: Channel | str) -> VoiceAttachment:
    """Validate and convert a voice recording for its target channel."""
    if not file_data:
        raise ValueError("Empty voice recording")
    if len(file_data) > MAX_MEDIA_SIZE:
        raise ValueError("Voice recording exceeds the 20 MB limit")

    name = (filename or "").lower()
    mime = (mime_type or "").lower().split(";")[0].strip()
    is_ogg = name.endswith((".ogg", ".oga")) or mime in {"audio/ogg", "audio/opus"}
    is_webm = name.endswith(".webm") or mime in {"audio/webm", "video/webm"}
    if not (is_ogg or is_webm):
        raise ValueError("Voice recording must be OGG or WebM audio")

    channel_name = channel.value if isinstance(channel, Channel) else channel
    if channel_name == Channel.WHATSAPP.value:
        if is_webm:
            file_data = convert_to_ogg_opus(file_data)
        extension, out_mime = "ogg", "audio/ogg"
    elif channel_name == Channel.MESSENGER.value:
        file_data = convert_to_mp3(file_data)
        extension, out_mime = "mp3", "audio/mpeg"
    else:
        raise ValueError("Voice messages are not supported for this channel")

    if not file_data:
        raise ValueError("Voice conversion produced an empty file")
    if len(file_data) > MAX_MEDIA_SIZE:
        raise ValueError("Converted voice recording exceeds the 20 MB limit")

    stamp = datetime.now(timezone.utc).timestamp()
    return VoiceAttachment(
        content=file_data,
        filename=f"voice-note-{stamp:.0f}.{extension}",
        mime_type=out_mime)
