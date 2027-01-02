import shutil

import pytest

from chatbridge import Channel, VoiceConversionError, create_voice_attachment
from chatbridge.services.voice import convert_to_mp3, convert_to_ogg_opus

needs_ffmpeg = pytest.mark.skipif(
    shutil.which("ffmpeg") is None, reason="FFmpeg not installed")


def test_rejects_empty():
    with pytest.raises(ValueError):
        create_voice_attachment(b"", "voice.webm", "audio/webm", "whatsapp")


def test_rejects_wrong_format():
    with pytest.raises(ValueError):
        create_voice_attachment(b"data", "voice.txt", "text/plain", "whatsapp")


def test_rejects_unknown_channel():
    with pytest.raises(ValueError):
        create_voice_attachment(b"data", "voice.ogg", "audio/ogg", "telegram")


def test_whatsapp_ogg_passes_through():
    attachment = create_voice_attachment(
        b"OggS-fake", "voice.ogg", "audio/ogg", Channel.WHATSAPP)
    assert attachment.content == b"OggS-fake"
    assert attachment.filename.endswith(".ogg")
    assert attachment.mime_type == "audio/ogg"


@needs_ffmpeg
def test_convert_roundtrip():
    import subprocess
    wav = subprocess.run(
        ["ffmpeg", "-hide_banner", "-loglevel", "error",
         "-f", "lavfi", "-i", "sine=frequency=440:duration=1",
         "-f", "wav", "pipe:1"],
        stdout=subprocess.PIPE, check=True).stdout
    assert convert_to_ogg_opus(wav).startswith(b"OggS")
    assert convert_to_mp3(wav)
