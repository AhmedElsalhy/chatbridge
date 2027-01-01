"""Meta adapter tests on webhook shapes seen live in Omnichannel."""
import hashlib
import hmac
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from chatbridge.channels.messenger import MessengerMeta
from chatbridge.core.models import Direction, MessageType


def adapter(secret=None):
    return MessengerMeta("1314", "token", app_secret=secret)


def payload(message):
    return {"object": "page", "entry": [{"id": "1314", "messaging": [
        {"sender": {"id": "psid-1"}, "recipient": {"id": "1314"},
         "timestamp": 1767225600000, "message": message}]}]}


def no_name(self, psid):
    return None


def test_incoming_text():
    with patch.object(MessengerMeta, "_customer_name", no_name):
        msgs = adapter().parse_webhook(payload({"mid": "m_1", "text": "hi"}))
    assert len(msgs) == 1
    assert msgs[0].direction is Direction.INCOMING
    assert msgs[0].customer.external_id == "psid-1"
    assert msgs[0].text == "hi"


def test_echo_ignored():
    with patch.object(MessengerMeta, "_customer_name", no_name):
        msgs = adapter().parse_webhook(
            payload({"mid": "m_2", "text": "hi", "is_echo": True}))
    assert msgs == []


def test_attachment():
    with patch.object(MessengerMeta, "_customer_name", no_name):
        msgs = adapter().parse_webhook(payload({"mid": "m_3", "attachments": [
            {"type": "image", "payload": {"url": "https://x/photo.jpg"}}]}))
    assert msgs[0].type is MessageType.IMAGE
    assert msgs[0].media.filename == "photo.jpg"


def test_signature():
    a = adapter(secret="appsecret")
    body = b'{"object":"page"}'
    sig = "sha256=" + hmac.new(b"appsecret", body, hashlib.sha256).hexdigest()
    assert a.verify_webhook(body, sig)
    assert not a.verify_webhook(body, "sha256=deadbeef")
    assert adapter().verify_webhook(body, None)
