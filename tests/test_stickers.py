"""Sticker parsing and sending on both channels."""
import pytest

from chatbridge.channels.messenger import MessengerMeta
from chatbridge.channels.whatsapp import WhatsAppWAHA
from chatbridge.core.contracts import Customer
from chatbridge.core.enums import Channel, MessageType

WA = WhatsAppWAHA(base_url="http://x", api_key="k", session="s")
MS = MessengerMeta(page_id="1", page_token="t")
CUST_WA = Customer(channel=Channel.WHATSAPP, external_id="201@c.us")
CUST_MS = Customer(channel=Channel.MESSENGER, external_id="42")


def test_whatsapp_sticker_parses_as_sticker():
    payload = {"event": "message.any", "payload": {
        "id": "m1", "from": "201@c.us", "fromMe": False,
        "type": "sticker", "hasMedia": True, "timestamp": 1,
        "media": {"url": "http://x/s.webp", "mimetype": "image/webp"}}}
    (msg,) = WA.parse_webhook(payload)
    assert msg.type is MessageType.STICKER


def test_messenger_sticker_attachment_and_id():
    for attachment in (
            {"type": "sticker", "payload": {"sticker_id": 7,
                                            "url": "http://x/s.png"}},
            {"type": "image", "payload": {"sticker_id": 7,
                                          "url": "http://x/s.png"}}):
        payload = {"entry": [{"messaging": [{
            "sender": {"id": "42"}, "timestamp": 1,
            "message": {"mid": "m1", "attachments": [attachment]}}]}]}
        (msg,) = MS.parse_webhook(payload)
        assert msg.type is MessageType.STICKER


def test_whatsapp_send_sticker_requires_webp(tmp_path):
    png = tmp_path / "s.png"
    png.write_bytes(b"x")
    with pytest.raises(ValueError, match="WebP"):
        WA.send_sticker(CUST_WA, png)
    with pytest.raises(ValueError, match="file_path"):
        WA.send_sticker(CUST_WA)


def test_messenger_send_sticker_requires_id():
    with pytest.raises(ValueError, match="sticker_id"):
        MS.send_sticker(CUST_MS, file_path="s.webp")
