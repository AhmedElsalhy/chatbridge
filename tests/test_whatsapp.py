"""WAHA adapter tests on payload shapes seen in live WAHA traffic."""
import hashlib
import hmac
import sys
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from chatbridge.channels.whatsapp import WhatsAppWAHA
from chatbridge.core.enums import Direction, MessageType


def adapter(secret=None):
    return WhatsAppWAHA("http://localhost:3000", "session_x", "key",
                        webhook_secret=secret)


def incoming(**over):
    payload = {"event": "message.any", "session": "session_x", "payload": {
        "id": "false_2010@c.us_ABC", "from": "201012345678@c.us",
        "to": "201099999999@c.us", "fromMe": False, "body": "hello",
        "notifyName": "Ahmed", "timestamp": 1767225600, "hasMedia": False}}
    payload["payload"].update(over)
    return payload


def test_incoming_text():
    msgs = adapter().parse_webhook(incoming())
    assert len(msgs) == 1
    m = msgs[0]
    assert m.direction is Direction.INCOMING and m.text == "hello"
    assert m.customer.name == "Ahmed"
    assert m.customer.phone == "201012345678"


def test_ignores_other_events_and_groups():
    a = adapter()
    assert a.parse_webhook({"event": "session.status", "payload": {}}) == []
    assert a.parse_webhook(incoming(**{"from": "123@g.us"})) == []


def test_outgoing_from_phone():
    msgs = adapter().parse_webhook(incoming(
        fromMe=True, **{"from": "201099999999@c.us", "to": "201012345678@c.us"}))
    assert msgs[0].direction is Direction.OUTGOING
    assert msgs[0].customer.external_id == "201012345678@c.us"


def test_lid_resolves_phone():
    class Resp:
        text = '{"pn": "201012345678@c.us"}'
        def raise_for_status(self): pass
        def json(self): return {"pn": "201012345678@c.us"}
    with patch("chatbridge.channels.whatsapp.requests.get", return_value=Resp()):
        msgs = adapter().parse_webhook(incoming(**{"from": "999@lid"}))
    assert msgs[0].customer.phone == "201012345678"


def test_media_type_from_mime():
    msgs = adapter().parse_webhook(incoming(
        hasMedia=True, body="",
        media={"url": "http://x/api/files/a.jpg", "mimetype": "image/jpeg"}))
    assert msgs[0].type is MessageType.IMAGE
    assert msgs[0].media.url.endswith("a.jpg")


def test_hmac_signature():
    a = adapter(secret="s3cret")
    body = b'{"event":"message.any"}'
    sig = hmac.new(b"s3cret", body, hashlib.sha512).hexdigest()
    assert a.verify_webhook(body, sig)
    assert not a.verify_webhook(body, "deadbeef")
    assert adapter().verify_webhook(body, None)  # no secret configured


def test_name_from_push_name():
    payload = incoming()
    del payload["payload"]["notifyName"]
    payload["payload"]["_data"] = {"pushName": "Ahmed Salem"}
    msgs = adapter().parse_webhook(payload)
    assert msgs[0].customer.name == "Ahmed Salem"
