"""Handler pipeline tests with a fake adapter + in-memory storage.
No channel, framework, or database involved."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from chatbridge.core.handler import MessageHandler
from chatbridge.core.interfaces import ChannelAdapter
from chatbridge.core.contracts import Customer, Message
from chatbridge.core.enums import Channel, Direction


class FakeAdapter(ChannelAdapter):
    channel = Channel.WHATSAPP

    def parse_webhook(self, payload):
        return [Message(channel=self.channel, external_id=payload["id"],
                        customer=Customer(self.channel, "2010@c.us", name="Ahmed"),
                        direction=Direction.INCOMING, text=payload["text"])]

    def verify_webhook(self, body, signature):
        return signature != "bad"

    def send_text(self, customer, text):
        return "sent-1"

    def send_media(self, customer, file_path, caption=None):
        return "sent-2"


class MemoryStorage:
    def __init__(self):
        self.messages = {}

    def save_message(self, message):
        key = (message.channel, message.external_id)
        if key in self.messages:
            return False
        self.messages[key] = message
        return True

    def message_exists(self, channel, external_id):
        return (channel, external_id) in self.messages


def make():
    storage = MemoryStorage()
    handler = MessageHandler({"whatsapp": FakeAdapter()}, storage)
    return handler, storage


def test_stores_and_calls_hook():
    handler, storage = make()
    seen = []
    handler.on_message(seen.append)
    out = handler.handle_webhook("whatsapp", {"id": "1", "text": "hi"})
    assert len(out) == 1 and len(seen) == 1 and len(storage.messages) == 1


def test_duplicate_is_ignored():
    handler, storage = make()
    handler.handle_webhook("whatsapp", {"id": "1", "text": "hi"})
    out = handler.handle_webhook("whatsapp", {"id": "1", "text": "hi"})
    assert out == [] and len(storage.messages) == 1


def test_bad_signature_rejected():
    handler, storage = make()
    out = handler.handle_webhook("whatsapp", {"id": "1", "text": "hi"},
                                 body=b"{}", signature="bad")
    assert out == [] and storage.messages == {}
