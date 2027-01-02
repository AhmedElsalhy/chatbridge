"""Read API + bring-your-own storage."""
from datetime import datetime, timedelta, timezone

from chatbridge import (Channel, ChatBridge, Customer, Direction, Message,
                        MessageType)
from chatbridge.storage.postgres import PostgresStorage


def _message(external_id, customer, text, minutes_ago=0,
             direction=Direction.INCOMING):
    return Message(
        channel=customer.channel, external_id=external_id,
        customer=customer, direction=direction, type=MessageType.TEXT,
        text=text,
        timestamp=datetime.now(timezone.utc) - timedelta(minutes=minutes_ago))


def test_read_api_lists_threads_and_messages():
    storage = PostgresStorage("sqlite://")
    alice = Customer(Channel.WHATSAPP, "111@c.us", name="Alice",
                     phone="+20111")
    bob = Customer(Channel.MESSENGER, "psid-2", name="Bob")
    storage.save_message(_message("m1", alice, "hi", minutes_ago=10))
    storage.save_message(_message("m2", bob, "hello", minutes_ago=5))
    storage.save_message(_message("out-1", alice, "reply", minutes_ago=1,
                                  direction=Direction.OUTGOING))

    conversations = storage.list_conversations()
    assert [c.customer.name for c in conversations] == ["Alice", "Bob"]
    assert conversations[0].last_message == "reply"
    assert conversations[0].customer.phone == "+20111"

    messages = storage.list_messages(conversations[0].id)
    assert [m.message.text for m in messages] == ["hi", "reply"]
    assert messages[1].status == "pending"

    assert storage.get_customer(conversations[1].id).name == "Bob"
    assert storage.get_customer(9999) is None
    assert storage.list_messages(9999) == []


class FakeStorage:
    """A project's own database, satisfying the Storage protocol."""

    def __init__(self):
        self.saved = []

    def save_message(self, message):
        self.saved.append(message)
        return True

    def message_exists(self, channel, external_id):
        return any(m.external_id == external_id for m in self.saved)

    def list_conversations(self, limit=50, offset=0):
        return []

    def list_messages(self, conversation_id, limit=50, before_id=None):
        return []

    def get_customer(self, conversation_id):
        return None

    def claim_outgoing(self, external_id):
        return True

    def list_stuck_outgoing(self, older_than_seconds):
        return []

    def reset_stuck_outgoing(self, external_id, older_than_seconds):
        return False

    def set_status(self, external_id, status):
        pass


def test_chatbridge_accepts_custom_storage(tmp_path):
    fake = FakeStorage()
    chatbridge = ChatBridge(
        channels={}, channel_configs={"whatsapp": {"webhook_secret": "s"}},
        broker_url="memory://", backend_url="cache+memory://",
        media_root=str(tmp_path), storage=fake)
    assert chatbridge.storage is fake
    assert chatbridge.list_conversations() == []
    customer = Customer(Channel.WHATSAPP, "111@c.us")
    chatbridge.send_text(customer, "hi")
    assert fake.saved[0].text == "hi"
