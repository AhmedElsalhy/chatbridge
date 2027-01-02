"""Outbox: hook delivery survives a crash after storing."""
from chatbridge import Channel, Customer, Direction, Message, MessageType
from chatbridge.core.handler import MessageHandler
from chatbridge.storage.postgres import PostgresStorage


def make(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    scheduled = []
    handler = MessageHandler({}, storage,
                             schedule_event=scheduled.append)
    return storage, handler, scheduled


def message():
    return Message(channel=Channel.WHATSAPP, external_id="m1",
                   customer=Customer(channel=Channel.WHATSAPP,
                                     external_id="2010", name="A"),
                   direction=Direction.INCOMING,
                   type=MessageType.TEXT, text="hello")


def test_event_written_with_message_and_delivered(tmp_path):
    storage, handler, scheduled = make(tmp_path)
    seen = []
    handler.on_message(seen.append)
    assert handler._store_and_announce(message()) is True
    assert seen == []  # hooks wait for the delivery task
    assert len(scheduled) == 1
    assert handler.deliver_event(scheduled[0]) is True
    assert [m.text for m in seen] == ["hello"]
    assert handler.deliver_event(scheduled[0]) is False  # done
    assert storage.list_pending_events(older_than_seconds=0) == []


def test_crash_before_delivery_recovers(tmp_path):
    storage, handler, scheduled = make(tmp_path)
    handler._store_and_announce(message())
    # Worker dies here: event stays pending, recovery finds it.
    pending = storage.list_pending_events(older_than_seconds=0)
    assert pending == scheduled
    seen = []
    handler.on_message(seen.append)
    assert handler.deliver_event(pending[0]) is True
    assert len(seen) == 1


def test_hook_failure_leaves_event_pending(tmp_path):
    storage, handler, scheduled = make(tmp_path)

    def boom(_message):
        raise RuntimeError("agent down")

    handler.on_message(boom)
    handler._store_and_announce(message())
    try:
        handler.deliver_event(scheduled[0])
    except RuntimeError:
        pass
    assert storage.list_pending_events(older_than_seconds=0) == scheduled
