"""Outgoing echoes must not trigger hooks or duplicate storage."""
from chatbridge import Channel, Customer, Direction, Message, MessageType
from chatbridge.core.handler import MessageHandler
from chatbridge.storage.postgres import PostgresStorage


def msg(external_id, direction):
    return Message(channel=Channel.WHATSAPP, external_id=external_id,
                   customer=Customer(channel=Channel.WHATSAPP,
                                     external_id="2010", name="A"),
                   direction=direction, type=MessageType.TEXT,
                   text="hi")


def test_outgoing_echo_no_hook_no_duplicate(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    handler = MessageHandler({}, storage)
    seen = []
    handler.on_message(seen.append)
    # Our sent message, stored under a stable id.
    storage.save_message(msg("out-1", Direction.OUTGOING))
    storage.set_provider_id("out-1", "wa-123")
    # WAHA echoes it back under the provider id.
    assert handler._store_and_announce(
        msg("wa-123", Direction.OUTGOING)) is False
    assert seen == []
    # A phone-sent message still stores, but fires no hook.
    assert handler._store_and_announce(
        msg("wa-999", Direction.OUTGOING)) is True
    assert seen == []
    # Incoming still fires.
    assert handler._store_and_announce(
        msg("wa-555", Direction.INCOMING)) is True
    assert len(seen) == 1


def test_pending_own_send_is_recoverable_phone_echo_is_not(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    storage.save_message(msg("out-9", Direction.OUTGOING))
    storage.save_message(msg("wa-phone", Direction.OUTGOING))
    stuck = storage.list_stuck_outgoing(older_than_seconds=-1)
    ids = [s.message.external_id for s in stuck]
    assert ids == ["out-9"]
