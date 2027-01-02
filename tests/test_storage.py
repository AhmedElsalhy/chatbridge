"""Storage tests on SQLite (same SQLAlchemy models as PostgreSQL)."""
import os
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from chatbridge.core.contracts import Customer, Message
from chatbridge.core.enums import Channel, Direction
from chatbridge.storage.local_media import LocalMediaStore
from chatbridge.storage.postgres import PostgresStorage


def msg(mid="1", name=None, phone=None):
    return Message(channel=Channel.WHATSAPP, external_id=mid,
                   customer=Customer(Channel.WHATSAPP, "999@lid",
                                     name=name, phone=phone),
                   direction=Direction.INCOMING, text="hi")


def test_save_dedupe_and_backfill():
    storage = PostgresStorage("sqlite://")
    assert storage.save_message(msg("1")) is True
    assert storage.save_message(msg("1")) is False       # duplicate
    assert storage.message_exists(Channel.WHATSAPP, "1")
    # Identity learned on a later message backfills the customer row.
    assert storage.save_message(msg("2", name="Ahmed", phone="2010")) is True
    from chatbridge.storage.schemas.customer import CustomerRow
    from sqlalchemy import select
    with storage._sessions() as session:
        customer = session.scalar(select(CustomerRow))
        assert customer.name == "Ahmed" and customer.phone == "2010"


def test_local_media_cleanup():
    with tempfile.TemporaryDirectory() as tmp:
        store = LocalMediaStore(tmp)
        old = store.save("old.jpg", b"x")
        new = store.save("new.jpg", b"y")
        past = time.time() - 40 * 86400
        os.utime(old, (past, past))
        assert store.delete_older_than(30) == 1
        assert not Path(old).exists() and Path(new).exists()
