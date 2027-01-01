import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from chatbridge.core.models import (Channel, Customer, Direction, Message,
                                    MessageType)
from chatbridge.storage.postgres import PostgresStorage
from chatbridge.tasks.celery_tasks import make_celery


def test_celery_defaults_are_at_least_once():
    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0")
    assert app.conf.task_acks_late is True
    assert app.conf.task_reject_on_worker_lost is True
    assert app.conf.worker_prefetch_multiplier == 1
    assert app.conf.task_soft_time_limit == 120
    assert app.conf.task_time_limit == 180


def test_celery_options_override():
    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0",
                      max_retries=5, prefetch_multiplier=4)
    assert app.conf.worker_prefetch_multiplier == 4
    assert app.tasks["chatbridge.send_text"].max_retries == 5


def test_claim_outgoing_once(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    customer = Customer(Channel.WHATSAPP, "2010@c.us", name="Ahmed")
    storage.save_message(Message(
        channel=Channel.WHATSAPP, external_id="out-1", customer=customer,
        direction=Direction.OUTGOING, type=MessageType.TEXT, text="hi"))
    assert storage.claim_outgoing("out-1") is True
    assert storage.claim_outgoing("out-1") is False  # already sending
    storage.set_status("out-1", "sent")
    assert storage.claim_outgoing("out-1") is False  # already sent
    storage.set_status("out-1", "failed")
    assert storage.claim_outgoing("out-1") is True   # retry may claim


def test_cleanup_removes_incoming_and_outgoing(tmp_path):
    import os
    import time

    from chatbridge.storage.local_media import LocalMediaStore
    store = LocalMediaStore(tmp_path)
    old_in = tmp_path / "old-in.jpg"
    old_in.write_bytes(b"x")
    (tmp_path / "outgoing").mkdir()
    old_out = tmp_path / "outgoing" / "old-out.pdf"
    old_out.write_bytes(b"x")
    new = tmp_path / "new.jpg"
    new.write_bytes(b"x")
    past = time.time() - 31 * 86400
    os.utime(old_in, (past, past))
    os.utime(old_out, (past, past))
    assert store.delete_older_than(30) == 2
    assert new.exists() and not old_in.exists() and not old_out.exists()
