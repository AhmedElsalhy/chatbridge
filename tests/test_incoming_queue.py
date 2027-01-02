"""Incoming webhooks are queued; incoming and outgoing use two queues."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from chatbridge import ChatBridge
from chatbridge.core.contracts import Customer, Message
from chatbridge.core.enums import Channel, Direction
from chatbridge.core.handler import MessageHandler
from chatbridge.core.interfaces import ChannelAdapter
from chatbridge.storage.postgres import PostgresStorage
from chatbridge.tasks.celery_tasks import make_celery


class FakeAdapter(ChannelAdapter):
    channel = Channel.WHATSAPP

    def parse_webhook(self, payload):
        return [Message(channel=self.channel, external_id=payload["id"],
                        customer=Customer(self.channel, "2010@c.us",
                                          name="Ahmed"),
                        direction=Direction.INCOMING, text=payload["text"])]

    def verify_webhook(self, body, signature):
        return signature != "bad"

    def send_text(self, customer, text):
        return "sent-1"

    def send_media(self, customer, file_path, caption=None):
        return "sent-2"


def test_queues_incoming_outgoing_hooks():
    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0")
    assert {q.name for q in app.conf.task_queues} == {
        "chatbridge.incoming", "chatbridge.outgoing",
        "chatbridge.hooks"}
    routes = app.conf.task_routes
    assert routes["chatbridge.process_webhook"]["queue"] == \
        "chatbridge.incoming"
    assert routes["chatbridge.send_text"]["queue"] == "chatbridge.outgoing"
    assert routes["chatbridge.send_media"]["queue"] == "chatbridge.outgoing"
    assert routes["chatbridge.deliver_event"]["queue"] == \
        "chatbridge.hooks"


def test_process_webhook_task_stores_and_dedupes(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    handler = MessageHandler({"whatsapp": FakeAdapter()}, storage)
    seen = []
    handler.on_message(seen.append)
    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0",
                      storage=storage, handler=handler)
    payload = {"id": "wamid.1", "text": "hi"}
    first = app.chatbridge_process_webhook.apply(
        args=("whatsapp", payload)).get()
    second = app.chatbridge_process_webhook.apply(
        args=("whatsapp", payload)).get()
    assert first == 1 and second == 0
    assert len(seen) == 1
    assert len(storage.list_conversations()) == 1


def test_handle_webhook_verifies_then_queues(tmp_path):
    kit = ChatBridge(
        channels={"whatsapp": FakeAdapter()},
        channel_configs={"whatsapp": {"webhook_secret": "s"}},
        database_url=f"sqlite:///{tmp_path}/t.db",
        broker_url="amqp://guest:guest@localhost//",
        backend_url="redis://localhost:6379/0",
        media_root=tmp_path / "media")
    queued = []
    kit.celery.chatbridge_process_webhook.delay = \
        lambda *args: queued.append(args)
    assert kit.handle_webhook("whatsapp", {"id": "1", "text": "hi"},
                              b"{}", "bad") is False
    assert queued == []
    assert kit.handle_webhook("whatsapp", {"id": "1", "text": "hi"},
                              b"{}", "good") is True
    assert queued == [("whatsapp", {"id": "1", "text": "hi"})]
    # Nothing is stored until the worker processes the queued payload.
    assert kit.list_conversations() == []


def test_customer_lock_serializes_same_customer(tmp_path):
    import threading
    import time
    from contextlib import contextmanager

    class ThreadLock:
        def __init__(self):
            self._locks = {}
            self._guard = threading.Lock()

        @contextmanager
        def acquire(self, channel, external_id):
            with self._guard:
                lock = self._locks.setdefault((channel, external_id),
                                              threading.Lock())
            with lock:
                yield

    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    handler = MessageHandler({"whatsapp": FakeAdapter()}, storage,
                             lock=ThreadLock())
    active = {"now": 0, "max": 0}

    def slow_hook(message):
        active["now"] += 1
        active["max"] = max(active["max"], active["now"])
        time.sleep(0.05)
        active["now"] -= 1

    handler.on_message(slow_hook)
    threads = [threading.Thread(
        target=handler.process_webhook,
        args=("whatsapp", {"id": f"wamid.{i}", "text": "hi"}))
        for i in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert active["max"] == 1
    assert len(storage.list_messages(
        storage.list_conversations()[0].id)) == 4


def test_kit_builds_redis_lock_from_backend(tmp_path):
    from chatbridge.services.locking import (NullCustomerLock,
                                             RedisCustomerLock)
    kit = ChatBridge(
        channels={"whatsapp": FakeAdapter()},
        channel_configs={"whatsapp": {"webhook_secret": "s"}},
        database_url=f"sqlite:///{tmp_path}/t.db",
        broker_url="amqp://guest:guest@localhost//",
        backend_url="redis://localhost:6379/0",
        media_root=tmp_path / "media",
        celery_options={"lock_expire": 30})
    assert isinstance(kit.handler._lock, RedisCustomerLock)
    assert kit.handler._lock._expire == 30
    kit2 = ChatBridge(
        channels={"whatsapp": FakeAdapter()},
        channel_configs={"whatsapp": {"webhook_secret": "s"}},
        database_url=f"sqlite:///{tmp_path}/t2.db",
        broker_url="amqp://guest:guest@localhost//",
        backend_url="",
        media_root=tmp_path / "media")
    assert isinstance(kit2.handler._lock, NullCustomerLock)


def test_queues_have_separate_exchanges_and_routing_keys():
    """Incoming and outgoing must not share an exchange/routing key."""
    from chatbridge.tasks.celery_tasks import make_celery

    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0")
    queues = app.amqp.queues
    incoming = queues["chatbridge.incoming"]
    outgoing = queues["chatbridge.outgoing"]
    assert incoming.exchange.name == "chatbridge.incoming"
    assert incoming.routing_key == "chatbridge.incoming"
    assert outgoing.exchange.name == "chatbridge.outgoing"
    assert outgoing.routing_key == "chatbridge.outgoing"


def test_irrelevant_events_never_reach_the_queue():
    """Group/status/echo traffic is dropped before queueing."""
    from chatbridge.channels.messenger import MessengerMeta
    from chatbridge.channels.whatsapp import WhatsAppWAHA

    wa = WhatsAppWAHA("http://waha", "default", "key", "secret")
    group = {"event": "message.any",
             "payload": {"id": "1", "from": "123@g.us", "fromMe": False}}
    direct = {"event": "message.any",
              "payload": {"id": "2", "from": "2010@c.us", "fromMe": False}}
    assert wa.is_relevant(group) is False
    assert wa.is_relevant(direct) is True
    assert wa.is_relevant({"event": "message.ack", "payload": {}}) is False

    fb = MessengerMeta("page", "token", "verify", "secret")
    echo = {"entry": [{"messaging": [
        {"message": {"mid": "m1", "is_echo": True}}]}]}
    real = {"entry": [{"messaging": [{"message": {"mid": "m2"}}]}]}
    assert fb.is_relevant(echo) is False
    assert fb.is_relevant(real) is True
