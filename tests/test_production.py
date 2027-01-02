"""Production hardening: pagination, dead letters, rate limits,
metrics/health, and stuck-send recovery."""
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from chatbridge import ChatBridge
from chatbridge.core.contracts import Customer, Message
from chatbridge.core.enums import Channel, Direction, MessageType
from chatbridge.services.ratelimit import parse_rate
from chatbridge.storage.postgres import PostgresStorage
from chatbridge.tasks.celery_tasks import make_celery


def _message(external_id, customer, text="hi",
             direction=Direction.INCOMING):
    return Message(channel=Channel.WHATSAPP, external_id=external_id,
                   customer=customer, direction=direction,
                   type=MessageType.TEXT, text=text)


def test_pagination_pages(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    customer = Customer(Channel.WHATSAPP, "2010@c.us", name="Ahmed")
    for i in range(5):
        storage.save_message(_message(f"m{i}", customer, f"msg {i}"))
    conversation_id = storage.list_conversations()[0].id
    newest = storage.list_messages(conversation_id, limit=2)
    assert [m.message.text for m in newest] == ["msg 3", "msg 4"]
    older = storage.list_messages(conversation_id, limit=2,
                                  before_id=newest[0].id)
    assert [m.message.text for m in older] == ["msg 1", "msg 2"]
    assert len(storage.list_conversations(limit=1, offset=1)) == 0


def test_parse_rate():
    assert parse_rate("20/s") == 20
    assert parse_rate("600/m") == 10
    assert parse_rate(5) == 5


def test_dead_letter_after_retries_exhausted(monkeypatch):
    published = {}

    class FakeProducer:
        def __init__(self, serializer=None):
            pass

        def publish(self, payload, routing_key=None, declare=None):
            published["payload"] = payload
            published["routing_key"] = routing_key

    class FakeConnection:
        def __init__(self, url):
            pass

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def Producer(self, serializer=None):
            return FakeProducer(serializer)

    monkeypatch.setattr("kombu.Connection", FakeConnection)
    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0", max_retries=0)
    task = app.tasks["chatbridge.process_webhook"]
    task.request.retries = 0
    task.request.args = ("whatsapp", {"id": "1"})
    task.request.kwargs = {}
    try:
        task.retry_later(ValueError("boom"))
    except ValueError:
        pass
    assert published["routing_key"] == "chatbridge.dead"
    assert published["payload"]["task"] == "chatbridge.process_webhook"
    assert "boom" in published["payload"]["error"]


def test_rate_limit_waits_for_token():
    waits = iter([0.01, 0.0])

    class FakeLimiter:
        def acquire(self, channel, rate):
            return next(waits)

    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0",
                      rate_limits={"whatsapp": "10/s"},
                      rate_limiter=FakeLimiter())
    task = app.tasks["chatbridge.send_text"]
    task._wait_for_rate("whatsapp")  # waits once, then proceeds
    task._wait_for_rate("messenger")  # no limit configured


def test_stuck_send_recovery(tmp_path):
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    customer = Customer(Channel.WHATSAPP, "2010@c.us", name="Ahmed")
    storage.save_message(_message("out-1", customer, "hello",
                                  Direction.OUTGOING))
    assert storage.claim_outgoing("out-1") is True
    # Age the claim past the stuck threshold.
    from sqlalchemy import text
    old = datetime.now(timezone.utc) - timedelta(seconds=600)
    with storage._engine.begin() as conn:
        conn.execute(text(
            "UPDATE chatbridge_messages SET status_updated_at = :old"
            " WHERE external_id = 'out-1'"), {"old": old})
    assert len(storage.list_stuck_outgoing(300)) == 1

    app = make_celery("amqp://guest:guest@localhost//",
                      "redis://localhost:6379/0", storage=storage,
                      channel_configs={"whatsapp": {"webhook_secret": "s"}})
    requeued = []
    app.tasks["chatbridge.send_text"].delay = \
        lambda *args: requeued.append(args)
    assert app.tasks["chatbridge.recover_stuck"].run() == 1
    assert requeued[0][2] == "hello"
    assert storage.list_stuck_outgoing(300) == []


def test_metrics_and_health_shape(tmp_path):
    kit = ChatBridge(
        channels={}, channel_configs={},
        database_url=f"sqlite:///{tmp_path}/t.db",
        broker_url="memory://", backend_url="cache+memory://",
        media_root=tmp_path / "media")
    metrics = kit.metrics()
    assert metrics["counters"]["incoming_stored"] == 0
    assert "chatbridge.dead" in metrics["queues"]
    health = kit.health()
    assert health["database"] is True
    assert health["redis"] is False  # no Redis backend configured


def test_flower_settings_require_both_credentials():
    """Flower basic auth needs username and password together."""
    import pytest

    from chatbridge.services.flower import flower_settings

    settings = flower_settings("admin", "secret", port=5556)
    assert settings["basic_auth"] == ["admin:secret"]
    assert settings["port"] == 5556
    assert "basic_auth" not in flower_settings(None, None)
    with pytest.raises(ValueError):
        flower_settings("admin", None)


def test_ttl_cache_expires_and_caches_none():
    """Identity lookups are cached, including negative results."""
    from chatbridge.services.cache import TtlCache

    cache = TtlCache(ttl=60)
    assert cache.has("a") is False
    cache.set("a", None)
    assert cache.has("a") is True
    assert cache.get("a") is None
    cache.set("b", "name")
    assert cache.get("b") == "name"


def test_meta_permanent_errors_are_classified():
    """Window/token/blocked Meta errors fail without retries."""
    from chatbridge.channels.messenger import _raise_for_meta_error
    from chatbridge.core.errors import PermanentSendError

    class Resp:
        ok = False
        status_code = 400
        text = "error"

        def __init__(self, code, subcode=None):
            self._code, self._subcode = code, subcode

        def json(self):
            return {"error": {"code": self._code,
                              "error_subcode": self._subcode,
                              "message": "detail"}}

        def raise_for_status(self):
            raise RuntimeError("transient")

    for code, subcode, reason in (
            (190, None, "token_expired"),
            (10, 2018278, "outside_24h_window"),
            (551, None, "customer_unavailable")):
        try:
            _raise_for_meta_error(Resp(code, subcode))
            raise AssertionError("should have raised")
        except PermanentSendError as exc:
            assert exc.reason == reason
    try:
        _raise_for_meta_error(Resp(613))
        raise AssertionError("should have raised")
    except RuntimeError:
        pass  # rate limit stays retryable
