"""API-level idempotency keys on send methods."""
from chatbridge import Channel, ChatBridge, Customer


def make_bridge(tmp_path, monkeypatch):
    bridge = ChatBridge(
        channels=["whatsapp"],
        channel_configs={"whatsapp": {"base_url": "http://x",
                                      "session": "s", "webhook_secret": "s"}},
        database_url=f"sqlite:///{tmp_path}/t.db",
        broker_url="memory://", backend_url="cache+memory://",
        media_root=str(tmp_path / "media"))
    queued = []
    monkeypatch.setattr(
        bridge.celery.chatbridge_send_text, "delay",
        lambda *a: queued.append(a) or "result")
    return bridge, queued


def test_repeated_key_sends_once(tmp_path, monkeypatch):
    bridge, queued = make_bridge(tmp_path, monkeypatch)
    customer = Customer(channel=Channel.WHATSAPP, external_id="2010")
    first = bridge.send_text(customer, "hi", idempotency_key="order-7")
    second = bridge.send_text(customer, "hi", idempotency_key="order-7")
    assert first == "result"
    assert second is None
    assert len(queued) == 1


def test_different_keys_and_customers_send(tmp_path, monkeypatch):
    bridge, queued = make_bridge(tmp_path, monkeypatch)
    a = Customer(channel=Channel.WHATSAPP, external_id="2010")
    b = Customer(channel=Channel.WHATSAPP, external_id="2011")
    assert bridge.send_text(a, "hi", idempotency_key="k1")
    assert bridge.send_text(a, "hi", idempotency_key="k2")
    assert bridge.send_text(b, "hi", idempotency_key="k1")
    assert bridge.send_text(a, "hi")
    assert bridge.send_text(a, "hi")
    assert len(queued) == 5
