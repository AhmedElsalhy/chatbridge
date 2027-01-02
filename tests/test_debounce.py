"""Debounced batches: burst in, one batch hook call out."""
from chatbridge.core.contracts import Customer, Message
from chatbridge.core.enums import Channel, Direction, MessageType
from chatbridge.core.handler import MessageHandler
from chatbridge.services.debounce import (RedisDebouncer, message_from_dict,
                                          message_to_dict)

CUST = Customer(channel=Channel.WHATSAPP, external_id="201@c.us")


def msg(text, mid):
    return Message(channel=Channel.WHATSAPP, external_id=mid,
                   customer=CUST, direction=Direction.INCOMING,
                   type=MessageType.TEXT, text=text)


class FakeRedis:
    """Minimal in-memory stand-in for the debouncer's commands."""

    def __init__(self):
        self.lists, self.values = {}, {}

    def pipeline(self):
        return _Pipe(self)

    def get(self, key):
        return self.values.get(key)


class _Pipe:
    def __init__(self, redis):
        self.redis, self.ops = redis, []

    def rpush(self, key, value):
        self.ops.append(lambda: self.redis.lists.setdefault(
            key, []).append(value) or len(self.redis.lists[key]))

    def incr(self, key):
        def op():
            self.redis.values[key] = int(
                self.redis.values.get(key, 0)) + 1
            return self.redis.values[key]
        self.ops.append(op)

    def set(self, key, value, nx=False):
        self.ops.append(lambda: self.redis.values.setdefault(key, value))

    def expire(self, key, ttl):
        self.ops.append(lambda: True)

    def lrange(self, key, start, end):
        self.ops.append(lambda: list(self.redis.lists.get(key, [])))

    def delete(self, *keys):
        def op():
            for key in keys:
                self.redis.lists.pop(key, None)
                self.redis.values.pop(key, None)
            return len(keys)
        self.ops.append(op)

    def execute(self):
        return [op() for op in self.ops]


def debouncer(window=7, max_wait=30):
    d = RedisDebouncer("redis://x", window, max_wait)
    d._client = FakeRedis()
    return d


def test_roundtrip():
    assert message_from_dict(message_to_dict(msg("hi", "1"))).text == "hi"


def test_burst_batches_and_stale_flush_is_ignored():
    d = debouncer()
    g1, delay = d.add(msg("one", "1"))
    g2, _ = d.add(msg("two", "2"))
    assert delay == 7 and g2 == g1 + 1
    assert d.take("whatsapp", "201@c.us", g1) == []
    batch = d.take("whatsapp", "201@c.us", g2)
    assert [m.text for m in batch] == ["one", "two"]


def test_handler_fires_batch_hook():
    d = debouncer()
    scheduled = []
    handler = MessageHandler(
        {}, storage=None, debouncer=d,
        schedule_flush=lambda *args: scheduled.append(args))
    seen = []
    handler.on_messages(lambda cust, msgs: seen.append(
        [m.text for m in msgs]))
    gen, _ = d.add(msg("hello", "1"))
    assert handler.flush_debounce("whatsapp", "201@c.us", gen) == 1
    assert seen == [["hello"]]
