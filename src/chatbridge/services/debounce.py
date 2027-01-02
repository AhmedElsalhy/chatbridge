"""Per-customer message debouncing for agent-style consumers.

A customer often sends several short messages in a row. With
debouncing, each incoming message is buffered in Redis and the
batch hook fires once the customer has been quiet for the
configured window (or the max wait is reached), so an agent
answers the whole burst instead of each fragment.
"""
from __future__ import annotations

import json
import time

from ..core.contracts import Customer, Media, Message
from ..core.enums import Channel, Direction, MessageType


def message_to_dict(message: Message) -> dict:
    """Serialize a message for the Redis buffer."""
    media = message.media
    return {
        "channel": message.channel.value,
        "external_id": message.external_id,
        "type": message.type.value,
        "text": message.text,
        "timestamp": message.timestamp.isoformat()
        if message.timestamp else None,
        "customer": {
            "channel": message.customer.channel.value,
            "external_id": message.customer.external_id,
            "name": message.customer.name,
            "phone": message.customer.phone,
        },
        "media": None if media is None else {
            "type": media.type.value, "url": media.url,
            "mime_type": media.mime_type, "filename": media.filename,
            "local_path": media.local_path,
        },
    }


def message_from_dict(data: dict) -> Message:
    """Rebuild a message from the Redis buffer."""
    from datetime import datetime

    cust = data["customer"]
    media = data.get("media")
    return Message(
        channel=Channel(data["channel"]),
        external_id=data["external_id"],
        customer=Customer(channel=Channel(cust["channel"]),
                          external_id=cust["external_id"],
                          name=cust.get("name"), phone=cust.get("phone")),
        direction=Direction.INCOMING,
        type=MessageType(data["type"]), text=data.get("text"),
        media=None if media is None else Media(
            type=MessageType(media["type"]), url=media.get("url"),
            mime_type=media.get("mime_type"),
            filename=media.get("filename"),
            local_path=media.get("local_path")),
        timestamp=datetime.fromisoformat(data["timestamp"])
        if data.get("timestamp") else None)


class RedisDebouncer:
    """Buffers incoming messages per customer in Redis.

    add() returns (generation, delay): schedule a flush after
    `delay` seconds carrying that generation. take() returns the
    buffered messages only when the generation is still current,
    so a newer message silently cancels the older flush."""

    def __init__(self, redis_url: str, window: float,
                 max_wait: float) -> None:
        """Store the Redis URL and the quiet window / max wait."""
        self._url = redis_url
        self._window = window
        self._max_wait = max_wait
        self._client = None

    def _redis(self):
        """Lazy Redis client, one per process."""
        if self._client is None:
            import redis

            self._client = redis.Redis.from_url(self._url)
        return self._client

    @staticmethod
    def _keys(channel: str, external_id: str) -> tuple[str, str, str]:
        """Buffer list, generation counter, and first-message time."""
        base = f"chatbridge:debounce:{channel}:{external_id}"
        return f"{base}:msgs", f"{base}:gen", f"{base}:first"

    def add(self, message: Message) -> tuple[int, float]:
        """Buffer one message; return its generation and flush delay."""
        client = self._redis()
        msgs, gen, first = self._keys(message.channel.value,
                                       message.customer.external_id)
        now = time.time()
        pipe = client.pipeline()
        pipe.rpush(msgs, json.dumps(message_to_dict(message)))
        pipe.incr(gen)
        pipe.set(first, now, nx=True)
        pipe.expire(msgs, int(self._max_wait) + 60)
        pipe.expire(gen, int(self._max_wait) + 60)
        pipe.expire(first, int(self._max_wait) + 60)
        _, generation, _, *_ = pipe.execute()
        first_at = float(client.get(first) or now)
        delay = min(self._window,
                    max(0.0, first_at + self._max_wait - now))
        return int(generation), delay

    def take(self, channel: str, external_id: str,
             generation: int) -> list[Message]:
        """Drain the buffer when `generation` is still the latest."""
        client = self._redis()
        msgs, gen, first = self._keys(channel, external_id)
        if int(client.get(gen) or 0) != generation:
            return []
        pipe = client.pipeline()
        pipe.lrange(msgs, 0, -1)
        pipe.delete(msgs, gen, first)
        raw, _ = pipe.execute()
        return [message_from_dict(json.loads(item)) for item in raw]
