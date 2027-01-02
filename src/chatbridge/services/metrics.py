"""Operational counters in Redis, shared by every worker.

Counters: incoming_stored, incoming_duplicate, outgoing_sent,
outgoing_failed, dead_lettered, recovered_stuck."""
from __future__ import annotations

_KEY = "chatbridge:metrics"
_FIELDS = ("incoming_stored", "incoming_duplicate", "outgoing_sent",
           "outgoing_failed", "permanent_failed",
    "token_expired", "dead_lettered", "recovered_stuck")


class RedisMetrics:
    """Increment and read the shared counters."""

    def __init__(self, redis_url: str) -> None:
        """Connect lazily to Redis."""
        import redis
        self._redis = redis.Redis.from_url(redis_url)

    def incr(self, field: str, amount: int = 1) -> None:
        """Add to one counter; metrics never break the work itself."""
        try:
            self._redis.hincrby(_KEY, field, amount)
        except Exception:
            pass

    def snapshot(self) -> dict[str, int]:
        """All counters, zero-filled."""
        try:
            raw = self._redis.hgetall(_KEY)
            values = {k.decode(): int(v) for k, v in raw.items()}
        except Exception:
            values = {}
        return {field: values.get(field, 0) for field in _FIELDS}

    def ping(self) -> bool:
        """True when Redis answers."""
        try:
            return bool(self._redis.ping())
        except Exception:
            return False


class NullMetrics:
    """No-op counters, used when no Redis backend is configured."""

    def incr(self, field: str, amount: int = 1) -> None:
        """Discard the increment."""

    def snapshot(self) -> dict[str, int]:
        """All counters at zero."""
        return {field: 0 for field in _FIELDS}

    def ping(self) -> bool:
        """No Redis configured, so nothing to ping."""
        return False
