"""Operational counters in Redis, shared by every worker.

Counters: incoming_stored, incoming_duplicate, outgoing_sent,
outgoing_failed, dead_lettered, recovered_stuck."""
from __future__ import annotations

_KEY = "chatbridge:metrics"
_DURATIONS = "chatbridge:task_durations_ms"
_MAX_SAMPLES = 1000
_FIELDS = ("incoming_stored", "incoming_duplicate", "outgoing_sent",
           "outgoing_failed", "permanent_failed",
    "token_expired", "dead_lettered", "recovered_stuck",
           "recovered_events")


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

    def record_duration(self, ms: float) -> None:
        """Keep a rolling window of recent task durations."""
        try:
            import time
            pipe = self._redis.pipeline()
            pipe.zadd(_DURATIONS, {f"{time.time_ns()}": ms})
            pipe.zremrangebyrank(_DURATIONS, 0, -_MAX_SAMPLES - 1)
            pipe.execute()
        except Exception:
            pass

    def percentiles(self) -> dict[str, float | None]:
        """p50/p95/p99 of recent task durations, in milliseconds.

        Percentiles, not averages: the average hides the slow tail
        users actually feel. None until samples exist."""
        try:
            values = sorted(
                float(v) for v in self._redis.zrange(
                    _DURATIONS, 0, -1, withscores=True)
                for _, v in [v])
        except Exception:
            values = []
        if not values:
            return {"task_ms_p50": None, "task_ms_p95": None,
                    "task_ms_p99": None}
        def pct(p):
            index = min(len(values) - 1,
                        int(round(p / 100 * len(values))) - 1)
            return round(values[max(0, index)], 1)
        return {"task_ms_p50": pct(50), "task_ms_p95": pct(95),
                "task_ms_p99": pct(99)}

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

    def record_duration(self, ms: float) -> None:
        """Discard the sample."""

    def percentiles(self) -> dict[str, float | None]:
        """No samples without Redis."""
        return {"task_ms_p50": None, "task_ms_p95": None,
                "task_ms_p99": None}

    def snapshot(self) -> dict[str, int]:
        """All counters at zero."""
        return {field: 0 for field in _FIELDS}

    def ping(self) -> bool:
        """No Redis configured, so nothing to ping."""
        return False
