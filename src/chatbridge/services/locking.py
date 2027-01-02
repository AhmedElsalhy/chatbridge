"""Per-customer locks: one customer's messages are stored and
announced one at a time, while different customers run in parallel."""
from __future__ import annotations

from contextlib import contextmanager
from typing import Iterator


class LockTimeout(Exception):
    """Raised when a customer lock cannot be acquired in time."""


class NullCustomerLock:
    """No-op lock, used when no Redis backend is configured."""

    @contextmanager
    def acquire(self, channel: str, external_id: str) -> Iterator[None]:
        """Enter without locking; deduplication still applies."""
        yield


class RedisCustomerLock:
    """Redis-backed per-customer lock with expiry.

    The lock expires on its own if a worker dies holding it, and a
    waiter that cannot acquire it in time raises LockTimeout so the
    Celery task retries instead of processing out of order."""

    def __init__(self, redis_url: str, expire: int = 60,
                 blocking_timeout: int = 15) -> None:
        """Connect lazily to Redis and store the lock timings."""
        import redis
        self._redis = redis.Redis.from_url(redis_url)
        self._expire = expire
        self._blocking_timeout = blocking_timeout

    @contextmanager
    def acquire(self, channel: str, external_id: str) -> Iterator[None]:
        """Hold the customer's lock for the duration of the block."""
        key = f"chatbridge:lock:{channel}:{external_id}"
        lock = self._redis.lock(key, timeout=self._expire,
                                blocking_timeout=self._blocking_timeout)
        if not lock.acquire():
            raise LockTimeout(f"customer lock busy: {key}")
        try:
            yield
        finally:
            try:
                lock.release()
            except Exception:
                pass  # already expired; the work is done either way
