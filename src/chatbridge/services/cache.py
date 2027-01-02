"""Small in-process TTL cache for slow identity lookups.

Adapter instances live for the process lifetime, so caching a
customer name or a LID-to-phone result here removes repeated API
calls for every incoming message from the same customer.
"""
from __future__ import annotations

import time


class TtlCache:
    """Key/value cache where entries expire after ttl seconds."""

    def __init__(self, ttl: int = 3600) -> None:
        """Store the entry lifetime in seconds."""
        self._ttl = ttl
        self._entries: dict[str, tuple[float, object]] = {}

    def get(self, key: str):
        """Return the cached value, or None when missing/expired.

        A cached None is returned as None too; use `in` via
        `has` when the distinction matters."""
        entry = self._entries.get(key)
        if entry is None or entry[0] < time.monotonic():
            return None
        return entry[1]

    def has(self, key: str) -> bool:
        """True when a fresh entry exists, even if its value is None."""
        entry = self._entries.get(key)
        return entry is not None and entry[0] >= time.monotonic()

    def set(self, key: str, value) -> None:
        """Store a value with a fresh expiry."""
        self._entries[key] = (time.monotonic() + self._ttl, value)
