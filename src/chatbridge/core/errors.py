"""Send failures that retrying cannot fix.

Adapters raise PermanentSendError for provider errors where the
same request will keep failing: an expired token, a closed
messaging window, a customer who blocked the page, an invalid
request. The send task fails the message at once and parks it on
the dead-letter queue instead of burning retries.
"""
from __future__ import annotations


class PermanentSendError(Exception):
    """A send failure that will not succeed on retry."""

    def __init__(self, reason: str, detail: str = "") -> None:
        """Store a short machine-readable reason and the detail."""
        self.reason = reason
        super().__init__(f"{reason}: {detail}" if detail else reason)
