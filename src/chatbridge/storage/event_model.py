"""Outbox event table logic. Takes the caller's session and never
commits; PostgresStorage owns the transaction."""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

from sqlalchemy import select, update

from ..core.contracts import Message
from ..services.events import message_to_payload
from .schemas.event import EventRow


class EventModel:
    """Queries and updates for chatbridge_events."""

    @staticmethod
    def add(session, message: Message) -> int:
        """Insert a pending event for a message; return its id."""
        row = EventRow(
            kind="message",
            channel=message.channel.value,
            message_external_id=message.external_id,
            payload=message_to_payload(message),
            status="pending", attempts=0)
        session.add(row)
        session.flush()
        return row.id

    @staticmethod
    def claim(session, event_id: int, max_attempts: int) -> str | None:
        """Claim one pending event for a delivery attempt.

        Returns the payload, or None when the event is already
        delivered/failed or out of attempts (then it is failed)."""
        row = session.get(EventRow, event_id)
        if row is None or row.status != "pending":
            return None
        if row.attempts >= max_attempts:
            row.status = "failed"
            return None
        row.attempts += 1
        return row.payload

    @staticmethod
    def mark_delivered(session, event_id: int) -> None:
        """Record successful hook delivery."""
        session.execute(
            update(EventRow).where(EventRow.id == event_id)
            .values(status="delivered",
                    delivered_at=datetime.now(timezone.utc)))

    @staticmethod
    def list_pending(session, older_than_seconds: int,
                     limit: int = 100) -> list[int]:
        """Ids of pending events older than the given age."""
        cutoff = datetime.now(timezone.utc) - timedelta(
            seconds=older_than_seconds)
        rows = session.execute(
            select(EventRow.id)
            .where(EventRow.status == "pending",
                   EventRow.created_at < cutoff)
            .order_by(EventRow.id).limit(limit)).scalars()
        return list(rows)
