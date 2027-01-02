"""Schema for the chatbridge_events outbox table. Shape only;
queries live in storage/event_model.py."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import DateTime, Index, Integer, String, Text
from sqlalchemy.orm import Mapped, mapped_column

from .base import Base


class EventRow(Base):
    """One incoming-message event awaiting hook delivery.

    Written in the same transaction as its message, so a stored
    message always has a deliverable event. Status moves
    pending -> processing -> delivered, or -> failed after the
    retry budget; a crash leaves it processing, and recovery
    requeues it once the claim is stale."""
    __tablename__ = "chatbridge_events"
    __table_args__ = (
        Index("ix_chatbridge_events_status_time", "status", "created_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    kind: Mapped[str] = mapped_column(String(32), default="message")
    channel: Mapped[str] = mapped_column(String(32))
    message_external_id: Mapped[str] = mapped_column(String(255))
    payload: Mapped[str] = mapped_column(Text)
    status: Mapped[str] = mapped_column(String(16), default="pending")
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
    delivered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True)
    claimed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True)
