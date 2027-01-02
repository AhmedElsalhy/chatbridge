"""Schema for the chatbridge_messages table. Shape only, no logic;
queries live in storage/message_model.py."""
from __future__ import annotations

from datetime import datetime
from typing import TYPE_CHECKING

from sqlalchemy import (DateTime, ForeignKey, Index, String, Text,
                        UniqueConstraint)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .base import Base

if TYPE_CHECKING:
    from .customer import CustomerRow


class MessageRow(Base):
    """One row of the chatbridge_messages table."""
    __tablename__ = "chatbridge_messages"
    __table_args__ = (
        UniqueConstraint("channel", "external_id"),
        Index("ix_chatbridge_messages_customer_time",
              "customer_id", "timestamp"),
        Index("ix_chatbridge_messages_status_time",
              "status", "status_updated_at"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    channel: Mapped[str] = mapped_column(String(32), index=True)
    external_id: Mapped[str] = mapped_column(String(255))
    customer_id: Mapped[int] = mapped_column(
        ForeignKey("chatbridge_customers.id"))
    direction: Mapped[str] = mapped_column(String(16))
    type: Mapped[str] = mapped_column(String(32), default="text")
    text: Mapped[str | None] = mapped_column(Text)
    media_path: Mapped[str | None] = mapped_column(String(1024))
    media_mime: Mapped[str | None] = mapped_column(String(128))
    media_deleted: Mapped[bool] = mapped_column(default=False)
    # Outgoing delivery state: pending -> sending -> sent / failed.
    # The worker claims a row atomically, so a redelivered task
    # (acks_late) cannot send the same message twice.
    status: Mapped[str] = mapped_column(String(16), default="pending")
    status_updated_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True))
    # The provider's own message id, learned after sending. Our
    # external_id stays stable so UI references never go stale;
    # reactions resolve through this column.
    provider_id: Mapped[str | None] = mapped_column(String(255))
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    customer: Mapped["CustomerRow"] = relationship(back_populates="messages")
