"""Schema for the chatbridge_reactions table. Shape only, no logic;
queries live in storage/reaction_model.py."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import DateTime, Index, String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from .base import Base


class ReactionRow(Base):
    """One actor's emoji on one message."""
    __tablename__ = "chatbridge_reactions"
    __table_args__ = (
        UniqueConstraint("channel", "message_external_id", "actor",
                         "customer_external_id"),
        Index("ix_chatbridge_reactions_message",
              "channel", "message_external_id"),
    )

    id: Mapped[int] = mapped_column(primary_key=True)
    channel: Mapped[str] = mapped_column(String(32))
    message_external_id: Mapped[str] = mapped_column(String(255))
    customer_external_id: Mapped[str] = mapped_column(String(255))
    actor: Mapped[str] = mapped_column(String(16))
    emoji: Mapped[str] = mapped_column(String(32))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))
