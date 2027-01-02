"""Logic for the chatbridge_messages table.

Methods take the caller's session and never commit: PostgresStorage
owns the transaction, so saving a customer and its message stays
atomic. The table shape lives in schemas/message.py.
"""
from __future__ import annotations

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from ..core.contracts import Customer, Media, Message, StoredMessage
from ..core.enums import Channel, Direction, MessageType
from .schemas.message import MessageRow


class MessageModel:
    """Queries and writes against MessageRow."""

    @staticmethod
    def exists(session: Session, channel: Channel,
               external_id: str) -> bool:
        """True when this channel message is already stored."""
        found = session.scalar(select(MessageRow.id).where(
            MessageRow.channel == channel.value,
            MessageRow.external_id == external_id))
        return found is not None

    @staticmethod
    def add(session: Session, message: Message, customer_id: int) -> None:
        """Add a message row for an existing customer."""
        session.add(MessageRow(
            channel=message.channel.value,
            external_id=message.external_id, customer_id=customer_id,
            direction=message.direction.value, type=message.type.value,
            text=message.text,
            media_path=message.media.local_path if message.media else None,
            media_mime=message.media.mime_type if message.media else None,
            timestamp=message.timestamp))

    @staticmethod
    def claim_outgoing(session: Session, external_id: str) -> bool:
        """Atomically move an outgoing message pending/failed -> sending.

        Returns False when another run already claimed or sent it, so a
        redelivered task must not send again."""
        result = session.execute(
            update(MessageRow)
            .where(MessageRow.external_id == external_id,
                   MessageRow.status.in_(("pending", "failed")))
            .values(status="sending"))
        return result.rowcount == 1

    @staticmethod
    def set_status(session: Session, external_id: str, status: str) -> None:
        """Update an outgoing message's delivery status."""
        session.execute(
            update(MessageRow)
            .where(MessageRow.external_id == external_id)
            .values(status=status))

    @staticmethod
    def latest_activity():
        """Subquery: each customer's most recent message time."""
        return (select(MessageRow.customer_id,
                       func.max(MessageRow.timestamp).label("last_at"))
                .group_by(MessageRow.customer_id).subquery())

    @staticmethod
    def latest_preview(session: Session, customer_id: int) -> str | None:
        """Return the text of a customer's most recent message."""
        return session.scalar(
            select(MessageRow.text)
            .where(MessageRow.customer_id == customer_id)
            .order_by(MessageRow.timestamp.desc(),
                      MessageRow.id.desc()).limit(1))

    @staticmethod
    def list_for_customer(session: Session,
                          customer_id: int) -> list[MessageRow]:
        """Return a customer's message rows, oldest first."""
        return list(session.scalars(
            select(MessageRow)
            .where(MessageRow.customer_id == customer_id)
            .order_by(MessageRow.timestamp, MessageRow.id)).all())

    @staticmethod
    def to_stored(row: MessageRow, customer: Customer) -> StoredMessage:
        """Convert a message row into a StoredMessage contract."""
        return StoredMessage(
            id=row.id, status=row.status,
            message=Message(
                channel=Channel(row.channel),
                external_id=row.external_id,
                customer=customer,
                direction=Direction(row.direction),
                type=MessageType(row.type), text=row.text,
                media=Media(type=MessageType(row.type),
                            mime_type=row.media_mime,
                            local_path=row.media_path)
                if row.media_path else None,
                timestamp=row.timestamp))
