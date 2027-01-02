"""Logic for the chatbridge_messages table.

Methods take the caller's session and never commit: PostgresStorage
owns the transaction, so saving a customer and its message stays
atomic. The table shape lives in schemas/message.py.
"""
from __future__ import annotations

from datetime import datetime, timedelta, timezone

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
        from sqlalchemy import or_
        found = session.scalar(select(MessageRow.id).where(
            MessageRow.channel == channel.value,
            or_(MessageRow.external_id == external_id,
                MessageRow.provider_id == external_id)))
        return found is not None

    @staticmethod
    def add(session: Session, message: Message, customer_id: int) -> None:
        """Add a message row for an existing customer."""
        # Our own sends carry a stable out- id and start pending;
        # an outgoing echo from the phone is already sent and must
        # never be recovered and resent to the customer.
        own_send = (message.direction == Direction.OUTGOING
                    and message.external_id.startswith("out-"))
        session.add(MessageRow(
            channel=message.channel.value,
            external_id=message.external_id, customer_id=customer_id,
            direction=message.direction.value, type=message.type.value,
            text=message.text,
            media_path=message.media.local_path if message.media else None,
            media_mime=message.media.mime_type if message.media else None,
            status="pending" if own_send else "sent",
            status_updated_at=datetime.now(timezone.utc),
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
            .values(status="sending",
                    status_updated_at=datetime.now(timezone.utc)))
        return result.rowcount == 1

    @staticmethod
    def set_status(session: Session, external_id: str, status: str) -> None:
        """Update an outgoing message's delivery status."""
        session.execute(
            update(MessageRow)
            .where(MessageRow.external_id == external_id)
            .values(status=status,
                    status_updated_at=datetime.now(timezone.utc)))

    @staticmethod
    def update_external_id(session: Session, old: str, new: str) -> None:
        """Replace our generated id with the provider's message id,
        so reactions can target the message the provider knows."""
        if old == new:
            return
        session.execute(
            update(MessageRow)
            .where(MessageRow.external_id == old)
            .values(external_id=new))

    @staticmethod
    def set_provider_id(session: Session, external_id: str,
                        provider_id: str) -> None:
        """Record the provider's message id for an outgoing row."""
        session.execute(
            update(MessageRow)
            .where(MessageRow.external_id == external_id)
            .values(provider_id=provider_id))

    @staticmethod
    def provider_id_for(session: Session, external_id: str) -> str:
        """Provider id for our external id, or the id itself when
        the message came from the provider (incoming) already."""
        found = session.scalar(
            select(MessageRow.provider_id)
            .where(MessageRow.external_id == external_id))
        return found or external_id

    @staticmethod
    def external_id_for_provider(session: Session,
                                 provider_id: str) -> str:
        """Our stable external id for a provider message id."""
        found = session.scalar(
            select(MessageRow.external_id)
            .where(MessageRow.provider_id == provider_id))
        return found or provider_id

    @staticmethod
    def set_media_path(session: Session, external_id: str,
                       media_path: str,
                       media_mime: str | None = None) -> None:
        """Update where a message's media file lives."""
        values = {"media_path": media_path}
        if media_mime:
            values["media_mime"] = media_mime
        session.execute(
            update(MessageRow)
            .where(MessageRow.external_id == external_id)
            .values(**values))

    @staticmethod
    def latest_activity():
        """Subquery: each customer's most recent message time."""
        return (select(MessageRow.customer_id,
                       func.max(MessageRow.timestamp).label("last_at"))
                .group_by(MessageRow.customer_id).subquery())

    @staticmethod
    def latest_previews(session: Session,
                        customer_ids: list[int]) -> dict[int, str | None]:
        """Most recent message text per customer, in one query."""
        if not customer_ids:
            return {}
        ranked = (
            select(MessageRow.customer_id, MessageRow.text,
                   func.row_number().over(
                       partition_by=MessageRow.customer_id,
                       order_by=(MessageRow.timestamp.desc(),
                                 MessageRow.id.desc())).label("rn"))
            .where(MessageRow.customer_id.in_(customer_ids))
            .subquery())
        rows = session.execute(
            select(ranked.c.customer_id, ranked.c.text)
            .where(ranked.c.rn == 1)).all()
        return {customer_id: text for customer_id, text in rows}

    @staticmethod
    def list_for_customer(session: Session, customer_id: int,
                          limit: int = 50,
                          before_id: int | None = None) -> list[MessageRow]:
        """Return the newest page of a customer's messages, oldest first.

        before_id loads the page older than that message id."""
        query = (select(MessageRow)
                 .where(MessageRow.customer_id == customer_id))
        if before_id is not None:
            query = query.where(MessageRow.id < before_id)
        rows = session.scalars(
            query.order_by(MessageRow.timestamp.desc(),
                           MessageRow.id.desc()).limit(limit)).all()
        return list(reversed(rows))

    @staticmethod
    def _stuck_cutoff(older_than_seconds: int) -> datetime:
        """The moment before which a sending message counts as stuck."""
        return (datetime.now(timezone.utc)
                - timedelta(seconds=older_than_seconds))

    @staticmethod
    def list_stuck(session: Session,
                   older_than_seconds: int) -> list[MessageRow]:
        """Outgoing rows stuck in sending past the given age."""
        cutoff = MessageModel._stuck_cutoff(older_than_seconds)
        return list(session.scalars(
            select(MessageRow)
            .where(MessageRow.direction == Direction.OUTGOING.value,
                   MessageRow.status.in_(("sending", "pending")),
                   MessageRow.status_updated_at < cutoff)).all())

    @staticmethod
    def reset_stuck(session: Session, external_id: str,
                    older_than_seconds: int) -> bool:
        """Atomically move one stuck sending row back to failed."""
        cutoff = MessageModel._stuck_cutoff(older_than_seconds)
        result = session.execute(
            update(MessageRow)
            .where(MessageRow.external_id == external_id,
                   MessageRow.status.in_(("sending", "pending")),
                   MessageRow.status_updated_at < cutoff)
            .values(status="failed",
                    status_updated_at=datetime.now(timezone.utc)))
        return result.rowcount == 1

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
