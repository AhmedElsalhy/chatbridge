"""Bundled PostgreSQL storage (SQLAlchemy). Optional: a project may
provide its own Storage implementation instead. Tables are prefixed
chatbridge_ so they can live inside an existing project database."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (DateTime, ForeignKey, Integer, String, Text,
                        UniqueConstraint, create_engine, inspect, select,
                        text, update)
from sqlalchemy.orm import (DeclarativeBase, Mapped, mapped_column,
                            relationship, sessionmaker)

from ..core.models import Channel, Message


class Base(DeclarativeBase):
    pass


class CustomerRow(Base):
    __tablename__ = "chatbridge_customers"
    __table_args__ = (UniqueConstraint("channel", "external_id"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    channel: Mapped[str] = mapped_column(String(32), index=True)
    external_id: Mapped[str] = mapped_column(String(255))
    name: Mapped[str | None] = mapped_column(String(255))
    phone: Mapped[str | None] = mapped_column(String(32))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=lambda: datetime.now(timezone.utc))

    messages: Mapped[list["MessageRow"]] = relationship(back_populates="customer")


class MessageRow(Base):
    __tablename__ = "chatbridge_messages"
    __table_args__ = (UniqueConstraint("channel", "external_id"),)

    id: Mapped[int] = mapped_column(primary_key=True)
    channel: Mapped[str] = mapped_column(String(32), index=True)
    external_id: Mapped[str] = mapped_column(String(255))
    customer_id: Mapped[int] = mapped_column(ForeignKey("chatbridge_customers.id"))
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
    timestamp: Mapped[datetime] = mapped_column(DateTime(timezone=True))

    customer: Mapped[CustomerRow] = relationship(back_populates="messages")


class PostgresStorage:
    """Implements the core Storage protocol."""

    def __init__(self, database_url: str, create_tables: bool = True) -> None:
        self._engine = create_engine(database_url, pool_pre_ping=True)
        self._sessions = sessionmaker(bind=self._engine, expire_on_commit=False)
        if create_tables:
            Base.metadata.create_all(self._engine)
            self._migrate()

    def _migrate(self) -> None:
        """Add columns introduced after a project's first install."""
        columns = {c["name"] for c in inspect(self._engine).get_columns(
            "chatbridge_messages")}
        if "status" not in columns:
            with self._engine.begin() as conn:
                conn.execute(text(
                    "ALTER TABLE chatbridge_messages ADD COLUMN status "
                    "VARCHAR(16) DEFAULT 'pending'"))

    def message_exists(self, channel: Channel, external_id: str) -> bool:
        with self._sessions() as session:
            found = session.scalar(select(MessageRow.id).where(
                MessageRow.channel == channel.value,
                MessageRow.external_id == external_id))
            return found is not None

    def save_message(self, message: Message) -> bool:
        with self._sessions() as session:
            customer = session.scalar(select(CustomerRow).where(
                CustomerRow.channel == message.channel.value,
                CustomerRow.external_id == message.customer.external_id))
            if customer is None:
                customer = CustomerRow(
                    channel=message.channel.value,
                    external_id=message.customer.external_id,
                    name=message.customer.name, phone=message.customer.phone)
                session.add(customer)
                session.flush()
            else:
                # Backfill identity learned later (name/phone) — the bug
                # that hid WhatsApp numbers in Omnichannel until fixed.
                if not customer.name and message.customer.name:
                    customer.name = message.customer.name
                if not customer.phone and message.customer.phone:
                    customer.phone = message.customer.phone
            if self._exists(session, message):
                session.commit()
                return False
            session.add(MessageRow(
                channel=message.channel.value,
                external_id=message.external_id, customer_id=customer.id,
                direction=message.direction.value, type=message.type.value,
                text=message.text,
                media_path=message.media.local_path if message.media else None,
                media_mime=message.media.mime_type if message.media else None,
                timestamp=message.timestamp))
            session.commit()
            return True

    @staticmethod
    def _exists(session, message: Message) -> bool:
        return session.scalar(select(MessageRow.id).where(
            MessageRow.channel == message.channel.value,
            MessageRow.external_id == message.external_id)) is not None

    def claim_outgoing(self, external_id: str) -> bool:
        """Atomically move an outgoing message pending/failed -> sending.

        Returns False when another run already claimed or sent it, so a
        redelivered task must not send again."""
        with self._sessions() as session:
            result = session.execute(
                update(MessageRow)
                .where(MessageRow.external_id == external_id,
                       MessageRow.status.in_(("pending", "failed")))
                .values(status="sending"))
            session.commit()
            return result.rowcount == 1

    def set_status(self, external_id: str, status: str) -> None:
        with self._sessions() as session:
            session.execute(
                update(MessageRow)
                .where(MessageRow.external_id == external_id)
                .values(status=status))
            session.commit()
