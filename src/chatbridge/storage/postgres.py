"""Bundled PostgreSQL storage (SQLAlchemy). Optional: a project may
provide its own Storage implementation instead. Tables are prefixed
chatbridge_ so they can live inside an existing project database."""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import (DateTime, ForeignKey, Integer, String, Text,
                        func,
                        UniqueConstraint, create_engine, inspect, select,
                        text, update)
from sqlalchemy.orm import (DeclarativeBase, Mapped, mapped_column,
                            relationship, sessionmaker)

from ..core.models import (Channel, Conversation, Customer,
                           Direction, Media, Message, MessageType,
                           StoredMessage)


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


    # --- Read API: the queries every inbox needs, so projects never
    # write raw SQL against the chatbridge_ tables. ---

    @staticmethod
    def _to_customer(row: CustomerRow) -> Customer:
        return Customer(channel=Channel(row.channel),
                        external_id=row.external_id,
                        name=row.name, phone=row.phone)

    def list_conversations(self) -> list[Conversation]:
        """Every customer thread, newest activity first."""
        latest = (select(MessageRow.customer_id,
                         func.max(MessageRow.timestamp).label("last_at"))
                  .group_by(MessageRow.customer_id).subquery())
        with self._sessions() as session:
            rows = session.execute(
                select(CustomerRow, latest.c.last_at)
                .join(latest, latest.c.customer_id == CustomerRow.id)
                .order_by(latest.c.last_at.desc())).all()
            conversations = []
            for customer, last_at in rows:
                preview = session.scalar(
                    select(MessageRow.text)
                    .where(MessageRow.customer_id == customer.id)
                    .order_by(MessageRow.timestamp.desc(),
                              MessageRow.id.desc()).limit(1))
                conversations.append(Conversation(
                    id=customer.id, customer=self._to_customer(customer),
                    last_message=preview, last_message_at=last_at))
            return conversations

    def list_messages(self, conversation_id: int) -> list[StoredMessage]:
        """One thread's messages, oldest first."""
        with self._sessions() as session:
            customer = session.get(CustomerRow, conversation_id)
            if customer is None:
                return []
            rows = session.scalars(
                select(MessageRow)
                .where(MessageRow.customer_id == conversation_id)
                .order_by(MessageRow.timestamp, MessageRow.id)).all()
            return [StoredMessage(
                id=row.id, status=row.status,
                message=Message(
                    channel=Channel(row.channel),
                    external_id=row.external_id,
                    customer=self._to_customer(customer),
                    direction=Direction(row.direction),
                    type=MessageType(row.type), text=row.text,
                    media=Media(type=MessageType(row.type),
                                mime_type=row.media_mime,
                                local_path=row.media_path)
                    if row.media_path else None,
                    timestamp=row.timestamp))
                for row in rows]

    def get_customer(self, conversation_id: int) -> Customer | None:
        """The customer behind a conversation id, or None."""
        with self._sessions() as session:
            customer = session.get(CustomerRow, conversation_id)
            return self._to_customer(customer) if customer else None
