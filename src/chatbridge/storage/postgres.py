"""Bundled PostgreSQL storage (SQLAlchemy). Optional: a project may
provide its own Storage implementation instead. Tables are prefixed
chatbridge_ so they can live inside an existing project database.

This class is the coordinator: it owns the engine, the sessions, and
the transaction boundary, and delegates table logic to
customer_model.py and message_model.py. Table shapes live in
schemas/, one file per table.
"""
from __future__ import annotations

from sqlalchemy import create_engine, inspect, select, text
from sqlalchemy.orm import sessionmaker

from ..core.contracts import Conversation, Customer, Message, StoredMessage
from ..core.enums import Channel
from .customer_model import CustomerModel
from .message_model import MessageModel
from .schemas.base import Base
from .schemas.customer import CustomerRow
from .schemas.message import MessageRow

# The table rows are also importable from this module.
__all__ = ["PostgresStorage", "Base", "CustomerRow", "MessageRow"]


class PostgresStorage:
    """Implements the core Storage protocol."""

    def __init__(self, database_url: str, create_tables: bool = True) -> None:
        """Connect to the database and create the package tables."""
        self._engine = create_engine(database_url, pool_pre_ping=True)
        self._sessions = sessionmaker(bind=self._engine,
                                      expire_on_commit=False)
        if create_tables:
            Base.metadata.create_all(self._engine)
            self._migrate()

    def _migrate(self) -> None:
        """Add any package columns missing from an existing table."""
        columns = {c["name"] for c in inspect(self._engine).get_columns(
            "chatbridge_messages")}
        if "status" not in columns:
            with self._engine.begin() as conn:
                conn.execute(text(
                    "ALTER TABLE chatbridge_messages ADD COLUMN status "
                    "VARCHAR(16) DEFAULT 'pending'"))

    # --- Writing ---------------------------------------------------

    def message_exists(self, channel: Channel, external_id: str) -> bool:
        """True when this channel message is already stored."""
        with self._sessions() as session:
            return MessageModel.exists(session, channel, external_id)

    def save_message(self, message: Message) -> bool:
        """Store customer + message in one transaction.

        False when the message is a duplicate; a name/phone learned
        from it is still backfilled onto the customer."""
        with self._sessions() as session:
            customer = CustomerModel.get_or_create(session, message.customer)
            if MessageModel.exists(session, message.channel,
                                   message.external_id):
                session.commit()
                return False
            MessageModel.add(session, message, customer.id)
            session.commit()
            return True

    def claim_outgoing(self, external_id: str) -> bool:
        """Claim an outgoing message for one send attempt."""
        with self._sessions() as session:
            claimed = MessageModel.claim_outgoing(session, external_id)
            session.commit()
            return claimed

    def set_status(self, external_id: str, status: str) -> None:
        """Record an outgoing message's delivery status."""
        with self._sessions() as session:
            MessageModel.set_status(session, external_id, status)
            session.commit()

    # --- Reading -------------------------------------------------

    def list_conversations(self) -> list[Conversation]:
        """Every customer thread, newest activity first."""
        latest = MessageModel.latest_activity()
        with self._sessions() as session:
            rows = session.execute(
                select(CustomerRow, latest.c.last_at)
                .join(latest, latest.c.customer_id == CustomerRow.id)
                .order_by(latest.c.last_at.desc())).all()
            return [Conversation(
                        id=customer.id,
                        customer=CustomerModel.to_contract(customer),
                        last_message=MessageModel.latest_preview(
                            session, customer.id),
                        last_message_at=last_at)
                    for customer, last_at in rows]

    def list_messages(self, conversation_id: int) -> list[StoredMessage]:
        """One thread's messages, oldest first."""
        with self._sessions() as session:
            customer = CustomerModel.get(session, conversation_id)
            if customer is None:
                return []
            contract = CustomerModel.to_contract(customer)
            return [MessageModel.to_stored(row, contract)
                    for row in MessageModel.list_for_customer(
                        session, conversation_id)]

    def get_customer(self, conversation_id: int) -> Customer | None:
        """The customer behind a conversation id, or None."""
        with self._sessions() as session:
            customer = CustomerModel.get(session, conversation_id)
            return CustomerModel.to_contract(customer) if customer else None
