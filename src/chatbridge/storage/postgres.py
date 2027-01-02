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

from ..core.contracts import (Conversation, Customer, Message,
                              Reaction, StoredMessage)
from ..core.enums import Channel
from .customer_model import CustomerModel
from .event_model import EventModel
from .message_model import MessageModel
from .reaction_model import ReactionModel
from .schemas.base import Base
from .schemas.customer import CustomerRow
from .schemas.event import EventRow
from .schemas.meta import MetaRow
from .schemas.message import MessageRow
from .schemas.reaction import ReactionRow

# The table rows are also importable from this module.
__all__ = ["PostgresStorage", "Base", "CustomerRow", "MessageRow",
           "ReactionRow", "EventRow", "MetaRow"]


SCHEMA_VERSION = 1


class PostgresStorage:
    """Implements the core Storage protocol."""

    def __init__(self, database_url: str, create_tables: bool = True,
                 pool_size: int = 5, max_overflow: int = 10):
        """Connect to the database and create the package tables."""
        is_postgres = database_url.startswith("postgresql")
        pool_kwargs = ({"pool_size": pool_size,
                        "max_overflow": max_overflow,
                        # Dead connections must fail fast, never hang
                        # a task until its soft time limit.
                        "connect_args": {
                            "connect_timeout": 5,
                            "keepalives": 1,
                            "keepalives_idle": 30,
                            "keepalives_interval": 10,
                            "keepalives_count": 3,
                            "options": "-c statement_timeout=30000",
                        }}
                       if is_postgres else {})
        self._engine = create_engine(
            database_url, pool_pre_ping=True, pool_recycle=1800,
            **pool_kwargs)
        self._sessions = sessionmaker(bind=self._engine,
                                      expire_on_commit=False)
        if create_tables:
            Base.metadata.create_all(self._engine)
            self._migrate()
            self._stamp_schema_version()

    def _migrate(self) -> None:
        """Add any package columns missing from an existing table."""
        columns = {c["name"] for c in inspect(self._engine).get_columns(
            "chatbridge_messages")}
        additions = {
            "status": "VARCHAR(16) DEFAULT 'pending'",
            "status_updated_at": "TIMESTAMP WITH TIME ZONE",
            "provider_id": "VARCHAR(255)",
        }
        for column, ddl in additions.items():
            if column not in columns:
                with self._engine.begin() as conn:
                    conn.execute(text(
                        f"ALTER TABLE chatbridge_messages "
                        f"ADD COLUMN {column} {ddl}"))
        event_columns = {c["name"] for c in inspect(
            self._engine).get_columns("chatbridge_events")}
        if "claimed_at" not in event_columns:
            with self._engine.begin() as conn:
                conn.execute(text(
                    "ALTER TABLE chatbridge_events "
                    "ADD COLUMN claimed_at TIMESTAMP WITH TIME ZONE"))
        with self._engine.begin() as conn:
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS "
                "ix_chatbridge_messages_customer_time "
                "ON chatbridge_messages (customer_id, timestamp)"))
            conn.execute(text(
                "CREATE INDEX IF NOT EXISTS "
                "ix_chatbridge_messages_status_time "
                "ON chatbridge_messages (status, status_updated_at)"))

    def _stamp_schema_version(self) -> None:
        """Record the schema version this code expects.

        Migrations run in order against this number, so an old
        database upgrades step by step instead of by guessing
        which columns happen to exist."""
        with self._sessions() as session:
            row = session.get(MetaRow, "schema_version")
            if row is None:
                session.add(MetaRow(key="schema_version",
                                    value=str(SCHEMA_VERSION)))
            elif int(row.value) < SCHEMA_VERSION:
                row.value = str(SCHEMA_VERSION)
            session.commit()

    def schema_version(self) -> int | None:
        """The schema version recorded in this database."""
        try:
            with self._sessions() as session:
                row = session.get(MetaRow, "schema_version")
                return int(row.value) if row else None
        except Exception:
            return None

    # --- Writing ---------------------------------------------------

    def message_exists(self, channel: Channel, external_id: str) -> bool:
        """True when this channel message is already stored."""
        with self._sessions() as session:
            return MessageModel.exists(session, channel, external_id)

    def save_message(self, message: Message,
                     with_event: bool = False) -> int | bool:
        """Store customer + message in one transaction.

        False when the message is a duplicate; a name/phone learned
        from it is still backfilled onto the customer. With
        with_event, an outbox event is written in the same
        transaction and its id is returned instead of True, so a
        stored message can never lose its hook delivery."""
        with self._sessions() as session:
            customer = CustomerModel.get_or_create(session, message.customer)
            if MessageModel.exists(session, message.channel,
                                   message.external_id):
                session.commit()
                return False
            MessageModel.add(session, message, customer.id)
            event_id = EventModel.add(session, message) \
                if with_event else True
            session.commit()
            return event_id

    def claim_event(self, event_id: int,
                    max_attempts: int = 5) -> str | None:
        """Claim a pending outbox event; return its payload."""
        with self._sessions() as session:
            payload = EventModel.claim(session, event_id, max_attempts)
            session.commit()
            return payload

    def release_event(self, event_id: int) -> None:
        """Return a claimed outbox event to pending."""
        with self._sessions() as session:
            EventModel.release(session, event_id)
            session.commit()

    def mark_event_delivered(self, event_id: int) -> None:
        """Record that an outbox event reached the hooks."""
        with self._sessions() as session:
            EventModel.mark_delivered(session, event_id)
            session.commit()

    def list_pending_events(self, older_than_seconds: int = 60,
                            limit: int = 100) -> list[int]:
        """Ids of outbox events still awaiting delivery."""
        with self._sessions() as session:
            return EventModel.list_pending(
                session, older_than_seconds, limit)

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

    def set_provider_id(self, external_id: str,
                        provider_id: str) -> None:
        """Record the provider's message id for an outgoing row."""
        with self._sessions() as session:
            MessageModel.set_provider_id(session, external_id, provider_id)
            session.commit()

    def provider_id_for(self, external_id: str) -> str:
        """Provider id reactions should target for this message."""
        with self._sessions() as session:
            return MessageModel.provider_id_for(session, external_id)

    def save_reaction(self, reaction: Reaction) -> None:
        """Store or remove (emoji None) one actor's reaction.

        Provider webhooks name the message by provider id; it is
        mapped back to our stable external id so the read API can
        attach the reaction to the stored message."""
        from dataclasses import replace

        with self._sessions() as session:
            stable = MessageModel.external_id_for_provider(
                session, reaction.message_external_id)
            ReactionModel.save(session, replace(
                reaction, message_external_id=stable))
            session.commit()

    def list_reactions(self, channel: Channel,
                       message_external_ids: list[str]
                       ) -> dict[str, list[Reaction]]:
        """Reactions grouped by message external id."""
        with self._sessions() as session:
            return ReactionModel.list_for_messages(
                session, channel, message_external_ids)

    def set_media_path(self, external_id: str, media_path: str,
                       media_mime: str | None = None) -> None:
        """Point a stored message at its downloaded/converted file."""
        with self._sessions() as session:
            MessageModel.set_media_path(session, external_id, media_path,
                                        media_mime)
            session.commit()

    # --- Reading -------------------------------------------------

    def list_conversations(self, limit: int = 50,
                           offset: int = 0) -> list[Conversation]:
        """Customer threads, newest activity first, one page at a time."""
        latest = MessageModel.latest_activity()
        with self._sessions() as session:
            rows = session.execute(
                select(CustomerRow, latest.c.last_at)
                .join(latest, latest.c.customer_id == CustomerRow.id)
                .order_by(latest.c.last_at.desc())
                .limit(limit).offset(offset)).all()
            previews = MessageModel.latest_previews(
                session, [customer.id for customer, _ in rows])
            return [Conversation(
                        id=customer.id,
                        customer=CustomerModel.to_contract(customer),
                        last_message=previews.get(customer.id),
                        last_message_at=last_at)
                    for customer, last_at in rows]

    def list_messages(self, conversation_id: int, limit: int = 50,
                      before_id: int | None = None) -> list[StoredMessage]:
        """The newest page of a thread, oldest first within the page."""
        with self._sessions() as session:
            customer = CustomerModel.get(session, conversation_id)
            if customer is None:
                return []
            contract = CustomerModel.to_contract(customer)
            stored = [MessageModel.to_stored(row, contract)
                      for row in MessageModel.list_for_customer(
                          session, conversation_id, limit, before_id)]
            reactions = ReactionModel.list_for_messages(
                session, contract.channel,
                [s.message.external_id for s in stored])
            return [StoredMessage(
                        id=s.id, message=s.message, status=s.status,
                        reactions=tuple(reactions.get(
                            s.message.external_id, ())))
                    for s in stored]

    def get_customer(self, conversation_id: int) -> Customer | None:
        """The customer behind a conversation id, or None."""
        with self._sessions() as session:
            customer = CustomerModel.get(session, conversation_id)
            return CustomerModel.to_contract(customer) if customer else None


    # --- Recovery and health ---------------------------------------

    def list_stuck_outgoing(self, older_than_seconds: int) -> list[StoredMessage]:
        """Outgoing messages stuck in sending past the given age."""
        with self._sessions() as session:
            stuck = []
            for row in MessageModel.list_stuck(session, older_than_seconds):
                customer = CustomerModel.get(session, row.customer_id)
                if customer is not None:
                    stuck.append(MessageModel.to_stored(
                        row, CustomerModel.to_contract(customer)))
            return stuck

    def reset_stuck_outgoing(self, external_id: str,
                             older_than_seconds: int) -> bool:
        """Atomically move one stuck sending message back to failed."""
        with self._sessions() as session:
            reset = MessageModel.reset_stuck(session, external_id,
                                             older_than_seconds)
            session.commit()
            return reset

    def dispose(self) -> None:
        """Drop pooled connections; each forked worker opens its own."""
        self._engine.dispose()

    def ping(self) -> bool:
        """True when the database answers a trivial query."""
        try:
            with self._engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            return True
        except Exception:
            return False
