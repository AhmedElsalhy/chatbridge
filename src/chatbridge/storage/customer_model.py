"""Logic for the chatbridge_customers table.

Methods take the caller's session and never commit: PostgresStorage
owns the transaction, so saving a customer and its message stays
atomic. The table shape lives in schemas/customer.py.
"""
from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.orm import Session

from ..core.contracts import Customer
from ..core.enums import Channel
from .schemas.customer import CustomerRow


class CustomerModel:
    """Queries and writes against CustomerRow."""

    @staticmethod
    def get_or_create(session: Session, customer: Customer) -> CustomerRow:
        """Fetch a customer, creating it or filling missing identity fields."""
        row = session.scalar(select(CustomerRow).where(
            CustomerRow.channel == customer.channel.value,
            CustomerRow.external_id == customer.external_id))
        if row is None:
            row = CustomerRow(
                channel=customer.channel.value,
                external_id=customer.external_id,
                name=customer.name, phone=customer.phone)
            session.add(row)
            session.flush()
        else:
            # Fill identity fields learned after the customer was
            # first stored (a name or phone may arrive later).
            if not row.name and customer.name:
                row.name = customer.name
            if not row.phone and customer.phone:
                row.phone = customer.phone
        return row

    @staticmethod
    def get(session: Session, customer_id: int) -> CustomerRow | None:
        """Fetch a customer row by id, or None."""
        return session.get(CustomerRow, customer_id)

    @staticmethod
    def to_contract(row: CustomerRow) -> Customer:
        """Convert a customer row into a Customer contract."""
        return Customer(channel=Channel(row.channel),
                        external_id=row.external_id,
                        name=row.name, phone=row.phone)
