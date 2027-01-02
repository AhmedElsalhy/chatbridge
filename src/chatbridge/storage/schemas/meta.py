"""Schema for the chatbridge_meta key/value table."""
from __future__ import annotations

from sqlalchemy import String
from sqlalchemy.orm import Mapped, mapped_column

from .base import Base


class MetaRow(Base):
    """One package metadata entry, e.g. schema_version."""
    __tablename__ = "chatbridge_meta"

    key: Mapped[str] = mapped_column(String(64), primary_key=True)
    value: Mapped[str] = mapped_column(String(255))
