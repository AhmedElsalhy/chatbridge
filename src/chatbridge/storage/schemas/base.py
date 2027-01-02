"""Shared SQLAlchemy declarative base.

Every table schema inherits from Base, which registers it in
Base.metadata so PostgresStorage can create all tables at once.
Base itself is not a table.
"""
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Base class that registers every table schema."""
    pass
