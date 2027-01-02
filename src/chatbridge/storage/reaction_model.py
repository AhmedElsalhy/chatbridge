"""Logic for the chatbridge_reactions table.

Methods take the caller's session and never commit: PostgresStorage
owns the transaction. The table shape lives in schemas/reaction.py.
"""
from __future__ import annotations

from datetime import datetime, timezone

from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from ..core.contracts import Reaction
from ..core.enums import Channel
from .schemas.reaction import ReactionRow


class ReactionModel:
    """Queries and writes against ReactionRow."""

    @staticmethod
    def save(session: Session, reaction: Reaction) -> None:
        """Store one actor's reaction, or remove it when emoji None."""
        where = (
            ReactionRow.channel == reaction.channel.value,
            ReactionRow.message_external_id
            == reaction.message_external_id,
            ReactionRow.actor == reaction.actor,
            ReactionRow.customer_external_id
            == reaction.customer_external_id)
        if not reaction.emoji:
            session.execute(delete(ReactionRow).where(*where))
            return
        row = session.scalar(select(ReactionRow).where(*where))
        if row is None:
            session.add(ReactionRow(
                channel=reaction.channel.value,
                message_external_id=reaction.message_external_id,
                customer_external_id=reaction.customer_external_id,
                actor=reaction.actor, emoji=reaction.emoji))
        else:
            row.emoji = reaction.emoji
            row.updated_at = datetime.now(timezone.utc)

    @staticmethod
    def list_for_messages(
            session: Session, channel: Channel,
            message_external_ids: list[str]
    ) -> dict[str, list[Reaction]]:
        """Reactions grouped by message external id, one query."""
        if not message_external_ids:
            return {}
        rows = session.scalars(
            select(ReactionRow).where(
                ReactionRow.channel == channel.value,
                ReactionRow.message_external_id.in_(
                    message_external_ids))).all()
        grouped: dict[str, list[Reaction]] = {}
        for row in rows:
            grouped.setdefault(row.message_external_id, []).append(
                Reaction(channel=Channel(row.channel),
                         customer_external_id=row.customer_external_id,
                         message_external_id=row.message_external_id,
                         actor=row.actor, emoji=row.emoji))
        return grouped
