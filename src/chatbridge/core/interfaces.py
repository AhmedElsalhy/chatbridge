"""Small interfaces (SOLID). Adding a channel means implementing
ChannelAdapter; the handler, storage, and tasks never change."""
from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Protocol, runtime_checkable

from .contracts import (Conversation, Customer, Message, Reaction,
                        StoredMessage)
from .enums import Channel


class ChannelAdapter(ABC):
    """One messaging channel. Converts wire format <-> data contracts."""

    channel: Channel

    @abstractmethod
    def parse_webhook(self, payload: dict) -> list[Message]:
        """Normalize a webhook payload. Return [] for events to ignore
        (statuses, self-messages, unsupported event kinds...)."""

    def is_relevant(self, payload: dict) -> bool:
        """Cheap pre-queue check: False for events that can never
        become messages (acks, group/status traffic, echoes), so
        they never occupy the incoming queue or a worker."""
        return True

    @abstractmethod
    def verify_webhook(self, body: bytes, signature: str | None) -> bool:
        """True when the webhook signature is valid (or not configured)."""

    def parse_reactions(self, payload: dict) -> list[Reaction]:
        """Extract reactions from a webhook payload, if supported."""
        return []

    def send_reaction(self, customer: Customer,
                      message_external_id: str,
                      emoji: str | None) -> None:
        """Attach an emoji to a message; None removes it."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support reactions")

    def media_headers(self, url: str = "") -> dict:
        """Headers for downloading incoming media URLs, when the
        channel protects them (WAHA serves files behind its API key)."""
        return {}

    @abstractmethod
    def send_text(self, customer: Customer, text: str) -> str:
        """Send a text message. Returns the channel message id."""

    def send_sticker(self, customer: Customer,
                     file_path: str | Path | None = None,
                     sticker_id: str | None = None) -> str:
        """Send a sticker; returns the channel message id.

        WhatsApp takes a WebP file; Messenger takes a sticker_id
        from Meta's free sticker packs."""
        raise NotImplementedError(
            f"{type(self).__name__} does not support stickers")

    @abstractmethod
    def send_media(self, customer: Customer, file_path: str | Path,
                   caption: str | None = None) -> str:
        """Send a file/image/voice note. Returns the channel message id."""


@runtime_checkable
class Storage(Protocol):
    """Persistence the handler needs. The bundled SQLAlchemy/PostgreSQL
    implementation satisfies this; a project may provide its own."""

    def save_message(self, message: Message) -> bool:
        """Persist message + customer. False when it is a duplicate."""

    def message_exists(self, channel: Channel, external_id: str) -> bool:
        """True when this channel message is already stored."""
        ...

    def list_conversations(self, limit: int = 50,
                           offset: int = 0) -> list[Conversation]:
        """Customer threads, newest activity first, one page at a time."""
        ...

    def list_messages(self, conversation_id: int, limit: int = 50,
                      before_id: int | None = None) -> list[StoredMessage]:
        """The newest page of a thread, oldest first within the page.

        Pass the oldest id of the current page as before_id to load
        the page before it."""
        ...

    def get_customer(self, conversation_id: int) -> Customer | None:
        """The customer behind a conversation id, or None."""
        ...

    def claim_outgoing(self, external_id: str) -> bool:
        """Atomically claim an outgoing message for sending. False
        when another run already claimed or sent it."""
        ...

    def set_status(self, external_id: str, status: str) -> None:
        """Record an outgoing message's delivery status."""
        ...

    def set_provider_id(self, external_id: str,
                        provider_id: str) -> None:
        """Record the provider's message id for an outgoing row."""
        ...

    def provider_id_for(self, external_id: str) -> str:
        """Provider id reactions should target for this message."""
        ...

    def save_reaction(self, reaction: Reaction) -> None:
        """Store or remove (emoji None) one actor's reaction."""
        ...

    def list_reactions(self, channel: Channel,
                       message_external_ids: list[str]
                       ) -> dict[str, list[Reaction]]:
        """Reactions grouped by message external id."""
        ...

    def set_media_path(self, external_id: str, media_path: str,
                       media_mime: str | None = None) -> None:
        """Point a stored message at its downloaded/converted file."""
        ...

    def list_stuck_outgoing(self, older_than_seconds: int) -> list[StoredMessage]:
        """Outgoing messages stuck in sending past the given age."""
        ...

    def reset_stuck_outgoing(self, external_id: str,
                             older_than_seconds: int) -> bool:
        """Atomically move one stuck sending message back to failed."""
        ...


@runtime_checkable
class MediaStore(Protocol):
    """Where attachment files live. Local disk by default."""

    def save(self, filename: str, data: bytes) -> str:
        """Store bytes, return the stored path/key."""

    def delete_older_than(self, days: int) -> int:
        """Remove files older than `days`. Returns how many were removed."""


@runtime_checkable
class CustomerLock(Protocol):
    """Serializes work per customer across worker processes.

    acquire() returns a context manager held while one customer's
    message is stored and announced. The bundled implementation is
    Redis-backed (services/locking.py)."""

    def acquire(self, channel: str, external_id: str):
        """Hold this customer's lock for the duration of the block."""
        ...
