"""Small interfaces (SOLID). Adding a channel means implementing
ChannelAdapter; the handler, storage, and tasks never change."""
from __future__ import annotations

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Protocol, runtime_checkable

from .contracts import Conversation, Customer, Message, StoredMessage
from .enums import Channel


class ChannelAdapter(ABC):
    """One messaging channel. Converts wire format <-> data contracts."""

    channel: Channel

    @abstractmethod
    def parse_webhook(self, payload: dict) -> list[Message]:
        """Normalize a webhook payload. Return [] for events to ignore
        (statuses, self-messages, unsupported event kinds...)."""

    @abstractmethod
    def verify_webhook(self, body: bytes, signature: str | None) -> bool:
        """True when the webhook signature is valid (or not configured)."""

    @abstractmethod
    def send_text(self, customer: Customer, text: str) -> str:
        """Send a text message. Returns the channel message id."""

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

    def list_conversations(self) -> list[Conversation]:
        """Every customer thread, newest activity first."""
        ...

    def list_messages(self, conversation_id: int) -> list[StoredMessage]:
        """One thread's messages, oldest first."""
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


@runtime_checkable
class MediaStore(Protocol):
    """Where attachment files live. Local disk by default."""

    def save(self, filename: str, data: bytes) -> str:
        """Store bytes, return the stored path/key."""

    def delete_older_than(self, days: int) -> int:
        """Remove files older than `days`. Returns how many were removed."""
