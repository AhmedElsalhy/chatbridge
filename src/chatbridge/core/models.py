"""Framework-agnostic domain models. The core knows nothing about Flask,
FastAPI, SQLAlchemy, or any channel's wire format."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum


class Channel(str, Enum):
    WHATSAPP = "whatsapp"
    MESSENGER = "messenger"


class Direction(str, Enum):
    INCOMING = "incoming"
    OUTGOING = "outgoing"


class MessageType(str, Enum):
    TEXT = "text"
    IMAGE = "image"
    AUDIO = "audio"
    VIDEO = "video"
    DOCUMENT = "document"
    LOCATION = "location"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class Customer:
    """A person on one channel. `external_id` is the channel's own id
    (WhatsApp chat id / Messenger PSID); `phone` is filled when known."""
    channel: Channel
    external_id: str
    name: str | None = None
    phone: str | None = None


@dataclass(frozen=True)
class Media:
    """Attachment reference. `url` is the channel's temporary link;
    `local_path` is set once the file is stored locally."""
    type: MessageType
    url: str | None = None
    mime_type: str | None = None
    filename: str | None = None
    local_path: str | None = None


@dataclass(frozen=True)
class Message:
    """One normalized message, identical shape for every channel."""
    channel: Channel
    external_id: str            # channel message id, used for dedupe
    customer: Customer
    direction: Direction
    type: MessageType = MessageType.TEXT
    text: str | None = None
    media: Media | None = None
    timestamp: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    raw: dict = field(default_factory=dict, repr=False)


@dataclass(frozen=True)
class Conversation:
    """One customer thread as an inbox list shows it: the customer,
    the latest message preview, and when it arrived. There is no
    separate conversation table; the customer is the conversation."""
    id: int
    customer: Customer
    last_message: str | None = None
    last_message_at: datetime | None = None


@dataclass(frozen=True)
class StoredMessage:
    """A message as read back from storage, with its row id and the
    outgoing delivery status (pending/sending/sent/failed)."""
    id: int
    message: Message
    status: str = "pending"
