"""Fixed value sets shared by every layer.

These are domain values, not database types: channels produce them,
the handler and tasks branch on them, and storage persists their
string values. Keeping them apart from contracts.py makes both files
read as one idea each.
"""
from enum import Enum


class Channel(str, Enum):
    """Messaging channels supported by the package."""
    WHATSAPP = "whatsapp"
    MESSENGER = "messenger"


class Direction(str, Enum):
    """Whether a message was received or sent."""
    INCOMING = "incoming"
    OUTGOING = "outgoing"


class MessageType(str, Enum):
    """Kinds of message content the package understands."""
    TEXT = "text"
    IMAGE = "image"
    AUDIO = "audio"
    VIDEO = "video"
    DOCUMENT = "document"
    STICKER = "sticker"
    LOCATION = "location"
    UNKNOWN = "unknown"
