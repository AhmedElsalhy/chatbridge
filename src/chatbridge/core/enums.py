"""Fixed value sets shared by every layer.

These are domain values, not database types: channels produce them,
the handler and tasks branch on them, and storage persists their
string values. Keeping them apart from contracts.py makes both files
read as one idea each.
"""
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
