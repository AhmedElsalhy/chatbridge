"""Serialize a Message to and from the outbox payload JSON."""
from __future__ import annotations

import json
from datetime import datetime

from ..core.contracts import Customer, Media, Message
from ..core.enums import Channel, Direction, MessageType


def message_to_payload(message: Message) -> str:
    """JSON snapshot of a message, enough to rebuild it later."""
    media = message.media
    return json.dumps({
        "channel": message.channel.value,
        "external_id": message.external_id,
        "customer": {
            "external_id": message.customer.external_id,
            "name": message.customer.name,
            "phone": message.customer.phone,
        },
        "direction": message.direction.value,
        "type": message.type.value,
        "text": message.text,
        "media": None if media is None else {
            "type": media.type.value,
            "url": media.url,
            "mime_type": media.mime_type,
            "filename": media.filename,
            "local_path": media.local_path,
        },
        "timestamp": message.timestamp.isoformat(),
    })


def message_from_payload(payload: str) -> Message:
    """Rebuild the Message an outbox payload was taken from."""
    data = json.loads(payload)
    channel = Channel(data["channel"])
    media = data.get("media")
    return Message(
        channel=channel,
        external_id=data["external_id"],
        customer=Customer(channel=channel, **data["customer"]),
        direction=Direction(data["direction"]),
        type=MessageType(data["type"]),
        text=data.get("text"),
        media=None if media is None else Media(
            type=MessageType(media["type"]),
            url=media.get("url"), mime_type=media.get("mime_type"),
            filename=media.get("filename"),
            local_path=media.get("local_path")),
        timestamp=datetime.fromisoformat(data["timestamp"]),
    )
