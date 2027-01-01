"""The one shared pipeline. Written once, used by every channel:
verify -> parse -> dedupe -> store -> project hook."""
from __future__ import annotations

import logging
from typing import Callable

from .interfaces import ChannelAdapter, Storage
from .models import Message

log = logging.getLogger(__name__)
MessageHook = Callable[[Message], None]


class MessageHandler:
    def __init__(self, adapters: dict[str, ChannelAdapter],
                 storage: Storage) -> None:
        self._adapters = adapters
        self._storage = storage
        self._hooks: list[MessageHook] = []

    def on_message(self, hook: MessageHook) -> MessageHook:
        """Register project logic (auto-reply, classification, CRM...)."""
        self._hooks.append(hook)
        return hook

    def handle_webhook(self, channel_name: str, payload: dict,
                       body: bytes = b"", signature: str | None = None) -> list[Message]:
        adapter = self._adapters[channel_name]
        if not adapter.verify_webhook(body, signature):
            log.warning("Rejected %s webhook: bad signature", channel_name)
            return []
        stored: list[Message] = []
        for message in adapter.parse_webhook(payload):
            if self._storage.message_exists(message.channel, message.external_id):
                continue
            if not self._storage.save_message(message):
                continue
            stored.append(message)
            for hook in self._hooks:
                hook(message)
        return stored
