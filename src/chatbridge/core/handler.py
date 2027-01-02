"""The one shared pipeline. Written once, used by every channel:
verify -> parse -> dedupe -> store -> project hook."""
from __future__ import annotations

import logging
from typing import Callable

from .interfaces import ChannelAdapter, Storage
from dataclasses import replace

from .contracts import Media, Message

log = logging.getLogger(__name__)
MessageHook = Callable[[Message], None]


class MessageHandler:
    """Runs every channel webhook through the shared pipeline."""
    def __init__(self, adapters: dict[str, ChannelAdapter],
                 storage: Storage, media_store=None) -> None:
        """Store the channel adapters, storage, and optional media store."""
        self._adapters = adapters
        self._storage = storage
        self._media_store = media_store
        self._hooks: list[MessageHook] = []

    def on_message(self, hook: MessageHook) -> MessageHook:
        """Register a callback for each newly stored message."""
        self._hooks.append(hook)
        return hook

    def handle_webhook(self, channel_name: str, payload: dict,
                       body: bytes = b"", signature: str | None = None) -> list[Message]:
        """Verify, parse, deduplicate, store, and announce webhook messages."""
        adapter = self._adapters[channel_name]
        if not adapter.verify_webhook(body, signature):
            log.warning("Rejected %s webhook: bad signature", channel_name)
            return []
        stored: list[Message] = []
        for message in adapter.parse_webhook(payload):
            if self._storage.message_exists(message.channel, message.external_id):
                continue
            message = self._download_media(message)
            if not self._storage.save_message(message):
                continue
            stored.append(message)
            for hook in self._hooks:
                hook(message)
        return stored


    def _download_media(self, message: Message) -> Message:
        """Download incoming media before its temporary URL expires."""
        media = message.media
        if (self._media_store is None or media is None
                or not media.url or media.local_path):
            return message
        try:
            import requests
            resp = requests.get(media.url, timeout=30)
            resp.raise_for_status()
            local_path = self._media_store.save(
                media.filename or "file", resp.content)
        except Exception:
            log.exception("Could not download media for %s",
                          message.external_id)
            return message
        return replace(message, media=replace(media, local_path=local_path))
