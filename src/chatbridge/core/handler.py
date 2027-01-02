"""The one shared incoming pipeline, written once for every channel:

    verify signature -> queue -> parse -> dedupe -> download media
    -> per-customer lock -> store -> project hooks

Verification happens in the web process before queueing; everything
after it runs in the Celery worker (see tasks/celery_tasks.py).
"""
from __future__ import annotations

import logging
from contextlib import contextmanager
from dataclasses import replace
from typing import Callable, Iterator

from .contracts import Message
from .interfaces import ChannelAdapter, CustomerLock, Storage

log = logging.getLogger(__name__)
MessageHook = Callable[[Message], None]


class _NoMetrics:
    """No-op counters, used when no metrics are configured."""

    def incr(self, field: str, amount: int = 1) -> None:
        """Discard the increment."""


class _Unlocked:
    """No-op customer lock, used when no lock is configured."""

    @contextmanager
    def acquire(self, channel: str, external_id: str) -> Iterator[None]:
        """Enter without locking; deduplication still applies."""
        yield


class MessageHandler:
    """Runs every channel webhook through the shared pipeline."""

    def __init__(self, adapters: dict[str, ChannelAdapter],
                 storage: Storage, media_store=None,
                 lock: CustomerLock | None = None, metrics=None,
                 download_inline: bool = True,
                 debouncer=None, schedule_flush=None,
                 schedule_event=None) -> None:
        """Store adapters, storage, media store, lock, and metrics.

        With download_inline=False the message is stored first and
        its media URL stays on the returned message, so the caller
        can download it in a separate task."""
        self._adapters = adapters
        self._storage = storage
        self._media_store = media_store
        self._lock = lock or _Unlocked()
        self._metrics = metrics or _NoMetrics()
        self._hooks: list[MessageHook] = []
        self._batch_hooks: list = []
        self._reaction_hooks: list = []
        self._debouncer = debouncer
        self._schedule_flush = schedule_flush
        self._schedule_event = schedule_event
        self._download_inline = download_inline

    def on_message(self, hook: MessageHook) -> MessageHook:
        """Register a callback for each newly stored message."""
        self._hooks.append(hook)
        return hook

    def on_messages(self, hook):
        """Register a callback for a debounced batch of messages.

        The hook receives (customer, messages) once the customer
        has been quiet for the debounce window. Needs
        debounce_seconds set on ChatBridge."""
        self._batch_hooks.append(hook)
        return hook

    def flush_debounce(self, channel: str, external_id: str,
                       generation: int) -> int:
        """Fire the batch hooks when the generation is current."""
        if self._debouncer is None:
            return 0
        messages = self._debouncer.take(channel, external_id, generation)
        if not messages:
            return 0
        for hook in self._batch_hooks:
            hook(messages[0].customer, messages)
        return len(messages)

    def on_reaction(self, hook):
        """Register a callback for each incoming reaction."""
        self._reaction_hooks.append(hook)
        return hook

    # --- Step 1: verify (web process, before queueing) -----------

    def verify_webhook(self, channel_name: str, body: bytes = b"",
                       signature: str | None = None) -> bool:
        """Check a webhook signature before the payload is queued."""
        adapter = self._adapters[channel_name]
        if not adapter.verify_webhook(body, signature):
            log.warning("Rejected %s webhook: bad signature", channel_name)
            return False
        return True

    def is_relevant(self, channel_name: str, payload: dict) -> bool:
        """Ask the channel whether this event can become a message."""
        return self._adapters[channel_name].is_relevant(payload)

    def handle_webhook(self, channel_name: str, payload: dict,
                       body: bytes = b"",
                       signature: str | None = None) -> list[Message]:
        """Verify and process a webhook in one call, without queueing."""
        if not self.verify_webhook(channel_name, body, signature):
            return []
        return self.process_webhook(channel_name, payload)

    # --- Step 2: process (Celery worker, after queueing) ---------

    def process_webhook(self, channel_name: str,
                        payload: dict) -> list[Message]:
        """Parse, deduplicate, store, and announce webhook messages.

        The signature was already verified before queueing."""
        adapter = self._adapters[channel_name]
        for reaction in adapter.parse_reactions(payload):
            self._storage.save_reaction(reaction)
            for hook in self._reaction_hooks:
                hook(reaction)
        stored: list[Message] = []
        for message in adapter.parse_webhook(payload):
            if self._already_stored(message):
                self._metrics.incr("incoming_duplicate")
                continue
            # Download outside the lock: a large file must not block
            # the same customer's other messages while it downloads.
            if self._download_inline:
                message = self._download_media(message, adapter)
            if self._store_and_announce(message):
                stored.append(message)
        return stored

    def _store_and_announce(self, message: Message) -> bool:
        """Store one message and run the hooks, under the customer lock.

        Returns False when the message was already stored, which is
        how a redelivered webhook is deduplicated."""
        customer = message.customer
        with self._lock.acquire(customer.channel.value,
                                customer.external_id):
            if self._already_stored(message):
                self._metrics.incr("incoming_duplicate")
                return False
            use_outbox = (self._schedule_event is not None
                          and hasattr(self._storage, "claim_event"))
            saved = self._storage.save_message(
                message, with_event=use_outbox) \
                if use_outbox else self._storage.save_message(message)
            if not saved:
                self._metrics.incr("incoming_duplicate")
                return False
            self._metrics.incr("incoming_stored")
            if use_outbox:
                # Hooks run in the deliver_event task; the event row
                # was written with the message, so a crash here
                # leaves it pending for recovery, never lost.
                self._schedule_event(saved)
                return True
            # Hooks are for incoming messages only: an outgoing
            # echo must never trigger a reply loop.
            if message.direction.value == "incoming":
                for hook in self._hooks:
                    hook(message)
            if (self._debouncer is not None and self._batch_hooks
                    and message.direction.value == "incoming"):
                generation, delay = self._debouncer.add(message)
                if self._schedule_flush is not None:
                    self._schedule_flush(customer.channel.value,
                                         customer.external_id,
                                         generation, delay)
            return True

    def deliver_event(self, event_id: int) -> bool:
        """Deliver one outbox event to the hooks, at least once.

        The event is marked delivered only after every hook ran,
        so a crash mid-delivery redelivers instead of losing the
        message. Hooks must tolerate a rare repeat."""
        from ..services.events import message_from_payload

        payload = self._storage.claim_event(event_id)
        if payload is None:
            return False
        message = message_from_payload(payload)
        try:
            if message.direction.value == "incoming":
                for hook in self._hooks:
                    hook(message)
        except Exception:
            release = getattr(self._storage, "release_event", None)
            if release is not None:
                release(event_id)
            raise
        customer = message.customer
        if (self._debouncer is not None and self._batch_hooks
                and message.direction.value == "incoming"):
            generation, delay = self._debouncer.add(message)
            if self._schedule_flush is not None:
                self._schedule_flush(customer.channel.value,
                                     customer.external_id,
                                     generation, delay)
        self._storage.mark_event_delivered(event_id)
        return True

    def _already_stored(self, message: Message) -> bool:
        """True when this channel message id is already in storage."""
        return self._storage.message_exists(message.channel,
                                            message.external_id)

    def _download_media(self, message: Message, adapter) -> Message:
        """Download incoming media before its temporary URL expires."""
        media = message.media
        if (self._media_store is None or media is None
                or not media.url or media.local_path):
            return message
        try:
            import requests
            response = requests.get(media.url, timeout=30,
                                    headers=adapter.media_headers(media.url))
            response.raise_for_status()
            local_path = self._media_store.save(
                media.filename or "file", response.content)
        except Exception:
            log.exception("Could not download media for %s",
                          message.external_id)
            return message
        return replace(message, media=replace(media, local_path=local_path))
