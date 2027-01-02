"""Celery wiring: two queues, four tasks.

    <queue_name>.incoming   process_webhook
    <queue_name>.outgoing   send_text, send_media, cleanup_media

RabbitMQ is the broker and Redis the result backend, as configured
by the project. Task payloads stay serializable: adapters are
rebuilt inside the worker from plain config dicts.

Delivery is at-least-once (acks_late): a crashed worker's task is
redelivered. Incoming redelivery is deduplicated by storage, and
the outgoing row's status claim stops a second send.

Tasks are classes defined once at module level. Per-instance state
(storage, handler, retry knobs) lives on the Celery app, so several
ChatBridge instances can coexist in one process.
"""
from __future__ import annotations

import logging
from dataclasses import asdict, dataclass
from typing import Any, Callable

from celery import Celery, Task
from celery.exceptions import Ignore
from celery.schedules import crontab
from celery.signals import worker_process_init
from kombu import Exchange, Queue

from ..channels.messenger import MessengerMeta
from ..channels.whatsapp import WhatsAppWAHA
from ..core.contracts import Customer, Reaction
from ..core.enums import Channel
from ..core.errors import PermanentSendError
from ..core.interfaces import ChannelAdapter
from ..storage.local_media import LocalMediaStore

log = logging.getLogger(__name__)

_ADAPTERS = {"whatsapp": WhatsAppWAHA, "messenger": MessengerMeta}


MAX_MEDIA_BYTES = 25 * 1024 * 1024


def _read_capped(response) -> bytes:
    """Stream a download with a hard size cap.

    A huge file must fail the task, not OOM-kill the worker into
    a redelivery loop."""
    chunks, total = [], 0
    for chunk in response.iter_content(65536):
        total += len(chunk)
        if total > MAX_MEDIA_BYTES:
            raise ValueError(
                f"Media exceeds {MAX_MEDIA_BYTES} bytes; refusing")
        chunks.append(chunk)
    return b"".join(chunks)


def adapter_for(state, channel_name: str) -> ChannelAdapter:
    """Build an adapter from the worker's own channel config.

    Task payloads carry only the channel name, never credentials,
    so tokens stay out of the broker, dead-letter queue, and
    Flower."""
    config = (state.channel_configs or {}).get(channel_name)
    if config is None:
        raise RuntimeError(
            f"No channel config for {channel_name!r} in this worker; "
            "the worker must import the same ChatBridge setup")
    return build_adapter(channel_name, config)


def build_adapter(channel_name: str, config: dict) -> ChannelAdapter:
    """Create a channel adapter from its plain config dict."""
    return _ADAPTERS[channel_name](**config)


def customer_payload(customer: Customer) -> dict:
    """Convert a Customer contract into a serializable task payload."""
    data = asdict(customer)
    data["channel"] = customer.channel.value
    return data


def _customer(data: dict) -> Customer:
    """Rebuild a Customer contract from a task payload."""
    return Customer(Channel(data["channel"]), data["external_id"],
                    data.get("name"), data.get("phone"))


@dataclass
class _State:
    """Per-instance state the tasks reach through their Celery app."""

    storage: Any = None
    handler: Any = None
    metrics: Any = None
    rate_limiter: Any = None
    rate_limits: dict = None
    channel_configs: dict = None
    media_root: str = "media"
    broker_url: str = ""
    dead_queue: str | None = None
    stuck_after: int = 300
    max_retries: int = 8
    retry_delay: int = 30


class _ChatbridgeTask(Task):
    """Base task: shared state access and retry policy."""

    def __call__(self, *args, **kwargs):
        """Time every task run into the metrics percentiles."""
        import time
        start = time.perf_counter()
        try:
            return super().__call__(*args, **kwargs)
        except Exception as exc:
            # A dropped database connection is transient: retry
            # with backoff instead of failing the task outright.
            # The pool discards the dead connection on checkout.
            if type(exc).__name__ in ("OperationalError",
                                      "InterfaceError") or (
                    type(exc).__module__.startswith("redis")):
                log.warning("%s hit a database error, retrying: %s",
                            self.name, exc)
                self.retry_later(exc)
            raise
        finally:
            metrics = getattr(self.state, "metrics", None)
            if metrics is not None:
                metrics.record_duration(
                    (time.perf_counter() - start) * 1000)

    @property
    def state(self) -> _State:
        """The owning ChatBridge instance's state."""
        return self.app._chatbridge_state

    def retry_later(self, exc: Exception):
        """Retry, or dead-letter when the retries are exhausted."""
        if self.request.retries >= self.state.max_retries:
            self._dead_letter(exc)
            raise exc
        countdown = min(
            self.state.retry_delay * (2 ** self.request.retries), 900)
        raise self.retry(exc=exc, max_retries=self.state.max_retries,
                         countdown=countdown)

    def _dead_letter(self, exc: Exception) -> None:
        """Park a permanently failed task on the dead-letter queue.

        The payload, error, and failure time are kept for inspection
        and manual replay instead of vanishing after the last retry."""
        state = self.state
        if not state.dead_queue:
            return
        try:
            from datetime import datetime, timezone

            from kombu import Connection, Queue
            payload = {
                "task": self.name,
                "args": list(self.request.args or ()),
                "kwargs": dict(self.request.kwargs or {}),
                "error": f"{type(exc).__name__}: {exc}",
                "retries": self.request.retries,
                "failed_at": datetime.now(timezone.utc).isoformat(),
            }
            queue = Queue(state.dead_queue, durable=True)
            with Connection(state.broker_url) as conn:
                producer = conn.Producer(serializer="json")
                producer.publish(payload, routing_key=state.dead_queue,
                                 declare=[queue])
            if state.metrics:
                state.metrics.incr("dead_lettered")
            log.error("Dead-lettered %s after %s retries: %s",
                      self.name, self.request.retries, exc)
        except Exception:
            log.exception("Could not dead-letter %s", self.name)


# --- Incoming ------------------------------------------------------


class ProcessWebhookTask(_ChatbridgeTask):
    """Store one queued incoming webhook's messages."""

    name = "chatbridge.process_webhook"

    def run(self, channel_name: str, payload: dict) -> int:
        """Parse, deduplicate, store, and announce the webhook."""
        if self.state.handler is None:
            raise RuntimeError("process_webhook needs a handler; "
                               "build Celery through ChatBridge")
        try:
            stored = self.state.handler.process_webhook(channel_name,
                                                        payload)
        except Exception as exc:
            log.exception("Queued webhook failed on %s; retrying",
                          channel_name)
            self.retry_later(exc)
        for message in stored:
            media = message.media
            if media and media.url and not media.local_path:
                self.app.tasks["chatbridge.download_media"].delay(
                    channel_name, message.external_id, media.url,
                    media.filename or "file")
        return len(stored)


# --- Outgoing ------------------------------------------------------


class _SendTask(_ChatbridgeTask):
    """Shared outgoing flow: claim the row, send, record the outcome."""

    def _send(self, channel_name: str,
              customer: dict, external_id: str | None,
              send: Callable[[ChannelAdapter, Customer], str]) -> str:
        """Claim, send, and record the outcome of one queued message."""
        self._wait_for_rate(channel_name)
        storage = self.state.storage
        if storage is not None and external_id:
            if not storage.claim_outgoing(external_id):
                log.info("Outgoing %s already claimed/sent; skipping",
                         external_id)
                return ""
        try:
            result = send(adapter_for(self.state, channel_name),
                          _customer(customer))
        except PermanentSendError as exc:
            if storage is not None and external_id:
                storage.set_status(external_id, "failed")
            if self.state.metrics:
                self.state.metrics.incr("outgoing_failed")
                self.state.metrics.incr("permanent_failed")
                if exc.reason == "token_expired":
                    self.state.metrics.incr("token_expired")
            log.error("Permanent send failure on %s (%s); "
                      "not retrying", channel_name, exc)
            self._dead_letter(exc)
            return ""
        except Exception as exc:
            if storage is not None and external_id:
                storage.set_status(external_id, "failed")
            if self.state.metrics:
                self.state.metrics.incr("outgoing_failed")
            log.exception("Queued send failed on %s; retrying",
                          channel_name)
            self.retry_later(exc)
        if storage is not None and external_id:
            if result:
                storage.set_provider_id(external_id, result)
            storage.set_status(external_id, "sent")
        if self.state.metrics:
            self.state.metrics.incr("outgoing_sent")
        return result

    def _wait_for_rate(self, channel_name: str) -> None:
        """Wait for this channel's send token, when a limit is set.

        The bucket is shared in Redis across workers. Short waits
        sleep in place; longer ones requeue the task for later."""
        import time
        limits = self.state.rate_limits or {}
        rate = limits.get(channel_name)
        if not rate or self.state.rate_limiter is None:
            return
        waited = 0.0
        while True:
            wait = self.state.rate_limiter.acquire(channel_name, rate)
            if wait <= 0:
                return
            if waited + wait > 10:
                self.apply_async(args=self.request.args,
                             kwargs=self.request.kwargs,
                             countdown=wait)
                raise Ignore()
            time.sleep(wait)
            waited += wait


class SendTextTask(_SendTask):
    """Send one queued text message."""

    name = "chatbridge.send_text"

    def run(self, channel_name: str,
            customer: dict, text: str,
            external_id: str | None = None) -> str:
        """Send the text through the channel adapter."""
        return self._send(
            channel_name, customer, external_id,
            lambda adapter, cust: adapter.send_text(cust, text))


class SendMediaTask(_SendTask):
    """Send one queued media message."""

    name = "chatbridge.send_media"

    def run(self, channel_name: str,
            customer: dict, file_path: str,
            caption: str | None = None,
            external_id: str | None = None) -> str:
        """Send the file through the channel adapter."""
        return self._send(
            channel_name, customer, external_id,
            lambda adapter, cust: adapter.send_media(cust, file_path,
                                                     caption))


class DownloadMediaTask(_ChatbridgeTask):
    """Download one incoming media file after its message is stored.

    Separate from process_webhook so a large file cannot block the
    incoming queue; the stored row is pointed at the file when the
    download lands."""

    name = "chatbridge.download_media"

    def run(self, channel_name: str,
            external_id: str, url: str, filename: str) -> str:
        """Fetch the media URL and record its local path."""
        import requests

        adapter = adapter_for(self.state, channel_name)
        try:
            response = requests.get(
                url, timeout=60, stream=True,
                headers=adapter.media_headers(url))
            response.raise_for_status()
            content = _read_capped(response)
        except requests.HTTPError as exc:
            status = (exc.response.status_code
                          if exc.response is not None else 0)
            if 400 <= status < 500 and status not in (408, 429):
                log.error("Media for %s gone (%s); not retrying",
                          external_id, status)
                self._dead_letter(exc)
                return ""
            self.retry_later(exc)
        except Exception as exc:
            self.retry_later(exc)
        local_path = LocalMediaStore(self.state.media_root).save(
            filename, content)
        if self.state.storage is not None:
            self.state.storage.set_media_path(external_id, local_path)
        return local_path


class SendVoiceTask(_SendTask):
    """Convert a voice recording in the worker, then send it.

    Conversion (FFmpeg) used to run in the web process and delay
    the send response; the raw recording is stored first and this
    task converts it for the channel."""

    name = "chatbridge.send_voice"

    def run(self, channel_name: str,
            customer: dict, file_path: str, filename: str,
            mime_type: str | None = None,
            external_id: str | None = None) -> str:
        """Convert the recording for the channel and send it."""
        def convert_and_send(adapter, cust):
            from pathlib import Path

            from ..services.voice import create_voice_attachment

            raw = Path(file_path)
            attachment = create_voice_attachment(
                raw.read_bytes(), filename, mime_type, cust.channel)
            converted = raw.with_name(
                f"{raw.stem}-{attachment.filename}")
            converted.write_bytes(attachment.content)
            if self.state.storage is not None and external_id:
                self.state.storage.set_media_path(
                    external_id, str(converted), attachment.mime_type)
            return adapter.send_media(cust, converted)

        return self._send(channel_name, customer,
                          external_id, convert_and_send)


class SendStickerTask(_SendTask):
    """Send one sticker (WebP file on WhatsApp, id on Messenger)."""

    name = "chatbridge.send_sticker"

    def run(self, channel_name: str,
            customer: dict, file_path: str | None = None,
            sticker_id: str | None = None,
            external_id: str | None = None) -> str:
        """Send the sticker through the channel adapter."""
        return self._send(
            channel_name, customer, external_id,
            lambda adapter, cust: adapter.send_sticker(
                cust, file_path, sticker_id))


class SendReactionTask(_ChatbridgeTask):
    """Attach or remove the business's reaction on one message."""

    name = "chatbridge.send_reaction"

    def run(self, channel_name: str,
            customer: dict, message_external_id: str,
            emoji: str | None = None) -> str:
        """Send the reaction and record it locally."""
        cust = _customer(customer)
        target = message_external_id
        if self.state.storage is not None:
            target = self.state.storage.provider_id_for(
                message_external_id)
        try:
            adapter_for(self.state, channel_name).send_reaction(
                cust, target, emoji)
        except PermanentSendError as exc:
            log.error("Permanent reaction failure on %s (%s)",
                      channel_name, exc)
            self._dead_letter(exc)
            return ""
        except Exception as exc:
            self.retry_later(exc)
        if self.state.storage is not None:
            self.state.storage.save_reaction(Reaction(
                channel=cust.channel,
                customer_external_id=cust.external_id,
                message_external_id=message_external_id,
                actor="me", emoji=emoji))
        return emoji or ""


class FlushDebounceTask(_ChatbridgeTask):
    """Fire the batch hooks for one customer's debounced burst."""

    name = "chatbridge.flush_debounce"

    def run(self, channel: str, external_id: str,
            generation: int) -> int:
        """Deliver the buffered batch when still the latest."""
        if self.state.handler is None:
            return 0
        return self.state.handler.flush_debounce(
            channel, external_id, generation)


# --- Maintenance ---------------------------------------------------


class CleanupMediaTask(_ChatbridgeTask):
    """Delete media files past the retention period."""

    name = "chatbridge.cleanup_media"

    def run(self, media_root: str, retention_days: int) -> int:
        """Remove old incoming and outgoing media files."""
        removed = LocalMediaStore(media_root).delete_older_than(
            retention_days)
        log.info("Media cleanup removed %s files", removed)
        return removed


class RecoverStuckTask(_ChatbridgeTask):
    """Requeue outgoing messages stuck in sending.

    A worker that dies after claiming a row but before recording
    the outcome leaves it in sending forever. Past stuck_after
    seconds the row is reset to failed and the send is requeued.
    The trade-off: if the original send actually reached the
    customer, the requeue sends a duplicate; stuck_after is the
    knob that balances loss against duplication."""

    name = "chatbridge.recover_stuck"

    def run(self) -> int:
        """Reset and requeue every stuck outgoing message."""
        state = self.state
        if not state.stuck_after or state.storage is None:
            return 0
        recovered = 0
        for stored in state.storage.list_stuck_outgoing(state.stuck_after):
            message = stored.message
            if not state.storage.reset_stuck_outgoing(
                    message.external_id, state.stuck_after):
                continue
            customer = customer_payload(message.customer)
            try:
                self._requeue(message, customer)
            except Exception:
                # Broker down mid-recovery: put the row back to
                # pending so the next sweep retries it.
                state.storage.set_status(message.external_id,
                                         "pending")
                log.exception("Recovery requeue failed for %s; "
                              "back to pending", message.external_id)
                continue
            recovered += 1
        if recovered and state.metrics:
            state.metrics.incr("recovered_stuck", recovered)
        if recovered:
            log.warning("Recovered %s stuck outgoing messages", recovered)
        return recovered

    def _requeue(self, message, customer) -> None:
        """Queue the right send task for a recovered message."""
        if True:
            if (message.text or "").startswith("sticker:"):
                self.app.tasks["chatbridge.send_sticker"].delay(
                    message.channel.value, customer,
                    None, message.text.split(":", 1)[1],
                    message.external_id)
            elif message.type.value == "audio" and message.media \
                    and message.media.local_path:
                import os
                self.app.tasks["chatbridge.send_voice"].delay(
                    message.channel.value, customer,
                    message.media.local_path,
                    os.path.basename(message.media.local_path),
                    message.media.mime_type, message.external_id)
            elif message.media and message.media.local_path:
                self.app.tasks["chatbridge.send_media"].delay(
                    message.channel.value, customer,
                    message.media.local_path, message.text,
                    message.external_id)
            else:
                self.app.tasks["chatbridge.send_text"].delay(
                    message.channel.value, customer,
                    message.text or "", message.external_id)


class DeliverEventTask(_ChatbridgeTask):
    """Deliver one outbox event to the project hooks."""

    name = "chatbridge.deliver_event"

    def run(self, event_id: int) -> bool:
        """Run the hooks for a pending event, at least once."""
        if self.state.handler is None:
            return False
        return self.state.handler.deliver_event(event_id)


class RecoverEventsTask(_ChatbridgeTask):
    """Requeue outbox events a crashed worker left pending."""

    name = "chatbridge.recover_events"

    def run(self) -> int:
        """Queue delivery for every stale pending event."""
        state = self.state
        if state.storage is None or not hasattr(
                state.storage, "list_pending_events"):
            return 0
        ids = state.storage.list_pending_events(older_than_seconds=60)
        for event_id in ids:
            self.app.tasks["chatbridge.deliver_event"].delay(event_id)
        if ids and state.metrics:
            state.metrics.incr("recovered_events", len(ids))
        return len(ids)


_TASK_CLASSES = (ProcessWebhookTask, SendTextTask, SendMediaTask,
                 DownloadMediaTask, SendVoiceTask, SendReactionTask,
                 FlushDebounceTask, SendStickerTask,
                 CleanupMediaTask, DeliverEventTask,
                 RecoverEventsTask, RecoverStuckTask)


# --- App factory ---------------------------------------------------


def make_celery(broker_url: str, backend_url: str,
                media_root: str | None = None,
                media_retention_days: int = 30,
                database_url: str | None = None,
                max_retries: int = 8,
                retry_delay: int = 30,
                acks_late: bool = True,
                reject_on_worker_lost: bool = True,
                prefetch_multiplier: int = 1,
                soft_time_limit: int = 120,
                time_limit: int = 180,
                result_expires: int = 86400,
                max_tasks_per_child: int | None = 1000,
                queue_name: str = "chatbridge",
                rate_limits: dict | None = None,
                dead_letter: bool = True,
                stuck_after: int = 300,
                storage=None, handler=None, metrics=None,
                rate_limiter=None, channel_configs=None) -> Celery:
    """Create the Celery app with chatbridge tasks registered.

    Defaults follow the production guidance in Celery's docs:
    at-least-once delivery (acks_late + reject_on_worker_lost),
    prefetch 1 so a busy worker cannot hoard tasks, soft/hard time
    limits, and periodic child recycling. Every knob is a parameter
    so callers can tune it through celery_options.

    Run the worker with:  celery -A your_module.celery_app worker
    Run the scheduler:    celery -A your_module.celery_app beat
    """
    incoming_queue = f"{queue_name}.incoming"
    outgoing_queue = f"{queue_name}.outgoing"
    hooks_queue = f"{queue_name}.hooks"
    app = Celery("chatbridge", broker=broker_url, backend=backend_url)
    app.conf.update(
        task_serializer="json",
        accept_content=["json"],
        task_acks_late=acks_late,
        task_reject_on_worker_lost=reject_on_worker_lost,
        worker_prefetch_multiplier=prefetch_multiplier,
        task_soft_time_limit=soft_time_limit,
        task_time_limit=time_limit,
        result_expires=result_expires,
        worker_max_tasks_per_child=max_tasks_per_child,
        task_default_queue=outgoing_queue,
        # One worker consumes all queues; split with -Q to scale
        # incoming, outgoing, and hooks separately, so a slow
        # hook (an LLM call) never blocks receiving.
        task_queues=(
            Queue(incoming_queue, Exchange(incoming_queue),
                  routing_key=incoming_queue),
            Queue(outgoing_queue, Exchange(outgoing_queue),
                  routing_key=outgoing_queue),
            Queue(hooks_queue, Exchange(hooks_queue),
                  routing_key=hooks_queue),
        ),
        task_routes={
            "chatbridge.process_webhook": {"queue": incoming_queue},
            "chatbridge.send_text": {"queue": outgoing_queue},
            "chatbridge.send_media": {"queue": outgoing_queue},
            "chatbridge.send_voice": {"queue": outgoing_queue},
            "chatbridge.download_media": {"queue": incoming_queue},
            "chatbridge.send_reaction": {"queue": outgoing_queue},
            "chatbridge.send_sticker": {"queue": outgoing_queue},
            "chatbridge.flush_debounce": {"queue": hooks_queue},
            "chatbridge.cleanup_media": {"queue": outgoing_queue},
            "chatbridge.recover_stuck": {"queue": outgoing_queue},
            "chatbridge.deliver_event": {"queue": hooks_queue},
            "chatbridge.recover_events": {"queue": incoming_queue},
        },
    )
    schedule = {}
    if media_root:
        schedule["chatbridge-cleanup-media"] = {
            "task": "chatbridge.cleanup_media",
            "schedule": crontab(hour=3, minute=0),
            "args": (media_root, media_retention_days),
        }
    if stuck_after:
        schedule["chatbridge-recover-stuck"] = {
            "task": "chatbridge.recover_stuck",
            "schedule": 300.0,
        }
    schedule["chatbridge-recover-events"] = {
        "task": "chatbridge.recover_events",
        "schedule": 300.0,
    }
    if schedule:
        app.conf.beat_schedule = schedule
    if storage is None and database_url:
        from ..storage.postgres import PostgresStorage
        storage = PostgresStorage(database_url, create_tables=False)
    from ..services.ratelimit import parse_rate
    app._chatbridge_state = _State(
        storage=storage, handler=handler, metrics=metrics,
        rate_limiter=rate_limiter,
        rate_limits={channel: parse_rate(rate)
                     for channel, rate in (rate_limits or {}).items()},
        channel_configs=channel_configs or {},
        media_root=media_root or "media",
        broker_url=broker_url,
        dead_queue=f"{queue_name}.dead" if dead_letter else None,
        stuck_after=stuck_after,
        max_retries=max_retries, retry_delay=retry_delay)
    def _dispose_after_fork(**_kwargs):
        """Drop inherited DB connections in each forked worker child."""
        dispose = getattr(storage, "dispose", None)
        if dispose is not None:
            dispose()

    worker_process_init.connect(_dispose_after_fork, sender=app,
                                weak=False)
    for task_class in _TASK_CLASSES:
        app.register_task(task_class())
    # Convenient handles for ChatBridge.
    app.chatbridge_process_webhook = app.tasks["chatbridge.process_webhook"]
    app.chatbridge_send_text = app.tasks["chatbridge.send_text"]
    app.chatbridge_send_media = app.tasks["chatbridge.send_media"]
    app.chatbridge_send_voice = app.tasks["chatbridge.send_voice"]
    app.chatbridge_send_reaction = app.tasks["chatbridge.send_reaction"]
    app.chatbridge_send_sticker = app.tasks["chatbridge.send_sticker"]
    app.chatbridge_flush_debounce = app.tasks["chatbridge.flush_debounce"]
    app.chatbridge_deliver_event = app.tasks["chatbridge.deliver_event"]
    return app
