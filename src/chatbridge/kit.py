"""ChatBridge facade: the one object a project configures.

    kit = ChatBridge(
        channels={
            "whatsapp": WhatsAppWAHA(base_url=..., session=..., api_key=...),
            "messenger": MessengerMeta(page_id=..., page_token=...),
        },
        channel_configs={...},          # same kwargs, for worker rebuild
        database_url="postgresql://...",
        broker_url="amqp://guest:guest@localhost//",
        backend_url="redis://localhost:6379/0",
        media_root="media",
    )

    @kit.on_message
    def handle(message):
        kit.send_text(message.customer, "Got it, thanks!")
"""
from __future__ import annotations

import logging

log = logging.getLogger(__name__)

from pathlib import Path

from .core.contracts import Customer, Media, Message
from .core.enums import Direction, MessageType
from .core.handler import MessageHandler, MessageHook
from .core.interfaces import ChannelAdapter, Storage
from .storage.local_media import LocalMediaStore
from .storage.postgres import PostgresStorage
from .tasks.celery_tasks import customer_payload, make_celery


class ChatBridge:
    """The configured entry point for receiving and sending messages."""
    def __init__(self, channels: dict[str, ChannelAdapter],
                 channel_configs: dict[str, dict],
                 database_url: str | None = None,
                 broker_url: str = "", backend_url: str = "",
                 media_root: str | Path = "media",
                 media_retention_days: int = 30,
                 celery_options: dict | None = None,
                 storage: Storage | None = None,
                 flower_username: str | None = None,
                 flower_password: str | None = None,
                 pool_size: int = 5,
                 max_overflow: int = 10,
                 max_webhook_bytes: int = 1024 * 1024,
                 debounce_seconds: float = 0,
                 debounce_max_seconds: float = 30,
                 allow_unsigned: bool = False) -> None:
        """storage: bring your own database by implementing the
        Storage protocol; omit it and the bundled PostgreSQL storage
        is built from database_url. celery_options overrides any
        make_celery knob: max_retries, retry_delay, acks_late,
        reject_on_worker_lost, prefetch_multiplier, soft_time_limit,
        time_limit, result_expires, max_tasks_per_child, queue_name,
        plus lock_url, lock_expire, lock_blocking_timeout for the
        per-customer Redis lock, rate_limits per channel (for example
        {"whatsapp": "10/s"}), dead_letter, and stuck_after."""
        self._flower_username = flower_username
        self._flower_password = flower_password
        self.channels = channels
        self._configs = channel_configs
        for name, config in (channel_configs or {}).items():
            if not (config.get("webhook_secret")
                    or config.get("app_secret")):
                secret_name = ("webhook_secret" if name == "whatsapp"
                               else "app_secret")
                if not allow_unsigned:
                    raise ValueError(
                        f"Channel {name} has no {secret_name}: "
                        "forged webhooks would be accepted. Set it, "
                        "or pass allow_unsigned=True for development.")
                log.warning(
                    "Channel %s accepts unsigned webhooks "
                    "(allow_unsigned=True); development only.", name)
        if storage is None:
            if not database_url:
                raise ValueError(
                    "pass database_url for the bundled storage, "
                    "or storage= with your own Storage implementation")
            storage = PostgresStorage(database_url, pool_size=pool_size,
                                      max_overflow=max_overflow)
        self.storage = storage
        self.media_root = Path(media_root)
        self.media = LocalMediaStore(media_root)
        options = dict(celery_options or {})
        self._broker_url = broker_url
        self._queue_name = options.get("queue_name", "chatbridge")
        lock, self.metrics_service, rate_limiter = \
            self._build_redis_services(backend_url, options)
        self.max_webhook_bytes = max_webhook_bytes
        debouncer = None
        if debounce_seconds > 0:
            if not backend_url.startswith(("redis://", "rediss://")):
                raise ValueError(
                    "debounce_seconds needs a Redis backend_url")
            from .services.debounce import RedisDebouncer

            debouncer = RedisDebouncer(backend_url, debounce_seconds,
                                       debounce_max_seconds)
        self.handler = MessageHandler(
            channels, self.storage, media_store=self.media, lock=lock,
            metrics=self.metrics_service, download_inline=False,
            debouncer=debouncer,
            schedule_flush=lambda channel, external_id, generation,
            delay: self.celery.chatbridge_flush_debounce.apply_async(
                args=[channel, external_id, generation],
                countdown=delay),
            schedule_event=lambda event_id:
            self.celery.chatbridge_deliver_event.delay(event_id))
        self.celery = make_celery(broker_url, backend_url,
                                  media_root=str(media_root),
                                  media_retention_days=media_retention_days,
                                  database_url=database_url,
                                  storage=self.storage,
                                  handler=self.handler,
                                  metrics=self.metrics_service,
                                  rate_limiter=rate_limiter,
                                  channel_configs=channel_configs,
                                  **options)

    @staticmethod
    def _build_redis_services(backend_url: str, options: dict):
        """Build the Redis-backed lock, metrics, and rate limiter.

        Knobs ride in celery_options: lock_url (defaults to the
        backend URL), lock_expire, lock_blocking_timeout. Without a
        Redis URL each service is a no-op and the package still works,
        minus cross-worker locking, counters, and rate limiting."""
        from .services.locking import NullCustomerLock, RedisCustomerLock
        from .services.metrics import NullMetrics, RedisMetrics
        from .services.ratelimit import NullRateLimiter, RedisRateLimiter
        redis_url = options.pop("lock_url", backend_url)
        expire = options.pop("lock_expire", 60)
        blocking = options.pop("lock_blocking_timeout", 15)
        if redis_url.startswith(("redis://", "rediss://")):
            return (RedisCustomerLock(redis_url, expire=expire,
                                      blocking_timeout=blocking),
                    RedisMetrics(redis_url),
                    RedisRateLimiter(redis_url))
        return NullCustomerLock(), NullMetrics(), NullRateLimiter()

    # --- Operations ------------------------------------------------

    def _queue_depths(self) -> dict[str, int | None]:
        """Messages waiting in each queue, None when unreachable."""
        names = [f"{self._queue_name}.incoming",
                 f"{self._queue_name}.outgoing",
                 f"{self._queue_name}.hooks",
                 f"{self._queue_name}.dead"]
        depths: dict[str, int | None] = {}
        try:
            from kombu import Connection
            with Connection(self._broker_url) as conn:
                channel = conn.default_channel
                for name in names:
                    try:
                        _, depth, _ = channel.queue_declare(
                            queue=name, passive=True)
                        depths[name] = depth
                    except Exception:
                        depths[name] = 0
        except Exception:
            depths = {name: None for name in names}
        return depths

    def metrics(self) -> dict:
        """Operational counters plus current queue depths."""
        return {"counters": self.metrics_service.snapshot(),
                "latency": self.metrics_service.percentiles(),
                "queues": self._queue_depths()}

    def health(self) -> dict:
        """Liveness of database, Redis, broker queues, and workers."""
        ping = getattr(self.storage, "ping", None)
        workers = None
        try:
            replies = self.celery.control.inspect(timeout=1).ping()
            workers = len(replies or {})
        except Exception:
            workers = None
        version = getattr(self.storage, "schema_version", None)
        return {
            "database": ping() if ping else None,
            "schema_version": version() if version else None,
            "redis": self.metrics_service.ping(),
            "queues": self._queue_depths(),
            "workers": workers,
        }

    def replay_dead_letter(self, limit: int = 100) -> int:
        """Requeue dead-lettered tasks after the cause is fixed.

        Reads up to limit payloads from the dead queue and sends
        each task again with its original arguments. Returns how
        many were replayed."""
        from kombu import Connection, Queue

        state = self.celery._chatbridge_state
        if not state.dead_queue:
            return 0
        replayed = 0
        with Connection(state.broker_url) as conn:
            queue = Queue(state.dead_queue, durable=True)
            with conn.SimpleQueue(queue) as simple:
                for _ in range(limit):
                    try:
                        message = simple.get(block=False)
                    except Exception:
                        break
                    payload = message.payload
                    self.celery.send_task(
                        payload["task"], args=payload.get("args") or [],
                        kwargs=payload.get("kwargs") or {})
                    message.ack()
                    replayed += 1
        return replayed

    def run_flower(self, port: int = 5555,
                   address: str = "127.0.0.1") -> None:
        """Start the Flower monitoring UI (blocking, own process).

        Uses the flower_username/flower_password from setup as
        HTTP basic auth. Requires the flower extra installed."""
        from .services.flower import run_flower
        run_flower(self.celery, self._flower_username,
                   self._flower_password, port=port, address=address)

    # --- Read API ------------------------------------------------

    def list_conversations(self, limit: int = 50, offset: int = 0):
        """Customer threads, newest activity first, one page at a time."""
        return self.storage.list_conversations(limit, offset)

    def list_messages(self, conversation_id: int, limit: int = 50,
                      before_id: int | None = None):
        """The newest page of a thread, oldest first within the page.

        Pass the oldest id of the current page as before_id to load
        the page before it."""
        return self.storage.list_messages(conversation_id, limit,
                                          before_id)

    def get_customer(self, conversation_id: int):
        """The customer behind a conversation id, or None."""
        return self.storage.get_customer(conversation_id)

    # --- Receiving -----------------------------------------------

    def on_message(self, hook: MessageHook) -> MessageHook:
        """Register a callback for each newly stored incoming message."""
        return self.handler.on_message(hook)

    def on_reaction(self, hook):
        """Register a callback for each incoming reaction."""
        return self.handler.on_reaction(hook)

    def on_messages(self, hook):
        """Register a callback for a debounced batch of messages.

        With debounce_seconds set, the hook receives
        (customer, messages) once the customer has been quiet for
        that window, so an agent answers the whole burst at once."""
        return self.handler.on_messages(hook)

    def handle_webhook(self, channel_name: str, payload: dict,
                       body: bytes = b"", signature: str | None = None) -> bool:
        """Verify one channel webhook and queue it for processing.

        Returns False when the signature is bad. Events that can
        never become messages are accepted and dropped before
        queueing; the rest go on the incoming queue and the worker
        parses, deduplicates, stores, and announces them."""
        if not self.handler.verify_webhook(channel_name, body, signature):
            return False
        if not self.handler.is_relevant(channel_name, payload):
            return True
        self.celery.chatbridge_process_webhook.delay(channel_name, payload)
        return True

    # --- Sending -------------------------------------------------

    def _store_outgoing(self, customer: Customer, message_type,
                        text: str | None = None,
                        media: Media | None = None,
                        idempotency_key: str | None = None,
                        ) -> tuple[str, bool]:
        """Store an outgoing message as pending.

        Returns (external_id, created). The row exists before the
        send is queued, so the worker can claim it atomically and
        a redelivered task cannot send twice. With an
        idempotency_key, a repeated call for the same customer
        returns the first message with created=False, so the
        caller queues nothing new."""
        import hashlib
        import uuid
        if idempotency_key:
            digest = hashlib.sha256(
                f"{customer.channel.value}:{customer.external_id}:"
                f"{idempotency_key}".encode()).hexdigest()[:32]
            external_id = f"out-{digest}"
        else:
            external_id = f"out-{uuid.uuid4()}"
        created = self.storage.save_message(Message(
            channel=customer.channel, external_id=external_id,
            customer=customer, direction=Direction.OUTGOING,
            type=message_type, text=text, media=media))
        return external_id, created

    def send_text(self, customer: Customer, text: str,
                  idempotency_key: str | None = None):
        """Store the outgoing message, then queue the send.

        Returns the Celery AsyncResult, or None when
        idempotency_key repeats an earlier send."""
        external_id, created = self._store_outgoing(
            customer, MessageType.TEXT, text=text,
            idempotency_key=idempotency_key)
        if not created:
            return None
        name = customer.channel.value
        return self.celery.chatbridge_send_text.delay(
            name, customer_payload(customer), text,
            external_id)

    def send_media(self, customer: Customer, file_path: str | Path,
                   caption: str | None = None,
                   idempotency_key: str | None = None):
        """Store the outgoing media message, then queue the send.

        Returns None when idempotency_key repeats an earlier send."""
        import mimetypes
        mime, _ = mimetypes.guess_type(str(file_path))
        media = Media(type=MessageType.DOCUMENT, mime_type=mime,
                      filename=Path(file_path).name,
                      local_path=str(file_path))
        external_id, created = self._store_outgoing(
            customer, MessageType.DOCUMENT, text=caption, media=media,
            idempotency_key=idempotency_key)
        if not created:
            return None
        name = customer.channel.value
        return self.celery.chatbridge_send_media.delay(
            name, customer_payload(customer),
            str(file_path), caption, external_id)

    def send_sticker(self, customer: Customer,
                     file_path: str | Path | None = None,
                     sticker_id: str | None = None,
                     idempotency_key: str | None = None):
        """Store the outgoing sticker, then queue the send.

        WhatsApp: pass a WebP file_path. Messenger: pass a
        sticker_id from Meta's free sticker packs. Returns None
        when idempotency_key repeats an earlier send."""
        import mimetypes
        media = None
        if file_path is not None:
            media = Media(
                type=MessageType.STICKER,
                mime_type=mimetypes.guess_type(str(file_path))[0],
                filename=Path(file_path).name,
                local_path=str(file_path))
        external_id, created = self._store_outgoing(
            customer, MessageType.STICKER, media=media,
            text=f"sticker:{sticker_id}" if sticker_id else None,
            idempotency_key=idempotency_key)
        if not created:
            return None
        name = customer.channel.value
        return self.celery.chatbridge_send_sticker.delay(
            name, customer_payload(customer),
            str(file_path) if file_path else None, sticker_id,
            external_id)

    def send_reaction(self, customer: Customer,
                      message_external_id: str,
                      emoji: str | None):
        """Queue an emoji reaction on one message; None removes it.

        message_external_id is the channel id of the target
        message (StoredMessage.message.external_id)."""
        name = customer.channel.value
        return self.celery.chatbridge_send_reaction.delay(
            name, customer_payload(customer),
            message_external_id, emoji)

    def send_voice(self, customer: Customer, file_data: bytes,
                   filename: str, mime_type: str | None = None,
                   idempotency_key: str | None = None):
        """Store a browser recording and queue its send.

        Conversion for the channel (WhatsApp OGG/Opus, Messenger
        MP3, FFmpeg required) runs in the worker, so this returns
        immediately with the Celery AsyncResult."""
        import mimetypes
        import uuid
        outgoing = self.media_root / "outgoing"
        outgoing.mkdir(parents=True, exist_ok=True)
        path = outgoing / f"{uuid.uuid4()}-{Path(filename).name}"
        path.write_bytes(file_data)
        media = Media(type=MessageType.AUDIO,
                      mime_type=mime_type or mimetypes.guess_type(
                          filename)[0],
                      filename=Path(filename).name,
                      local_path=str(path))
        external_id, created = self._store_outgoing(
            customer, MessageType.AUDIO, media=media,
            idempotency_key=idempotency_key)
        if not created:
            path.unlink(missing_ok=True)
            return None
        name = customer.channel.value
        return self.celery.chatbridge_send_voice.delay(
            name, customer_payload(customer),
            str(path), Path(filename).name, mime_type, external_id)
