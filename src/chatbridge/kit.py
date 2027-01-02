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
        kit.send_text(message.customer, "تمام، وصلت رسالتك")
"""
from __future__ import annotations

from pathlib import Path

from .core.handler import MessageHandler, MessageHook
from .core.interfaces import ChannelAdapter, Storage
from .core.contracts import Customer, Media, Message
from .core.enums import Direction, MessageType
from .storage.local_media import LocalMediaStore
from .storage.postgres import PostgresStorage
from .tasks.celery_tasks import customer_payload, make_celery
from .services.voice import create_voice_attachment


class ChatBridge:
    """The configured entry point for receiving and sending messages."""
    def __init__(self, channels: dict[str, ChannelAdapter],
                 channel_configs: dict[str, dict],
                 database_url: str | None = None,
                 broker_url: str = "", backend_url: str = "",
                 media_root: str | Path = "media",
                 media_retention_days: int = 30,
                 celery_options: dict | None = None,
                 storage: Storage | None = None) -> None:
        """storage: bring your own database by implementing the
        Storage protocol; omit it and the bundled PostgreSQL storage
        is built from database_url. celery_options overrides any
        make_celery knob: max_retries, retry_delay, acks_late,
        reject_on_worker_lost, prefetch_multiplier, soft_time_limit,
        time_limit, result_expires, max_tasks_per_child, queue_name."""
        self.channels = channels
        self._configs = channel_configs
        if storage is None:
            if not database_url:
                raise ValueError(
                    "pass database_url for the bundled storage, "
                    "or storage= with your own Storage implementation")
            storage = PostgresStorage(database_url)
        self.storage = storage
        self.media_root = Path(media_root)
        self.media = LocalMediaStore(media_root)
        self.handler = MessageHandler(channels, self.storage,
                                      media_store=self.media)
        self.celery = make_celery(broker_url, backend_url,
                                  media_root=str(media_root),
                                  media_retention_days=media_retention_days,
                                  database_url=database_url,
                                  storage=self.storage,
                                  **(celery_options or {}))

    # --- Read API ------------------------------------------------

    def list_conversations(self):
        """Every customer thread, newest activity first."""
        return self.storage.list_conversations()

    def list_messages(self, conversation_id: int):
        """One thread's messages, oldest first."""
        return self.storage.list_messages(conversation_id)

    def get_customer(self, conversation_id: int):
        """The customer behind a conversation id, or None."""
        return self.storage.get_customer(conversation_id)

    def on_message(self, hook: MessageHook) -> MessageHook:
        """Register a callback for each newly stored incoming message."""
        return self.handler.on_message(hook)

    def handle_webhook(self, channel_name: str, payload: dict,
                       body: bytes = b"", signature: str | None = None):
        """Process one channel webhook and return the stored messages."""
        return self.handler.handle_webhook(channel_name, payload, body,
                                           signature)

    def send_text(self, customer: Customer, text: str):
        """Store the outgoing message, then queue the send.

        Returns the Celery AsyncResult."""
        import uuid
        external_id = f"out-{uuid.uuid4()}"
        self.storage.save_message(Message(
            channel=customer.channel, external_id=external_id,
            customer=customer, direction=Direction.OUTGOING,
            type=MessageType.TEXT, text=text))
        name = customer.channel.value
        return self.celery.chatbridge_send_text.delay(
            name, self._configs[name], customer_payload(customer), text,
            external_id)

    def send_media(self, customer: Customer, file_path: str | Path,
                   caption: str | None = None):
        """Store the outgoing media message, then queue the send."""
        import mimetypes
        import uuid
        mime, _ = mimetypes.guess_type(str(file_path))
        external_id = f"out-{uuid.uuid4()}"
        self.storage.save_message(Message(
            channel=customer.channel, external_id=external_id,
            customer=customer, direction=Direction.OUTGOING,
            type=MessageType.DOCUMENT, text=caption,
            media=Media(type=MessageType.DOCUMENT, mime_type=mime,
                        filename=Path(file_path).name,
                        local_path=str(file_path))))
        name = customer.channel.value
        return self.celery.chatbridge_send_media.delay(
            name, self._configs[name], customer_payload(customer),
            str(file_path), caption, external_id)

    def send_voice(self, customer: Customer, file_data: bytes,
                   filename: str, mime_type: str | None = None):
        """Convert a browser recording for the channel, store it as an
        outgoing audio message, then queue the send.

        WhatsApp gets OGG/Opus, Messenger gets MP3. Requires FFmpeg.
        Returns the Celery AsyncResult."""
        import uuid
        attachment = create_voice_attachment(
            file_data, filename, mime_type, customer.channel)
        outgoing = self.media_root / "outgoing"
        outgoing.mkdir(parents=True, exist_ok=True)
        path = outgoing / f"{uuid.uuid4()}-{attachment.filename}"
        path.write_bytes(attachment.content)
        external_id = f"out-{uuid.uuid4()}"
        self.storage.save_message(Message(
            channel=customer.channel, external_id=external_id,
            customer=customer, direction=Direction.OUTGOING,
            type=MessageType.AUDIO,
            media=Media(type=MessageType.AUDIO,
                        mime_type=attachment.mime_type,
                        filename=attachment.filename,
                        local_path=str(path))))
        name = customer.channel.value
        return self.celery.chatbridge_send_media.delay(
            name, self._configs[name], customer_payload(customer),
            str(path), None, external_id)
