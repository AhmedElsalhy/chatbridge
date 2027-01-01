# chatbridge

Reusable multi-channel messaging for Python projects: **WhatsApp (WAHA)**
and **Facebook Messenger (Meta Graph API)** behind one clean interface,
with **PostgreSQL** storage and a **Celery** task queue
(**RabbitMQ** broker, **Redis** backend).

Build a chat feature once; every project after that only supplies its
channel credentials and its own logic.

## Design

- **Framework-agnostic core.** Domain models, one adapter interface, and
  a single shared pipeline: verify signature → parse → dedupe → store →
  project hook. The core knows nothing about Flask, FastAPI, or SQL.
- **SOLID, no duplication.** Adding a channel means implementing
  `ChannelAdapter`; the handler, storage, and tasks never change.
- **Dependency injection.** Storage, media store, and queue are supplied
  from outside; bundled defaults (PostgreSQL + local media) can be
  replaced without touching the package.
- **Queued sending.** Outgoing messages go through Celery with retries.
  Media files are stored locally and cleaned up periodically by
  Celery Beat (default retention: 30 days).

## Install

```bash
pip install "chatbridge[celery,postgres,flask] @ git+https://github.com/AhmedElsalhy/chatbridge"
# or [fastapi] instead of [flask]
```

## Usage

```python
from chatbridge import ChatBridge, WhatsAppWAHA, MessengerMeta

whatsapp_config = {"base_url": "http://localhost:3000",
                   "session": "your-session-name", "api_key": "...",
                   "webhook_secret": "..."}
messenger_config = {"page_id": "...", "page_token": "...",
                    "app_secret": "...", "verify_token": "..."}

kit = ChatBridge(
    channels={"whatsapp": WhatsAppWAHA(**whatsapp_config),
              "messenger": MessengerMeta(**messenger_config)},
    channel_configs={"whatsapp": whatsapp_config,
                     "messenger": messenger_config},
    database_url="postgresql://user:pass@localhost/mydb",
    broker_url="amqp://guest:guest@localhost//",
    backend_url="redis://localhost:6379/0",
    media_root="media",
)

@kit.on_message
def handle(message):
    # Your project logic: auto-reply, classification, CRM sync...
    kit.send_text(message.customer, "تمام، وصلت رسالتك")
```

Mount the webhooks (one line each):

```python
# Flask
from chatbridge.integrations.flask import chatbridge_blueprint
app.register_blueprint(chatbridge_blueprint(kit), url_prefix="/webhooks")

# FastAPI
from chatbridge.integrations.fastapi import chatbridge_router
app.include_router(chatbridge_router(kit), prefix="/webhooks")
```

Run the worker and scheduler:

```bash
celery -A your_module:kit.celery worker
celery -A your_module:kit.celery beat
```

Point WAHA's webhook at `/webhooks/whatsapp` (event: `message.any`) and
Meta's at `/webhooks/messenger`.

Sending:

```python
kit.send_text(customer, "hello")
kit.send_media(customer, "path/to/file.pdf", caption="...")
kit.send_voice(customer, recording_bytes, "voice.webm", "audio/webm")
```

`send_voice` converts browser recordings per channel (WhatsApp gets
OGG/Opus, Messenger gets MP3) and needs FFmpeg on PATH.

## Celery tuning

Delivery is at-least-once by default (`acks_late`,
`reject_on_worker_lost`, prefetch 1, soft/hard time limits 120s/180s,
3 retries every 30s). A redelivered task cannot send twice: the
outgoing row's `status` (`pending -> sending -> sent/failed`) is
claimed atomically before sending. Override any knob per project:

```python
kit = ChatBridge(..., celery_options={"max_retries": 5,
                                      "prefetch_multiplier": 4})
```

## Notes from live testing

- WhatsApp chats may arrive with `@lid` ids; chatbridge resolves them to
  phone numbers via WAHA's LIDs API when the number is known to the
  account, and backfills name/phone on the customer row when learned.
- Messenger profile names are gated behind Advanced Access for ordinary
  customers; chatbridge falls back to the conversation participant name.
- Meta tokens travel in the `Authorization` header, never in URLs.

## Tests

```bash
python -m pytest tests/
```

## License

MIT
