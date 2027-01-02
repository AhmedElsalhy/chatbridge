# chatbridge

Reusable multi-channel messaging for Python projects: **WhatsApp (WAHA)**
and **Facebook Messenger (Meta Graph API)** behind one clean interface,
with **PostgreSQL** storage and a **Celery** task queue
(**RabbitMQ** broker, **Redis** backend).

Build a chat feature once; every project after that only supplies its
channel credentials and its own logic. Extracted from a live-tested
omnichannel inbox and verified end to end against real WhatsApp and
Messenger traffic: incoming and outgoing text, photos, files, and voice
notes on both channels.

## Design

- **Framework-agnostic core.** Data contracts, one adapter interface, and
  a single shared pipeline: verify signature → parse → dedupe → store →
  project hook. The core knows nothing about Flask, FastAPI, or SQL.
- **SOLID, no duplication.** Adding a channel means implementing
  `ChannelAdapter`; the handler, storage, and tasks never change.
- **Bundled storage, replaceable.** Customers and messages live in
  `chatbridge_customers` / `chatbridge_messages` inside the project
  database, created automatically. Media files (incoming and outgoing)
  are stored locally; Celery Beat checks daily at 03:00 and deletes
  files older than `media_retention_days` (default 30). Messages and
  customer rows are never deleted.
- **At-least-once sending.** Outgoing messages are stored first, then
  queued through Celery with retries. The outgoing row's `status`
  (`pending -> sending -> sent/failed`) is claimed atomically before
  sending, so a redelivered task cannot send twice.
- **Voice notes included.** Browser recordings are converted per
  channel: WhatsApp gets OGG/Opus, Messenger gets MP3 (FFmpeg on PATH).

```
src/chatbridge/
├── core/          # contracts, enums, interfaces, shared handler
├── channels/      # whatsapp.py (WAHA), messenger.py (Meta)
├── storage/       # schemas/ (one file per table), *_model.py logic,
│                  # postgres.py coordinator, local_media.py
├── tasks/         # celery_tasks.py (send queue + media cleanup)
├── integrations/  # flask.py, fastapi.py webhook mounts
├── voice.py       # voice-note conversion
└── kit.py         # ChatBridge facade
```

## Install

```bash
pip install "chatbridge[celery,postgres,flask] @ git+https://github.com/AhmedElsalhy/chatbridge"
# or [fastapi] instead of [flask]
```

Updating an existing install needs a force reinstall while the version
stays 0.1.0:

```bash
pip install --force-reinstall --no-deps "chatbridge @ git+https://github.com/AhmedElsalhy/chatbridge"
```

## Usage

```python
from chatbridge import ChatBridge, WhatsAppWAHA, MessengerMeta

whatsapp_config = {"base_url": "http://localhost:3000",
                   "session": "your-session-name", "api_key": "...",
                   "webhook_secret": "..."}
messenger_config = {"page_id": "...", "page_token": "...",
                    "app_secret": "...", "verify_token": "..."}

chatbridge = ChatBridge(
    channels={"whatsapp": WhatsAppWAHA(**whatsapp_config),
              "messenger": MessengerMeta(**messenger_config)},
    channel_configs={"whatsapp": whatsapp_config,
                     "messenger": messenger_config},
    database_url="postgresql://user:pass@localhost:5432/app",
    broker_url="amqp://guest:guest@localhost//",
    backend_url="redis://localhost:6379/0",
    media_root="media",
)

@chatbridge.on_message
def handle(message):
    # Your project logic: auto-reply, classification, CRM sync...
    chatbridge.send_text(message.customer, "تمام، وصلت رسالتك")
```

Mount the webhooks (one line each):

```python
# Flask
from chatbridge.integrations.flask import chatbridge_blueprint
app.register_blueprint(chatbridge_blueprint(chatbridge), url_prefix="/webhooks")

# FastAPI
from chatbridge.integrations.fastapi import chatbridge_router
app.include_router(chatbridge_router(chatbridge), prefix="/webhooks")
```

Run the worker and scheduler:

```bash
celery -A your_module:celery_app worker
celery -A your_module:celery_app beat
```

Point WAHA's webhook at `/webhooks/whatsapp` (event: `message.any`) and
Meta's at `/webhooks/messenger`.

Sending:

```python
chatbridge.send_text(customer, "hello")
chatbridge.send_media(customer, "path/to/file.pdf", caption="...")
chatbridge.send_voice(customer, recording_bytes, "voice.webm", "audio/webm")
```

Reading an inbox (no raw SQL in your routes):

```python
for conversation in chatbridge.list_conversations():
    print(conversation.id, conversation.customer.name,
          conversation.last_message, conversation.last_message_at)

for stored in chatbridge.list_messages(conversation_id):
    print(stored.message.direction, stored.message.text, stored.status)

customer = chatbridge.get_customer(conversation_id)
```

Bring your own database: implement the `Storage` protocol
(`save_message`, `message_exists`, `list_conversations`,
`list_messages`, `get_customer`, `claim_outgoing`, `set_status`) and
pass it as `ChatBridge(..., storage=MyStorage())` instead of
`database_url`. The worker uses the same object for the outgoing
status claim, so idempotent sending keeps working.
A complete working example (SQLite) is in
`examples/custom_storage_sqlite.py`.

## Celery tuning

Defaults follow production guidance: `acks_late` and
`reject_on_worker_lost` on, prefetch 1, soft/hard time limits
120s/180s, 3 retries every 30s, results kept 24h, worker children
recycled every 1000 tasks. Override any knob per project:

```python
chatbridge = ChatBridge(..., celery_options={"max_retries": 5,
                                             "prefetch_multiplier": 4})
```

Available options: `max_retries`, `retry_delay`, `acks_late`,
`reject_on_worker_lost`, `prefetch_multiplier`, `soft_time_limit`,
`time_limit`, `result_expires`, `max_tasks_per_child`, `queue_name` (default `chatbridge`).

## Notes from live testing

- WhatsApp chats may arrive with `@lid` ids; chatbridge resolves them to
  phone numbers via WAHA's LIDs API when the number is known to the
  account, and backfills name/phone on the customer row when learned.
- WhatsApp sender names arrive in `notifyName` or `pushName`; both are
  read, incoming messages only.
- WAHA signs webhooks with HMAC-SHA512 in the `X-Webhook-Hmac` header;
  the raw body is read before JSON parsing so signatures verify.
- Messenger profile names are gated behind Advanced Access for ordinary
  customers; chatbridge falls back to the conversation participant name.
- Meta tokens travel in the `Authorization` header, never in URLs.

## Tests

```bash
python -m pytest tests/
```

28 tests cover the handler pipeline, both channel adapters, storage,
voice conversion, and Celery defaults/idempotent claiming.

## License

MIT
