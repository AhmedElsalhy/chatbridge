# Getting started

## Install

=== "Flask"

    ```bash
    pip install "chatbridge-kit[flask]"
    ```

=== "FastAPI"

    ```bash
    pip install "chatbridge-kit[fastapi]"
    ```

Add the `flower` extra for the monitoring UI:
`pip install "chatbridge-kit[flask,flower]"`.

Celery, Redis, SQLAlchemy, and psycopg2 are core dependencies — a chat
project always needs them. Only the web framework (and Flower) are
extras. You also need RabbitMQ, Redis, PostgreSQL, a WAHA instance for
WhatsApp, and a Meta app + Page for Messenger. FFmpeg on PATH enables
voice-note conversion.

## Configure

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
    # Optional Flower monitoring UI credentials:
    # flower_username="admin", flower_password="...",
)

@chatbridge.on_message
def handle(message):
    # Your project logic: auto-reply, classification, CRM sync...
    chatbridge.send_text(message.customer, "Got it, thanks!")
```

`channel_configs` carries the same kwargs so worker processes can
rebuild the adapters.

## Mount the webhooks

=== "Flask"

    ```python
    from chatbridge.integrations.flask import chatbridge_blueprint
    app.register_blueprint(chatbridge_blueprint(chatbridge),
                           url_prefix="/webhooks")
    ```

=== "FastAPI"

    ```python
    from chatbridge.integrations.fastapi import chatbridge_router
    app.include_router(chatbridge_router(chatbridge), prefix="/webhooks")
    ```

Point WAHA's webhook at `/webhooks/whatsapp` (event: `message.any`
only) and Meta's at `/webhooks/messenger`.

## Run the processes

```bash
celery -A your_module:celery_app worker
celery -A your_module:celery_app beat
```

The worker consumes both queues; add `-Q chatbridge.incoming` or
`-Q chatbridge.outgoing` to split them across worker processes. Beat
runs media cleanup and stuck-send recovery.

## Send and read

```python
chatbridge.send_text(customer, "hello")
chatbridge.send_media(customer, "path/to/file.pdf", caption="...")
chatbridge.send_voice(customer, recording_bytes, "voice.webm",
                      "audio/webm")

for conversation in chatbridge.list_conversations():
    print(conversation.id, conversation.customer.name,
          conversation.last_message)

for stored in chatbridge.list_messages(conversation_id):
    print(stored.message.direction, stored.message.text, stored.status)

customer = chatbridge.get_customer(conversation_id)
```

Reads are paginated: `list_conversations(limit=50, offset=0)` and
`list_messages(conversation_id, limit=50, before_id=None)`, where
`before_id` is the oldest message id of the current page.
