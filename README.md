# chatbridge

Reusable multi-channel messaging for Python projects: **WhatsApp (WAHA)**
and **Facebook Messenger (Meta Graph API)** behind one clean interface,
with **PostgreSQL** storage and a **Celery** task queue
(**RabbitMQ** broker, **Redis** backend).

Build a chat feature once; every project after that only supplies its
channel credentials and its own logic. Verified end to end against
real WhatsApp and Messenger traffic: incoming and outgoing text,
photos, files, and voice notes on both channels.

📚 **Documentation:** https://ahmedelsalhy.github.io/chatbridge/
📦 **PyPI:** https://pypi.org/project/chatbridge-kit/

[![PyPI version](https://img.shields.io/pypi/v/chatbridge-kit.svg)](https://pypi.org/project/chatbridge-kit/)
[![Python versions](https://img.shields.io/pypi/pyversions/chatbridge-kit.svg)](https://pypi.org/project/chatbridge-kit/)

## Design

- **Framework-agnostic core.** Data contracts, one adapter interface, and
  a single shared pipeline: verify signature → queue → parse → dedupe →
  store → project hook. The core knows nothing about Flask, FastAPI, or SQL.
- **Ack first, work in the queue.** A webhook only verifies its signature
  and queues the payload on `chatbridge.incoming`, answering 200 at once;
  the worker parses, downloads media, stores, and runs project hooks.
  Outgoing sends and media cleanup run on `chatbridge.outgoing`, so a
  burst in one direction never blocks the other. One worker consumes
  both queues; run separate workers per queue to scale them apart.
  A per-customer Redis lock serializes storing and announcing one
  customer's messages across workers, so parallel workers cannot
  create duplicate customers or announce out of order; the
  `(channel, external_id)` unique constraint deduplicates redelivered
  webhooks.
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
- **Irrelevant events dropped early.** Each channel checks an event
  before queueing, so group/status traffic and Messenger echoes never
  occupy the incoming queue or a worker.
- **Voice notes included.** Browser recordings are converted per
  channel: WhatsApp gets OGG/Opus, Messenger gets MP3 (FFmpeg on PATH).

```
src/chatbridge/
├── core/          # contracts, enums, interfaces, shared handler
├── channels/      # whatsapp.py (WAHA), messenger.py (Meta)
├── storage/       # schemas/ (one file per table), *_model.py logic,
│                  # postgres.py coordinator, local_media.py
├── tasks/         # celery_tasks.py (incoming/outgoing queues + cleanup)
├── integrations/  # flask.py, fastapi.py webhook mounts
├── services/      # voice.py (conversion), locking.py (customer lock)
└── kit.py         # ChatBridge facade
```

![chatbridge code architecture](docs/architecture.png)

## Install

```bash
pip install "chatbridge-kit[flask]"
# or [fastapi] instead of [flask]
# add [flower] for the monitoring UI: "chatbridge-kit[flask,flower]"
```

See [CHANGELOG.md](CHANGELOG.md) for what changed in each version.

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
    # Optional Flower monitoring UI credentials:
    # flower_username="admin", flower_password="...",
)

@chatbridge.on_message
def handle(message):
    # Your project logic: auto-reply, classification, CRM sync...
    chatbridge.send_text(message.customer, "Got it, thanks!")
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

Run the worker and scheduler (the worker consumes both queues;
add `-Q chatbridge.incoming` or `-Q chatbridge.outgoing` to split them
across worker processes):

```bash
celery -A your_module:celery_app worker
celery -A your_module:celery_app beat
```

Point WAHA's webhook at `/webhooks/whatsapp` (event: `message.any`) and
Meta's at `/webhooks/messenger`.

Monitoring (optional, needs the `flower` extra and the credentials
above), as its own process:

```python
# run_flower.py
from your_module import chatbridge

if __name__ == "__main__":
    chatbridge.run_flower()          # http://127.0.0.1:5555
    # chatbridge.run_flower(port=5556, address="0.0.0.0")
```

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

Reads are paginated: `list_conversations(limit=50, offset=0)` and
`list_messages(conversation_id, limit=50, before_id=None)`, where
`before_id` is the oldest message id of the current page.

Bring your own database: implement the `Storage` protocol
(`save_message`, `message_exists`, `list_conversations`,
`list_messages`, `get_customer`, `claim_outgoing`, `set_status`,
`list_stuck_outgoing`, `reset_stuck_outgoing`) and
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
`time_limit`, `result_expires`, `max_tasks_per_child`, `queue_name` (default `chatbridge`, giving the queues
`chatbridge.incoming` and `chatbridge.outgoing`), and the customer-lock
knobs `lock_url` (default: the Redis backend URL), `lock_expire`
(default 60s), `lock_blocking_timeout` (default 15s), plus
`rate_limits`, `dead_letter`, and `stuck_after` (see Operations).

## Operations

- **Dead letters.** A task that exhausts its retries is published to
  the `chatbridge.dead` queue with its payload, error, and failure
  time, for inspection and manual replay (`dead_letter=False` in
  `celery_options` turns this off).
- **Send rate limits.** Per channel, shared across workers through a
  Redis token bucket: `celery_options={"rate_limits":
  {"whatsapp": "10/s", "messenger": "25/s"}}`. Unset means unlimited.
- **Stuck-send recovery.** Beat requeues outgoing messages stuck in
  `sending` for over `stuck_after` seconds (default 300, `0` turns
  it off), covering a worker that died after claiming a row. If the
  original send did reach the customer, the requeue duplicates it;
  that is the loss-versus-duplication trade-off the knob controls.
- **Flower UI.** Install the `flower` extra, pass
  `flower_username`/`flower_password` in the ChatBridge setup, and
  run `chatbridge.run_flower()` as its own process (default
  `127.0.0.1:5555`, HTTP basic auth with those credentials).
- **Metrics and health.** `chatbridge.metrics()` returns Redis
  counters (stored, duplicate, sent, failed, dead-lettered,
  recovered) plus queue depths; `chatbridge.health()` reports
  database, Redis, queue depths, and live worker count.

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

## Required webhook subscriptions

Subscribe only to what the package reads; everything else is
noise your server has to absorb:

- **WAHA session webhook:** `message.any` and `message.reaction`.
- **Meta app webhook fields:** `messages` and
  `message_reactions`. Fields such as `message_deliveries`,
  `message_reads`, `message_echoes`, `messaging_postbacks`, and
  `feed` are not read by chatbridge.

## Reactions

Reactions are stored per actor (`customer` / `me`) in
`chatbridge_reactions` and come back on
`StoredMessage.reactions` from the read API. Send one with
`chatbridge.send_reaction(customer, message_external_id, "❤️")`;
pass `None` to remove it. Register `@chatbridge.on_reaction` for
incoming reactions.

Setup: subscribe the WAHA session webhook to `message.reaction`
as well as `message.any`, and subscribe the Meta app to the
`message_reactions` field.


## Stickers

Incoming stickers are stored with type `sticker` on both channels
(WhatsApp WebP file downloaded like other media; Messenger sticker
attachment). Sending differs by channel:

```python
# WhatsApp: a WebP file (WAHA does not convert formats)
chatbridge.send_sticker(customer, file_path="sticker.webp")

# Messenger: a sticker_id from Meta's free sticker packs
# (Pages cannot send custom sticker files)
chatbridge.send_sticker(customer, sticker_id="369239263222822")
```


## Debounced batches for agents

Customers often send several short messages in a row. Set
`debounce_seconds` and register `on_messages` to receive the whole
burst once the customer has been quiet for that window
(`debounce_max_seconds`, default 30, caps the total wait):

```python
chatbridge = ChatBridge(..., debounce_seconds=7)

@chatbridge.on_messages
def answer(customer, messages):
    text = "\n".join(m.text for m in messages if m.text)
    reply = agent.run(text)
    chatbridge.send_text(customer, reply)
```

Buffering is per customer in Redis, so the backend URL must be
Redis. `on_message` still fires per message as before.

> **Note:** the 7 seconds is just an example value for
> `debounce_seconds` — set any quiet window you like. The result
> handed to `on_messages` is a **list of `Message` objects** in
> arrival order, together with the `customer` they belong to.


## Reliable hook delivery (outbox)

Incoming messages and an outbox event are written in one
transaction. Hooks run from a `chatbridge.deliver_event` task and
the event is marked delivered only after they succeed, so a worker
crash can delay a hook but never lose it. Beat requeues stale
pending events every 5 minutes. Delivery is at-least-once: make
hooks tolerate a rare repeat.

## Idempotency keys

Every send method accepts `idempotency_key`. Repeating a call
with the same key for the same customer queues nothing new and
returns `None`, so a retried request in your project cannot send
the message twice:

```python
chatbridge.send_text(customer, "Your order shipped",
                     idempotency_key=f"order-{order.id}-shipped")
```

## Tests

```bash
python -m pytest tests/
```

39 tests cover the handler pipeline, both channel adapters, storage,
voice conversion, Celery defaults/idempotent claiming, the queued
incoming webhook path with its two queues, and the production
hardening (pagination, dead letters, rate limits, metrics/health,
stuck-send recovery).

## License

MIT

## Load test

`examples/load_test.py` queues 1000 synthetic webhooks against a
throwaway database and counts stored, lost, and duplicated
messages. It uses its own queue name (`chatbridge-load`) so it
never competes with a production worker, and its worker needs a
unique name (`-n load@%h`) when another worker runs on the same
machine. Verified 2027-01-02 as a receiving load test: 1000 queued,
1000 stored, 0 lost, 0 duplicated. It does not exercise
sending. A second run with the worker killed (-9) mid-drain
also finished 1000/1000 stored, 0 lost, 0 duplicated, with
all 1000 hook events delivered. Messages from one customer serialize on the
per-customer lock by design; throughput scales across customers
and workers.

## Limitations

- One WhatsApp number and one Messenger Page per ChatBridge
  instance.
- No message templates or tags: Messenger sends outside the
  24-hour window fail permanently.
- Sending is at-least-once: a timeout after the provider
  accepted a message can duplicate it on retry or recovery.
- No delivery/read receipts, message edit/delete, postback
  buttons, or group chats.
- Media lives on local disk; web and worker must share the
  volume. Multi-machine workers need shared/object storage.
- A Messenger message with several attachments stores the
  first one.
