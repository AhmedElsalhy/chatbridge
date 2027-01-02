# API reference

## ChatBridge

| Method | Meaning |
|---|---|
| `on_message(hook)` | Register a callback for each newly stored incoming message |
| `on_messages(hook)` | Debounced batch callback `(customer, messages)` |
| `on_reaction(hook)` | Register a callback for each incoming reaction |
| `handle_webhook(channel, payload, body, signature)` | Verify, filter, and queue one webhook; `False` on bad signature |
| `send_text(customer, text, idempotency_key=None)` | Queue an outgoing text message; a repeated key returns `None` and queues nothing |
| `send_media(customer, path, caption=None)` | Queue an outgoing file/photo |
| `send_voice(customer, data, filename, mime)` | Convert and queue a voice note |
| `send_sticker(customer, file_path=None, sticker_id=None)` | Queue a sticker (WebP on WhatsApp, id on Messenger) |
| `send_reaction(customer, message_external_id, emoji)` | Queue an emoji reaction; `None` removes it |
| `list_conversations(limit=50, offset=0)` | Inbox threads, newest activity first |
| `list_messages(conversation_id, limit=50, before_id=None)` | One page of a thread, oldest first |
| `get_customer(conversation_id)` | The customer behind a conversation id |
| `metrics()` | Counters plus queue depths |
| `health()` | Database, Redis, queues, live worker count |
| `run_flower(port=5555, address="127.0.0.1")` | Start the Flower UI (blocking) |
| `celery` | The Celery app, for worker/Beat commands |

## Contracts

Frozen dataclasses shared by every layer: `Customer` (channel,
external_id, name, phone), `Media` (type, url, mime_type, filename,
local_path), `Message` (channel, external_id, customer, direction,
type, text, media, timestamp), `Conversation` (id, customer,
last_message, last_message_at), and `StoredMessage` (id, message,
status, reactions). `Reaction` carries channel, customer, target
message id, actor (`customer`/`me`), and emoji. Enums: `Channel`, `Direction`, `MessageType`.

## Interfaces

- `ChannelAdapter` — one messaging channel. Implement
  `parse_webhook`, `verify_webhook`, `send_text`, `send_media`;
  override `is_relevant`, `parse_reactions`/`send_reaction`,
  `send_sticker`, and `media_headers` as the channel supports.
- `Storage` — persistence protocol; the bundled PostgreSQL
  implementation satisfies it, or bring your own.
- `CustomerLock` — per-customer serialization across workers.
