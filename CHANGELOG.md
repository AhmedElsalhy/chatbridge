# Changelog

All notable changes to chatbridge are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- Voice conversion moved to `services/voice.py`; the public imports
  (`VoiceAttachment`, `VoiceConversionError`, `create_voice_attachment`)
  are unchanged.

## [0.2.0] - 2027-01-02

### Added

- Voice notes: `ChatBridge.send_voice` converts browser recordings to
  OGG/Opus for WhatsApp and MP3 for Messenger (FFmpeg required), stores
  the outgoing audio message, and queues the send.
- Read API: `list_conversations`, `list_messages`, and `get_customer`,
  so inbox UIs do not query the package tables directly. Reads are
  paginated (`limit`/`offset`, and `before_id` for message pages).
- Operations: dead-letter queue for tasks that exhaust retries,
  per-channel send rate limits (Redis token bucket), stuck-send
  recovery for rows left in `sending`, and `metrics()` / `health()`
  reporting counters, queue depths, and worker liveness.
- Bring-your-own storage: pass `storage=` with any implementation of
  the `Storage` protocol instead of `database_url`. A complete SQLite
  implementation is in `examples/custom_storage_sqlite.py`.
- Celery tuning through `celery_options` (retries, acknowledgement,
  prefetch, time limits, result expiry, worker recycling, queue name),
  with production-oriented defaults. Incoming webhooks are verified,
  queued, and processed by the worker; incoming and outgoing work use
  separate queues, `chatbridge.incoming` and `chatbridge.outgoing`,
  with a per-customer Redis lock serializing storage and hooks across
  workers.
- Idempotent queued sends: outgoing messages carry a delivery status
  (`pending` / `sending` / `sent` / `failed`) and are claimed
  atomically before sending, so a redelivered task cannot send twice.

### Changed

- Outgoing text and media messages are stored before queueing, and
  incoming media is downloaded to local disk before its temporary
  channel URL expires.
- Media cleanup now deletes outgoing files as well as incoming ones.
- Internal layout for readability, with no public API change: domain
  data moved to `core/contracts.py`, fixed value sets to
  `core/enums.py`, table schemas to `storage/schemas/` (one file per
  table), and per-table logic to `storage/customer_model.py` and
  `storage/message_model.py`. Every class and method carries a
  docstring describing what it does.

### Fixed

- WhatsApp webhook verification reads the `X-Webhook-Hmac` header WAHA
  actually sends, and webhook handlers read the raw request body
  before parsing JSON so signatures verify against the exact bytes.
- WhatsApp sender names are also read from `pushName` when
  `notifyName` is absent.

## [0.1.0] - 2027-01-01

### Added

- WhatsApp (WAHA) and Messenger (Meta Graph API) adapters behind one
  interface: webhook verification and parsing, normalized
  `Customer` / `Message` contracts, text and media sending.
- Shared message handler: verify, parse, deduplicate, store, and run
  registered `on_message` hooks.
- Bundled PostgreSQL storage (`chatbridge_customers`,
  `chatbridge_messages`) with customer name/phone backfill.
- Celery send queue (RabbitMQ broker, Redis backend) and daily media
  cleanup with configurable retention.
- One-line Flask blueprint and FastAPI router webhook mounts.
