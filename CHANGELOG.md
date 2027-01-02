# Changelog

All notable changes to chatbridge are documented here. The format
follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and
versions follow [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.6.0] - 2027-01-02

### Changed
- Webhook secrets are required: ChatBridge raises when a
  channel has none, unless allow_unsigned=True is passed for
  development.

### Fixed
- Recovery requeue failure returns the message to pending
  instead of stranding it as failed.
- WhatsApp API-source echoes are ignored, closing the
  duplicate window before the provider id is recorded.

## [0.5.1] - 2027-01-02

### Fixed
- Pending own sends are recoverable (status timestamp is set
  on save); phone-sent echoes store as sent and are never
  resent by recovery.
- Voice recovery routes by the stored audio type.
- Outbox event claim is a single atomic UPDATE.
- Rate-limit deferrals requeue without consuming the retry
  budget.
- pytest collects only tests/, not examples/.

### Added
- WhatsApp media_hosts setting for WAHA deployments that serve
  media from a different hostname than base_url.

## [0.5.0] - 2027-01-02

### Added
- Separate hooks queue (chatbridge.hooks) so slow hooks never
  block receiving; split workers with -Q.
- replay_dead_letter() requeues dead-lettered tasks after the
  cause is fixed.
- Outbox events claim a processing state, so recovery cannot
  deliver an event another worker is already handling.

### Changed
- Retries: 8 attempts with exponential backoff (30s doubling,
  capped at 15 minutes), covering database and Redis outages.
- Media downloads stream with a 25 MB cap instead of loading
  whole files into memory.

## [0.4.0] - 2027-01-02

### Changed
- Task payloads carry only the channel name; the worker reads
  credentials from its own setup, so tokens never enter the
  broker, dead-letter queue, or Flower. Restart workers when
  upgrading so old and new payloads do not mix.

### Added
- Startup warning when a channel has no webhook secret.

### Fixed
- The WAHA API key is sent only to the WAHA host when
  downloading media, never to a payload-supplied URL.

## [0.3.4] - 2027-01-02

### Fixed
- Outgoing echoes no longer trigger hooks (no reply loops) and
  deduplicate against the stored provider id.
- Rate-limit waits retry up to 100 times instead of failing
  after the default 3.
- Recovery also requeues old pending messages, not only stuck
  sending ones, so a broker outage cannot strand a message.
- Recovery resends stickers and voice through their own tasks
  instead of as text or unconverted media.
- Media download treats 4xx responses as permanent correctly.

## [0.3.3] - 2027-01-02

### Fixed
- PostgreSQL connections fail fast (5s connect timeout, TCP
  keepalives, 30s statement timeout) instead of hanging a task
  until its soft time limit on a dead connection.

## [0.3.2] - 2027-01-02

### Fixed
- A dropped database connection retries the task with backoff
  instead of failing it; pooled connections recycle every
  5 minutes so stale ones are replaced before they break.

## [0.3.1] - 2027-01-02

### Added
- Documentation link in PyPI project URLs.

## [0.3.0] - 2027-01-02

### Added
- `idempotency_key` on all send methods: a repeated key for the
  same customer queues nothing new and returns `None`.
- Transactional outbox (`chatbridge_events`): incoming hook
  delivery is at-least-once and survives worker crashes; Beat
  recovers stale pending events.
- Task latency percentiles (p50/p95/p99) in `metrics()`, and an
  explicit `schema_version` recorded in `chatbridge_meta` and
  reported by `health()`.

- Reactions on both channels: incoming reactions are stored
  (`chatbridge_reactions`, one emoji per actor per message) and
  attached by the read API; `send_reaction` queues the business's
  reaction or removal. WhatsApp needs the `message.reaction`
  webhook event, Messenger the `message_reactions` field.
- Stickers: `MessageType.STICKER` on receive for both channels;
  `send_sticker` takes a WebP file on WhatsApp and a `sticker_id`
  from Meta's free packs on Messenger.
- Debounced batches for agents: `debounce_seconds` buffers each
  customer's burst in Redis and `on_messages` receives
  `(customer, messages)` after the quiet window, capped by
  `debounce_max_seconds`.
- Flower monitoring: `run_flower()` with basic-auth credentials,
  behind the `flower` extra.
- Scale and safety: composite indexes, one-query conversation
  previews, cached identity lookups, connection-pool knobs,
  webhook body size cap, permanent send errors that fail fast
  instead of retrying (expired token, outside the 24h window,
  invalid request), and media download / voice conversion moved
  into worker tasks so webhooks and sends return immediately.
- Outgoing rows keep a stable `external_id` and record the
  provider's message id in `provider_id`; reactions resolve
  through it in both directions.
- Documentation site (MkDocs) and required webhook subscription
  guidance in the README.

### Changed

- Voice conversion moved to `services/voice.py`; the public imports
  (`VoiceAttachment`, `VoiceConversionError`, `create_voice_attachment`)
  are unchanged.
- Distribution renamed to `chatbridge-kit` for PyPI; the import
  name stays `chatbridge`.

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
