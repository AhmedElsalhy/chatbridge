# chatbridge

Reusable multi-channel messaging for Python projects: **WhatsApp (WAHA)**
and **Facebook Messenger (Meta Graph API)** behind one clean interface,
with **PostgreSQL** storage and a **Celery** task queue
(**RabbitMQ** broker, **Redis** backend).

Build a chat feature once; every project after that only supplies its
channel credentials and its own logic. Verified end to end against real
WhatsApp and Messenger traffic: incoming and outgoing text, photos,
files, and voice notes on both channels.

![Architecture](architecture.png)

## Why chatbridge

- **Framework-agnostic core.** Data contracts, one adapter interface,
  and a single shared pipeline: verify signature → queue → parse →
  dedupe → store → project hook. The core knows nothing about Flask,
  FastAPI, or SQL.
- **Ack first, work in the queue.** A webhook only verifies its
  signature and queues the payload, answering 200 at once. Incoming
  and outgoing work run on separate queues, so a burst in one
  direction never blocks the other.
- **Irrelevant events dropped early.** Group/status traffic and
  Messenger echoes never occupy the incoming queue or a worker.
- **At-least-once sending.** Outgoing rows are claimed atomically
  before sending, so a redelivered task cannot send twice.
- **Bundled storage, replaceable.** Customers and messages live in
  your project database, created automatically — or bring your own
  storage implementation.
- **Voice notes included.** Browser recordings are converted per
  channel: WhatsApp gets OGG/Opus, Messenger gets MP3.
- **Production operations.** Dead-letter queue, per-channel send rate
  limits, stuck-send recovery, metrics/health, and an optional
  [Flower](operations.md#flower-monitoring-ui) monitoring UI.

[Get started](getting-started.md){ .md-button .md-button--primary }
