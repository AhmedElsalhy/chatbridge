# Configuration

Everything project-specific is a `ChatBridge` parameter; nothing about
your project is baked into the package.

| Parameter | Default | Meaning |
|---|---|---|
| `channels` | — | `{"whatsapp": WhatsAppWAHA(...), "messenger": MessengerMeta(...)}` |
| `channel_configs` | — | Same kwargs as dicts, for worker rebuild |
| `database_url` | — | PostgreSQL URL for the bundled storage |
| `storage` | `None` | Your own `Storage` implementation instead of `database_url` |
| `broker_url` | `""` | RabbitMQ AMQP URL |
| `backend_url` | `""` | Redis URL (results, lock, metrics, rate limits) |
| `media_root` | `"media"` | Local folder for incoming/outgoing media |
| `media_retention_days` | `30` | Beat deletes media files older than this |
| `celery_options` | `None` | Any tuning knob below |
| `flower_username` / `flower_password` | `None` | Flower basic-auth credentials |
| `pool_size` / `max_overflow` | `5` / `10` | Database connection pool per process |
| `max_webhook_bytes` | `1048576` | Largest webhook body accepted (413 beyond) |
| `debounce_seconds` | `0` | Quiet window before `on_messages` fires (0 = off) |
| `debounce_max_seconds` | `30` | Cap on total debounce wait from the first message |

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
`time_limit`, `result_expires`, `max_tasks_per_child`, `queue_name`
(default `chatbridge`, giving the queues `chatbridge.incoming` and
`chatbridge.outgoing`), the customer-lock knobs `lock_url` (default:
the Redis backend URL), `lock_expire` (default 60s),
`lock_blocking_timeout` (default 15s), plus `rate_limits`,
`dead_letter`, and `stuck_after` (see [Operations](operations.md)).

## Bring your own database

Implement the `Storage` protocol (`save_message`, `message_exists`,
`list_conversations`, `list_messages`, `get_customer`,
`claim_outgoing`, `set_status`, `set_media_path`, `set_provider_id`,
`provider_id_for`, `save_reaction`, `list_reactions`,
`list_stuck_outgoing`, `reset_stuck_outgoing`) and pass it as
`ChatBridge(..., storage=MyStorage())` instead of `database_url`. The
worker uses the same object for the outgoing status claim, so
idempotent sending keeps working. A complete working example (SQLite)
is in `examples/custom_storage_sqlite.py` in the repository.
