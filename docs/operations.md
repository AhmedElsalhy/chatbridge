# Operations

- **Dead letters.** A task that exhausts its retries is published to
  the `chatbridge.dead` queue with its payload, error, and failure
  time, for inspection and manual replay (`dead_letter=False` in
  `celery_options` turns this off).
- **Send rate limits.** Per channel, shared across workers through a
  Redis token bucket: `celery_options={"rate_limits":
  {"whatsapp": "10/s", "messenger": "25/s"}}`. Unset means unlimited.
- **Stuck-send recovery.** Beat requeues outgoing messages stuck in
  `sending` for over `stuck_after` seconds (default 300, `0` turns it
  off), covering a worker that died after claiming a row. If the
  original send did reach the customer, the requeue duplicates it;
  that is the loss-versus-duplication trade-off the knob controls.
- **Media cleanup.** Beat checks daily at 03:00 and deletes media
  files older than `media_retention_days` (default 30). Message and
  customer rows are never deleted.
- **Metrics and health.** `chatbridge.metrics()` returns Redis
  counters (stored, duplicate, sent, failed, dead-lettered,
  recovered) plus queue depths; `chatbridge.health()` reports
  database, Redis, queue depths, and live worker count.

## Flower monitoring UI

Install the `flower` extra, pass `flower_username`/`flower_password`
in the ChatBridge setup, and run Flower as its own process:

```python
# run_flower.py
from your_module import chatbridge

if __name__ == "__main__":
    chatbridge.run_flower()          # http://127.0.0.1:5555
    # chatbridge.run_flower(port=5556, address="0.0.0.0")
```

Flower shows tasks by name with runtimes and failures, worker status,
and lets you retry tasks or shut workers down. It complements the
RabbitMQ management UI, which shows queues and message rates at the
broker level.
