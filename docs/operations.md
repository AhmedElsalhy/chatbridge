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
