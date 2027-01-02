"""Load + chaos test: 1000 webhooks, kill services mid-run.

Setup (own terminal each, same env as your project):
    celery -A examples.load_test:celery_app worker --loglevel=info
    celery -A examples.load_test:celery_app beat --loglevel=info
    python examples/load_test.py

While it sends, kill the worker, then Redis, then PostgreSQL,
restarting each after a few seconds. The script counts stored,
lost, and duplicated messages at the end. Zero lost and zero
duplicated is the production bar.

Uses a throwaway database (LOAD_TEST_DATABASE_URL) so it never
touches real conversations.
"""
import os
import time

from sqlalchemy import text

from chatbridge import ChatBridge
from chatbridge.channels.whatsapp import WhatsAppWAHA

COUNT = int(os.environ.get("LOAD_TEST_COUNT", "1000"))
DATABASE_URL = os.environ["LOAD_TEST_DATABASE_URL"]

kit = ChatBridge(
    channels={"whatsapp": WhatsAppWAHA(
        base_url="http://localhost:3000", session="load-test",
        api_key="load-test", webhook_secret="load-test")},
    channel_configs={"whatsapp": {
        "base_url": "http://localhost:3000", "session": "load-test",
        "api_key": "load-test", "webhook_secret": "load-test"}},
    database_url=DATABASE_URL,
    broker_url=os.environ.get("CELERY_BROKER_URL",
                              "amqp://guest:guest@localhost//"),
    backend_url=os.environ.get("CELERY_BACKEND_URL",
                               "redis://localhost:6379/0"),
    media_root="media-load-test",
    celery_options={"queue_name": "chatbridge-load"},
)
celery_app = kit.celery

seen = []


@kit.on_message
def record(message):
    seen.append(message.external_id)


def payload(i: int) -> dict:
    return {"event": "message.any", "payload": {
        "id": f"load-{i}", "from": "201000000000@c.us",
        "to": "201111111111@c.us", "fromMe": False,
        "body": f"load test {i}", "type": "chat",
        "timestamp": int(time.time())}}


def main() -> None:
    start = time.time()
    for i in range(COUNT):
        kit.celery.chatbridge_process_webhook.delay(
            "whatsapp", payload(i))
        if i % 100 == 0:
            print(f"queued {i}/{COUNT} - kill a service now "
                  "if you want chaos")
    print(f"queued {COUNT} in {time.time() - start:.1f}s, "
          "waiting for drain...")

    deadline = time.time() + 600
    while time.time() < deadline:
        with kit.storage._engine.connect() as conn:
            stored = conn.execute(text(
                "SELECT count(*) FROM chatbridge_messages "
                "WHERE external_id LIKE 'load-%'")).scalar()
        if stored >= COUNT:
            break
        time.sleep(5)
        print(f"stored {stored}/{COUNT}")

    with kit.storage._engine.connect() as conn:
        stored, distinct = conn.execute(text(
            "SELECT count(*), count(DISTINCT external_id) "
            "FROM chatbridge_messages "
            "WHERE external_id LIKE 'load-%'")).one()
    print(f"sent={COUNT} stored={stored} "
          f"lost={COUNT - distinct} duplicated={stored - distinct}")


if __name__ == "__main__":
    main()
