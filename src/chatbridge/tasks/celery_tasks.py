"""Celery wiring: queued sending with retries + periodic media cleanup.
RabbitMQ is the broker, Redis the result backend, as configured by the
project. Adapters are rebuilt inside the worker from plain config dicts,
so task payloads stay serializable."""
from __future__ import annotations

import logging
from dataclasses import asdict

from celery import Celery
from celery.schedules import crontab

from ..channels.messenger import MessengerMeta
from ..channels.whatsapp import WhatsAppWAHA
from ..core.interfaces import ChannelAdapter
from ..core.models import Channel, Customer
from ..storage.local_media import LocalMediaStore

log = logging.getLogger(__name__)

_ADAPTERS = {"whatsapp": WhatsAppWAHA, "messenger": MessengerMeta}


def build_adapter(channel_name: str, config: dict) -> ChannelAdapter:
    return _ADAPTERS[channel_name](**config)


def make_celery(broker_url: str, backend_url: str,
                media_root: str | None = None,
                media_retention_days: int = 30) -> Celery:
    """Create the Celery app with chatbridge tasks registered.

    Run the worker with:  celery -A your_module.celery_app worker
    Run the scheduler:    celery -A your_module.celery_app beat
    """
    app = Celery("chatbridge", broker=broker_url, backend=backend_url)
    app.conf.task_serializer = "json"
    app.conf.accept_content = ["json"]
    if media_root:
        app.conf.beat_schedule = {
            "chatbridge-cleanup-media": {
                "task": "chatbridge.cleanup_media",
                "schedule": crontab(hour=3, minute=0),
                "args": (media_root, media_retention_days),
            }
        }

    @app.task(name="chatbridge.send_text", bind=True, max_retries=3,
              default_retry_delay=30)
    def send_text(self, channel_name: str, adapter_config: dict,
                  customer: dict, text: str) -> str:
        adapter = build_adapter(channel_name, adapter_config)
        try:
            return adapter.send_text(
                Customer(Channel(customer["channel"]),
                         customer["external_id"],
                         customer.get("name"), customer.get("phone")), text)
        except Exception as exc:
            log.exception("Queued send failed on %s; retrying", channel_name)
            raise self.retry(exc=exc)

    @app.task(name="chatbridge.send_media", bind=True, max_retries=3,
              default_retry_delay=30)
    def send_media(self, channel_name: str, adapter_config: dict,
                   customer: dict, file_path: str,
                   caption: str | None = None) -> str:
        adapter = build_adapter(channel_name, adapter_config)
        try:
            return adapter.send_media(
                Customer(Channel(customer["channel"]),
                         customer["external_id"],
                         customer.get("name"), customer.get("phone")),
                file_path, caption)
        except Exception as exc:
            log.exception("Queued media send failed on %s; retrying",
                          channel_name)
            raise self.retry(exc=exc)

    @app.task(name="chatbridge.cleanup_media")
    def cleanup_media(media_root: str, retention_days: int) -> int:
        removed = LocalMediaStore(media_root).delete_older_than(retention_days)
        log.info("Media cleanup removed %s files", removed)
        return removed

    app.chatbridge_send_text = send_text      # convenient handles for ChatBridge
    app.chatbridge_send_media = send_media
    return app


def customer_payload(customer: Customer) -> dict:
    data = asdict(customer)
    data["channel"] = customer.channel.value
    return data
