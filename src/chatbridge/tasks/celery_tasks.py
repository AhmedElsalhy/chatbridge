"""Celery wiring: queued sending with retries + periodic media cleanup.
RabbitMQ is the broker, Redis the result backend, as configured by the
project. Adapters are rebuilt inside the worker from plain config dicts,
so task payloads stay serializable.

Delivery is at-least-once (acks_late): a crashed worker's task is
redelivered, and the outgoing row's status claim in storage stops a
second send of the same message.
"""
from __future__ import annotations

import logging
from dataclasses import asdict

from celery import Celery
from celery.schedules import crontab

from ..channels.messenger import MessengerMeta
from ..channels.whatsapp import WhatsAppWAHA
from ..core.interfaces import ChannelAdapter
from ..core.contracts import Customer
from ..core.enums import Channel
from ..storage.local_media import LocalMediaStore

log = logging.getLogger(__name__)

_ADAPTERS = {"whatsapp": WhatsAppWAHA, "messenger": MessengerMeta}


def build_adapter(channel_name: str, config: dict) -> ChannelAdapter:
    """Create a channel adapter from its plain config dict."""
    return _ADAPTERS[channel_name](**config)


def _customer(data: dict) -> Customer:
    """Rebuild a Customer contract from a task payload."""
    return Customer(Channel(data["channel"]), data["external_id"],
                    data.get("name"), data.get("phone"))


def make_celery(broker_url: str, backend_url: str,
                media_root: str | None = None,
                media_retention_days: int = 30,
                database_url: str | None = None,
                max_retries: int = 3,
                retry_delay: int = 30,
                acks_late: bool = True,
                reject_on_worker_lost: bool = True,
                prefetch_multiplier: int = 1,
                soft_time_limit: int = 120,
                time_limit: int = 180,
                result_expires: int = 86400,
                max_tasks_per_child: int | None = 1000,
                queue_name: str = "chatbridge",
                storage=None) -> Celery:
    """Create the Celery app with chatbridge tasks registered.

    Defaults follow the production guidance in Celery's docs:
    at-least-once delivery (acks_late + reject_on_worker_lost),
    prefetch 1 so a busy worker cannot hoard tasks, soft/hard time
    limits, and periodic child recycling. Every knob is a parameter
    so callers can tune it through celery_options.

    Run the worker with:  celery -A your_module.celery_app worker
    Run the scheduler:    celery -A your_module.celery_app beat
    """
    app = Celery("chatbridge", broker=broker_url, backend=backend_url)
    app.conf.update(
        task_serializer="json",
        accept_content=["json"],
        task_acks_late=acks_late,
        task_reject_on_worker_lost=reject_on_worker_lost,
        worker_prefetch_multiplier=prefetch_multiplier,
        task_soft_time_limit=soft_time_limit,
        task_time_limit=time_limit,
        result_expires=result_expires,
        worker_max_tasks_per_child=max_tasks_per_child,
        task_default_queue=queue_name,
    )
    if media_root:
        app.conf.beat_schedule = {
            "chatbridge-cleanup-media": {
                "task": "chatbridge.cleanup_media",
                "schedule": crontab(hour=3, minute=0),
                "args": (media_root, media_retention_days),
            }
        }

    if storage is None and database_url:
        from ..storage.postgres import PostgresStorage
        storage = PostgresStorage(database_url, create_tables=False)

    def _send(task, channel_name, adapter_config, customer, external_id,
              send) -> str:
        """Claim, send, and record the outcome of one queued message."""
        if storage is not None and external_id:
            if not storage.claim_outgoing(external_id):
                log.info("Outgoing %s already claimed/sent; skipping",
                         external_id)
                return ""
        try:
            result = send(build_adapter(channel_name, adapter_config),
                          _customer(customer))
        except Exception as exc:
            if storage is not None and external_id:
                storage.set_status(external_id, "failed")
            log.exception("Queued send failed on %s; retrying", channel_name)
            raise task.retry(exc=exc)
        if storage is not None and external_id:
            storage.set_status(external_id, "sent")
        return result

    @app.task(name="chatbridge.send_text", bind=True,
              max_retries=max_retries, default_retry_delay=retry_delay)
    def send_text(self, channel_name: str, adapter_config: dict,
                  customer: dict, text: str,
                  external_id: str | None = None) -> str:
        """Celery task: send one queued text message."""
        return _send(self, channel_name, adapter_config, customer,
                     external_id,
                     lambda adapter, cust: adapter.send_text(cust, text))

    @app.task(name="chatbridge.send_media", bind=True,
              max_retries=max_retries, default_retry_delay=retry_delay)
    def send_media(self, channel_name: str, adapter_config: dict,
                   customer: dict, file_path: str,
                   caption: str | None = None,
                   external_id: str | None = None) -> str:
        """Celery task: send one queued media message."""
        return _send(self, channel_name, adapter_config, customer,
                     external_id,
                     lambda adapter, cust: adapter.send_media(
                         cust, file_path, caption))

    @app.task(name="chatbridge.cleanup_media")
    def cleanup_media(media_root: str, retention_days: int) -> int:
        """Celery task: delete media files past the retention period."""
        removed = LocalMediaStore(media_root).delete_older_than(retention_days)
        log.info("Media cleanup removed %s files", removed)
        return removed

    app.chatbridge_send_text = send_text      # convenient handles for ChatBridge
    app.chatbridge_send_media = send_media
    return app


def customer_payload(customer: Customer) -> dict:
    """Convert a Customer contract into a serializable task payload."""
    data = asdict(customer)
    data["channel"] = customer.channel.value
    return data
