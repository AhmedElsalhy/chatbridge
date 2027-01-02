"""Flower monitoring UI for the package Celery app.

Flower runs as its own process, like the worker and Beat. The
project passes flower_username/flower_password in the ChatBridge
setup and starts it with chatbridge.run_flower(), typically from a
small module the process manager runs.
"""
from __future__ import annotations


def flower_settings(username: str | None, password: str | None,
                    port: int = 5555, address: str = "127.0.0.1") -> dict:
    """Build Flower options; both credentials or neither."""
    if bool(username) != bool(password):
        raise ValueError(
            "pass both flower_username and flower_password, or neither")
    settings = {"port": port, "address": address}
    if username and password:
        settings["basic_auth"] = [f"{username}:{password}"]
    return settings


def run_flower(celery_app, username: str | None = None,
               password: str | None = None, port: int = 5555,
               address: str = "127.0.0.1") -> None:
    """Start the Flower web UI for this Celery app (blocking)."""
    try:
        from flower.app import Flower
        from flower.urls import settings
        from tornado.options import options
    except ImportError as error:
        raise RuntimeError(
            "Flower is not installed; install chatbridge-kit[flower]"
        ) from error
    for name, value in flower_settings(username, password,
                                       port, address).items():
        setattr(options, name, value)
    flower_app = Flower(capp=celery_app, options=options, **settings)
    flower_app.start_http_server()
    try:
        flower_app.start()
    except (KeyboardInterrupt, SystemExit):
        pass
