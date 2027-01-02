"""Flask integration: one line mounts both webhooks.

    from chatbridge.integrations.flask import chatbridge_blueprint
    app.register_blueprint(chatbridge_blueprint(kit), url_prefix="/webhooks")
"""
from __future__ import annotations

from flask import Blueprint, abort, jsonify, request


def chatbridge_blueprint(kit) -> Blueprint:
    """Build a Flask blueprint exposing both channel webhooks."""
    bp = Blueprint("chatbridge", __name__)

    @bp.post("/whatsapp")
    def whatsapp_webhook():
        """Receive a WhatsApp webhook and queue it for processing."""
        signature = request.headers.get("X-Webhook-Hmac")
        body = request.get_data(cache=True)
        if len(body) > kit.max_webhook_bytes:
            abort(413)
        if not kit.handle_webhook("whatsapp", request.get_json(force=True),
                                  body, signature):
            abort(403)
        return jsonify({"queued": True})

    @bp.get("/messenger")
    def messenger_verify():
        """Meta webhook verification handshake."""
        adapter = kit.channels.get("messenger")
        if (request.args.get("hub.mode") == "subscribe"
                and adapter is not None
                and request.args.get("hub.verify_token") == adapter.verify_token):
            return request.args.get("hub.challenge", ""), 200
        abort(403)

    @bp.post("/messenger")
    def messenger_webhook():
        """Receive a Messenger webhook and queue it for processing."""
        signature = request.headers.get("X-Hub-Signature-256")
        body = request.get_data(cache=True)
        if len(body) > kit.max_webhook_bytes:
            abort(413)
        if not kit.handle_webhook("messenger",
                                  request.get_json(force=True),
                                  body, signature):
            abort(403)
        return jsonify({"queued": True})

    return bp
