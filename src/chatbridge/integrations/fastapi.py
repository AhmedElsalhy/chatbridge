"""FastAPI integration: one line mounts both webhooks.

    from chatbridge.integrations.fastapi import chatbridge_router
    app.include_router(chatbridge_router(kit), prefix="/webhooks")
"""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import PlainTextResponse


def chatbridge_router(kit) -> APIRouter:
    """Build a FastAPI router exposing both channel webhooks."""
    router = APIRouter()

    @router.post("/whatsapp")
    async def whatsapp_webhook(request: Request):
        """Receive a WhatsApp webhook and queue it for processing."""
        body = await request.body()
        if len(body) > kit.max_webhook_bytes:
            raise HTTPException(status_code=413)
        if not kit.handle_webhook(
                "whatsapp", await request.json(), body,
                request.headers.get("x-webhook-hmac")):
            raise HTTPException(status_code=403)
        return {"queued": True}

    @router.get("/messenger")
    async def messenger_verify(request: Request):
        """Answer Meta's webhook verification challenge."""
        adapter = kit.channels.get("messenger")
        params = request.query_params
        if (params.get("hub.mode") == "subscribe" and adapter is not None
                and params.get("hub.verify_token") == adapter.verify_token):
            return PlainTextResponse(params.get("hub.challenge", ""))
        raise HTTPException(status_code=403)

    @router.post("/messenger")
    async def messenger_webhook(request: Request):
        """Receive a Messenger webhook and queue it for processing."""
        body = await request.body()
        if len(body) > kit.max_webhook_bytes:
            raise HTTPException(status_code=413)
        if not kit.handle_webhook(
                "messenger", await request.json(), body,
                request.headers.get("x-hub-signature-256")):
            raise HTTPException(status_code=403)
        return {"queued": True}

    return router
