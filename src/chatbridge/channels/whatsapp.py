"""WhatsApp through WAHA. Ported from the Omnichannel project, where this
logic was live-tested: message.any events, LID-to-phone resolution via
GET /api/{session}/lids/{lid}, notifyName sender names, HMAC webhooks."""
from __future__ import annotations

import base64
import hashlib
import hmac
import logging
import mimetypes
from datetime import datetime, timezone
from pathlib import Path

import requests

from ..core.interfaces import ChannelAdapter
from ..core.models import (Channel, Customer, Direction, Media, Message,
                           MessageType)

log = logging.getLogger(__name__)

_IGNORED_SUFFIXES = ("@g.us", "@newsletter", "@broadcast", "status@broadcast")


class WhatsAppWAHA(ChannelAdapter):
    channel = Channel.WHATSAPP

    def __init__(self, base_url: str, session: str, api_key: str,
                 webhook_secret: str | None = None,
                 timeout: int = 30) -> None:
        self._base = base_url.rstrip("/")
        self._session = session
        self._api_key = api_key
        self._secret = webhook_secret
        self._timeout = timeout

    # -- webhook ---------------------------------------------------------
    def verify_webhook(self, body: bytes, signature: str | None) -> bool:
        if not self._secret:
            return True
        if not signature:
            return False
        expected = hmac.new(self._secret.encode(), body,
                            hashlib.sha512).hexdigest()
        return hmac.compare_digest(expected, signature.strip().lower())

    def parse_webhook(self, payload: dict) -> list[Message]:
        if payload.get("event") != "message.any":
            return []
        data = payload.get("payload") or {}
        chat_id = data.get("to") if data.get("fromMe") else data.get("from")
        if not chat_id or chat_id.endswith(_IGNORED_SUFFIXES):
            return []
        if data.get("fromMe") and data.get("from") == data.get("to"):
            return []  # self-chat
        message_id = data.get("id")
        if not message_id:
            return []

        direction = (Direction.OUTGOING if data.get("fromMe")
                     else Direction.INCOMING)
        name = None
        if not data.get("fromMe"):
            raw = data.get("_data") or {}
            for candidate in (data.get("notifyName"), raw.get("notifyName"),
                              data.get("pushName"), raw.get("pushName")):
                if isinstance(candidate, str) and candidate.strip():
                    name = candidate.strip()
                    break
        customer = Customer(channel=self.channel, external_id=chat_id,
                            name=name, phone=self._phone_from(chat_id))
        media, mtype = self._media(data)
        return [Message(channel=self.channel, external_id=str(message_id),
                        customer=customer, direction=direction, type=mtype,
                        text=(data.get("body") or "").strip() or None,
                        media=media, timestamp=self._timestamp(data),
                        raw=payload)]

    @staticmethod
    def _timestamp(data: dict) -> datetime:
        ts = data.get("timestamp")
        try:
            ts = float(ts)
            if ts > 10_000_000_000:
                ts /= 1000
            return datetime.fromtimestamp(ts, tz=timezone.utc)
        except (TypeError, ValueError, OverflowError, OSError):
            return datetime.now(timezone.utc)

    @staticmethod
    def _media(data: dict) -> tuple[Media | None, MessageType]:
        media = data.get("media") or {}
        url = media.get("url")
        if not data.get("hasMedia") and not url:
            return None, MessageType.TEXT
        mime = (media.get("mimetype") or "").split(";")[0].strip().lower() or None
        if data.get("type") == "sticker" or (mime or "").startswith("image/"):
            mtype = MessageType.IMAGE
        elif (mime or "").startswith("video/"):
            mtype = MessageType.VIDEO
        elif (mime or "").startswith("audio/"):
            mtype = MessageType.AUDIO
        else:
            mtype = MessageType.DOCUMENT
        return Media(type=mtype, url=url, mime_type=mime,
                     filename=media.get("filename")), mtype

    def _phone_from(self, chat_id: str) -> str | None:
        if chat_id.endswith(("@c.us", "@s.whatsapp.net")):
            return chat_id.rsplit("@", 1)[0]
        if chat_id.endswith("@lid"):
            return self._phone_by_lid(chat_id)
        return None

    def _phone_by_lid(self, lid: str) -> str | None:
        """LID -> phone. Works only when the number is known to the
        account (e.g. a saved contact); otherwise WAHA returns no pn."""
        try:
            resp = requests.get(f"{self._base}/api/{self._session}/lids/{lid}",
                                headers=self._headers(), timeout=15)
            resp.raise_for_status()
            if not resp.text.strip():
                return None
            pn = (resp.json() or {}).get("pn")
            return pn.removesuffix("@c.us") if pn else None
        except Exception:
            log.exception("Could not resolve WhatsApp LID %s", lid)
            return None

    # -- sending ---------------------------------------------------------
    def _headers(self) -> dict:
        return {"X-Api-Key": self._api_key}

    def _post(self, path: str, payload: dict) -> dict:
        resp = requests.post(f"{self._base}{path}",
                             headers={**self._headers(),
                                      "Content-Type": "application/json"},
                             json=payload, timeout=self._timeout)
        if not resp.ok:
            log.error("WAHA %s failed: %s %s", path, resp.status_code,
                      resp.text[:1000])
        resp.raise_for_status()
        return resp.json() if resp.text.strip() else {}

    def send_text(self, customer: Customer, text: str) -> str:
        result = self._post("/api/sendText", {
            "chatId": customer.external_id, "text": text,
            "session": self._session})
        return str(result.get("id") or "")

    def send_media(self, customer: Customer, file_path: str | Path,
                   caption: str | None = None) -> str:
        path = Path(file_path)
        if not path.is_file():
            raise FileNotFoundError(f"Attachment not found: {path}")
        mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        if mime.startswith("image/"):
            endpoint = "/api/sendImage"
        elif path.suffix.lower() == ".ogg":
            endpoint, mime = "/api/sendVoice", "audio/ogg; codecs=opus"
        else:
            endpoint = "/api/sendFile"
        payload = {"chatId": customer.external_id, "session": self._session,
                   "file": {"mimetype": mime, "filename": path.name,
                            "data": base64.b64encode(path.read_bytes()).decode()}}
        if caption:
            payload["caption"] = caption
        result = self._post(endpoint, payload)
        return str(result.get("id") or "")
