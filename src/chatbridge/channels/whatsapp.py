"""WhatsApp channel adapter backed by WAHA.

Receives message.any webhook events, verifies their HMAC signature,
resolves sender names and phone numbers (including @lid chat ids),
and sends text and media through the WAHA API.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import logging
import mimetypes
from datetime import datetime, timezone
from pathlib import Path

import requests

from ..core.errors import PermanentSendError
from ..core.interfaces import ChannelAdapter
from ..services.cache import TtlCache
from ..core.contracts import Customer, Media, Message, Reaction
from ..core.enums import Channel, Direction, MessageType

log = logging.getLogger(__name__)

_IGNORED_SUFFIXES = ("@g.us", "@newsletter", "@broadcast", "status@broadcast")


def _message_id(result: dict) -> str:
    """Extract the serialized message id from a WAHA send response.

    Engines differ: a plain string, an object with _serialized, or
    a Baileys-style key {id, remoteJid, fromMe} that has to be
    assembled into the serialized form reactions expect."""
    value = result.get("id")
    if isinstance(value, dict):
        serialized = value.get("_serialized") or value.get("id")
        if serialized:
            return str(serialized)
    elif value:
        return str(value)
    key = result.get("key") or (result.get("_data") or {}).get("key") or {}
    if key.get("id") and key.get("remoteJid"):
        from_me = "true" if key.get("fromMe") else "false"
        return f"{from_me}_{key['remoteJid']}_{key['id']}"
    log.warning("WAHA send response carried no message id: %s",
                sorted(result)[:10])
    return ""


class WhatsAppWAHA(ChannelAdapter):
    """WhatsApp channel adapter using the WAHA API."""
    channel = Channel.WHATSAPP

    def __init__(self, base_url: str, session: str, api_key: str,
                 webhook_secret: str | None = None,
                 timeout: int = 30,
                 media_hosts: list[str] | None = None) -> None:
        """Store the WAHA connection and webhook settings."""
        self._base = base_url.rstrip("/")
        self._session = session
        self._api_key = api_key
        self._secret = webhook_secret
        self._timeout = timeout
        # Extra hostnames WAHA may serve media from (e.g. it
        # reports localhost while you reach it as waha:3000).
        self._media_hosts = set(media_hosts or [])
        self._lid_cache = TtlCache()

    # -- webhook ---------------------------------------------------------
    def verify_webhook(self, body: bytes, signature: str | None) -> bool:
        """Check the WAHA HMAC-SHA512 webhook signature."""
        if not self._secret:
            return True
        if not signature:
            return False
        expected = hmac.new(self._secret.encode(), body,
                            hashlib.sha512).hexdigest()
        return hmac.compare_digest(expected, signature.strip().lower())

    def is_relevant(self, payload: dict) -> bool:
        """Direct-chat message.any and message.reaction events."""
        if payload.get("event") == "message.reaction":
            data = payload.get("payload") or {}
            chat_id = data.get("to") if data.get("fromMe") else data.get("from")
            return bool(chat_id and not chat_id.endswith(_IGNORED_SUFFIXES)
                        and (data.get("reaction") or {}).get("messageId"))
        if payload.get("event") != "message.any":
            return False
        data = payload.get("payload") or {}
        chat_id = data.get("to") if data.get("fromMe") else data.get("from")
        if not chat_id or chat_id.endswith(_IGNORED_SUFFIXES):
            return False
        if data.get("fromMe") and data.get("from") == data.get("to"):
            return False
        return bool(data.get("id"))

    def parse_reactions(self, payload: dict) -> list[Reaction]:
        """Extract a reaction from a WAHA message.reaction event.

        Subscribe the session webhook to message.reaction as well as
        message.any; an empty reaction text means it was removed."""
        if payload.get("event") != "message.reaction":
            return []
        data = payload.get("payload") or {}
        reaction = data.get("reaction") or {}
        chat_id = data.get("to") if data.get("fromMe") else data.get("from")
        if (not chat_id or chat_id.endswith(_IGNORED_SUFFIXES)
                or not reaction.get("messageId")):
            return []
        return [Reaction(
            channel=self.channel, customer_external_id=chat_id,
            message_external_id=str(reaction["messageId"]),
            actor="me" if data.get("fromMe") else "customer",
            emoji=(reaction.get("text") or "").strip() or None)]

    def send_reaction(self, customer: Customer,
                      message_external_id: str,
                      emoji: str | None) -> None:
        """Attach an emoji to a message; None removes it."""
        self._post("/api/reaction", {
            "session": self._session, "messageId": message_external_id,
            "reaction": emoji or ""}, method="PUT")

    def media_headers(self, url: str = "") -> dict:
        """WAHA file URLs need the API key header.

        The key is sent only to the WAHA host itself, never to a
        URL a webhook payload supplied."""
        from urllib.parse import urlparse
        if not self._api_key:
            return {}
        if url:
            host = urlparse(url).netloc
            allowed = {urlparse(self._base).netloc} | self._media_hosts
            if host not in allowed:
                return {}
        return {"X-Api-Key": self._api_key}

    def parse_webhook(self, payload: dict) -> list[Message]:
        """Convert a WAHA message.any event into a normalized message."""
        if payload.get("event") != "message.any":
            return []
        data = payload.get("payload") or {}
        chat_id = data.get("to") if data.get("fromMe") else data.get("from")
        if not chat_id or chat_id.endswith(_IGNORED_SUFFIXES):
            return []
        if data.get("fromMe") and data.get("from") == data.get("to"):
            return []  # self-chat
        if data.get("fromMe") and data.get("source") == "api":
            # Our own API send echoed back; already stored under
            # its stable id. Phone-sent messages have no api
            # source and still store.
            return []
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
        """Convert a WAHA timestamp to UTC."""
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
        """Extract attachment details and type from a WAHA event."""
        media = data.get("media") or {}
        url = media.get("url")
        if not data.get("hasMedia") and not url:
            return None, MessageType.TEXT
        mime = (media.get("mimetype") or "").split(";")[0].strip().lower() or None
        if data.get("type") == "sticker":
            mtype = MessageType.STICKER
        elif (mime or "").startswith("image/"):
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
        """Resolve a customer's phone number from a WhatsApp chat id."""
        if chat_id.endswith(("@c.us", "@s.whatsapp.net")):
            return chat_id.rsplit("@", 1)[0]
        if chat_id.endswith("@lid"):
            return self._phone_by_lid(chat_id)
        return None

    def _phone_by_lid(self, lid: str) -> str | None:
        """LID -> phone, cached per customer. Works only when the
        number is known to the account (e.g. a saved contact);
        otherwise WAHA returns no pn."""
        if self._lid_cache.has(lid):
            return self._lid_cache.get(lid)
        phone = self._lookup_phone_by_lid(lid)
        self._lid_cache.set(lid, phone)
        return phone

    def _lookup_phone_by_lid(self, lid: str) -> str | None:
        """Ask WAHA for the phone number behind one LID."""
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
        """Build the WAHA API authentication headers."""
        return {"X-Api-Key": self._api_key}

    def _post(self, path: str, payload: dict,
              method: str = "POST") -> dict:
        """Send JSON to WAHA and return its JSON response."""
        resp = requests.request(method, f"{self._base}{path}",
                             headers={**self._headers(),
                                      "Content-Type": "application/json"},
                             json=payload, timeout=self._timeout)
        if not resp.ok:
            log.error("WAHA %s failed: %s %s", path, resp.status_code,
                      resp.text[:1000])
            if (400 <= resp.status_code < 500 and resp.status_code not in (
                    408, 429)) or "Message id be in format" in resp.text:
                raise PermanentSendError(
                    f"waha_{resp.status_code}", resp.text[:500])
        resp.raise_for_status()
        return resp.json() if resp.text.strip() else {}

    def send_text(self, customer: Customer, text: str) -> str:
        """Send a text message and return the WhatsApp message id."""
        result = self._post("/api/sendText", {
            "chatId": customer.external_id, "text": text,
            "session": self._session})
        return _message_id(result)

    def send_sticker(self, customer: Customer,
                     file_path: str | Path | None = None,
                     sticker_id: str | None = None) -> str:
        """Send a WebP sticker file; return the message id.

        WAHA does not convert formats: the file must already be
        WebP, which is what WhatsApp stickers are."""
        if file_path is None:
            raise ValueError("WhatsApp stickers need a WebP file_path")
        path = Path(file_path)
        if not path.is_file():
            raise FileNotFoundError(f"Sticker not found: {path}")
        if path.suffix.lower() != ".webp":
            raise ValueError(
                "WhatsApp stickers must be WebP files; "
                f"got {path.suffix or 'no extension'}")
        result = self._post("/api/sendSticker", {
            "chatId": customer.external_id, "session": self._session,
            "file": {"mimetype": "image/webp", "filename": path.name,
                     "data": base64.b64encode(
                         path.read_bytes()).decode()}})
        return _message_id(result)

    def send_media(self, customer: Customer, file_path: str | Path,
                   caption: str | None = None) -> str:
        """Send an image, voice note, or file; return the message id."""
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
        return _message_id(result)
