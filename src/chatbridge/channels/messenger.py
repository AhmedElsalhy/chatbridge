"""Facebook Messenger through the Meta Graph API. Ported from Omnichannel,
where this was live-tested: token in the Authorization header (never the
URL), Meta error bodies logged, 24h-window failures surfaced, echo events
ignored, participant-name fallback when the profile API is gated."""
from __future__ import annotations

import hashlib
import hmac
import json
import logging
import mimetypes
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse

import requests

from ..core.interfaces import ChannelAdapter
from ..core.models import (Channel, Customer, Direction, Media, Message,
                           MessageType)

log = logging.getLogger(__name__)

MAX_MEDIA_SIZE = 20 * 1024 * 1024
_ATTACHMENT_TYPES = {"image": MessageType.IMAGE, "video": MessageType.VIDEO,
                     "audio": MessageType.AUDIO, "file": MessageType.DOCUMENT}


class MessengerMeta(ChannelAdapter):
    channel = Channel.MESSENGER

    def __init__(self, page_id: str, page_token: str,
                 app_secret: str | None = None, verify_token: str | None = None,
                 api_version: str = "v26.0", timeout: int = 30) -> None:
        self._page_id = page_id
        self._token = page_token
        self._secret = app_secret
        self.verify_token = verify_token
        self._api = f"https://graph.facebook.com/{api_version}"
        self._timeout = timeout

    # -- webhook ---------------------------------------------------------
    def verify_webhook(self, body: bytes, signature: str | None) -> bool:
        """Meta signs with X-Hub-Signature-256: sha256=<hex>."""
        if not self._secret:
            return True
        if not signature:
            return False
        expected = "sha256=" + hmac.new(self._secret.encode(), body,
                                        hashlib.sha256).hexdigest()
        return hmac.compare_digest(expected, signature.strip())

    def parse_webhook(self, payload: dict) -> list[Message]:
        messages: list[Message] = []
        for entry in payload.get("entry") or []:
            for item in entry.get("messaging") or []:
                message = self._parse_item(item)
                if message:
                    messages.append(message)
        return messages

    def _parse_item(self, item: dict) -> Message | None:
        data = item.get("message") or {}
        psid = (item.get("sender") or {}).get("id")
        if not psid or not data.get("mid") or data.get("is_echo"):
            return None
        media, mtype = self._attachment(data)
        return Message(
            channel=self.channel, external_id=str(data["mid"]),
            customer=Customer(channel=self.channel, external_id=str(psid),
                              name=self._customer_name(str(psid))),
            direction=Direction.INCOMING, type=mtype,
            text=(data.get("text") or "").strip() or None, media=media,
            timestamp=self._timestamp(item.get("timestamp")), raw=item)

    @staticmethod
    def _timestamp(value) -> datetime:
        try:
            return datetime.fromtimestamp(float(value) / 1000, tz=timezone.utc)
        except (TypeError, ValueError, OverflowError, OSError):
            return datetime.now(timezone.utc)

    @staticmethod
    def _attachment(data: dict) -> tuple[Media | None, MessageType]:
        attachments = data.get("attachments") or []
        if not attachments:
            return None, MessageType.TEXT
        first = attachments[0] if isinstance(attachments[0], dict) else {}
        mtype = _ATTACHMENT_TYPES.get(first.get("type"))
        url = (first.get("payload") or {}).get("url")
        if not mtype or not url:
            return None, MessageType.TEXT
        filename = Path(unquote(urlparse(url).path)).name or None
        return Media(type=mtype, url=url, filename=filename,
                     mime_type=mimetypes.guess_type(filename or "")[0]), mtype

    def _customer_name(self, psid: str) -> str | None:
        """Profile API first; participant name as fallback, because the
        profile fields are gated behind Advanced Access for ordinary
        customers (the app admin's own name still resolves)."""
        try:
            profile = self._request("GET", psid,
                                    params={"fields": "first_name,last_name"})
            name = " ".join(p for p in (profile.get("first_name"),
                                        profile.get("last_name")) if p)
            if name:
                return name
        except Exception:
            log.info("Messenger profile lookup gated for %s; using "
                     "participant fallback", psid)
        try:
            convs = self._request("GET", f"{self._page_id}/conversations",
                                  params={"user_id": psid,
                                          "fields": "participants"})
            for conv in convs.get("data") or []:
                for person in (conv.get("participants") or {}).get("data") or []:
                    if str(person.get("id")) == psid and person.get("name"):
                        return person["name"]
        except Exception:
            log.exception("Messenger participant lookup failed for %s", psid)
        return None

    # -- sending ---------------------------------------------------------
    def _request(self, method: str, endpoint: str, **kwargs) -> dict:
        resp = requests.request(
            method, f"{self._api}/{endpoint.lstrip('/')}",
            headers={"Authorization": f"Bearer {self._token}"},
            timeout=self._timeout, **kwargs)
        if not resp.ok:
            log.error("Meta Graph %s %s failed: %s %s", method, endpoint,
                      resp.status_code, resp.text[:1000])
        resp.raise_for_status()
        return resp.json() if resp.text.strip() else {}

    def send_text(self, customer: Customer, text: str) -> str:
        result = self._request("POST", f"{self._page_id}/messages", json={
            "recipient": {"id": customer.external_id},
            "message": {"text": text}, "messaging_type": "RESPONSE"})
        return str(result.get("message_id") or "")

    def send_media(self, customer: Customer, file_path: str | Path,
                   caption: str | None = None) -> str:
        path = Path(file_path)
        if not path.is_file() or path.stat().st_size == 0:
            raise FileNotFoundError(f"Attachment missing or empty: {path}")
        if path.stat().st_size > MAX_MEDIA_SIZE:
            raise ValueError("Messenger attachment exceeds the 20 MB limit")
        mime = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        atype = ("image" if mime.startswith("image/") else
                 "video" if mime.startswith("video/") else
                 "audio" if mime.startswith("audio/") else "file")
        attachment_id = self._upload(path, atype, mime)
        result = self._request("POST", f"{self._page_id}/messages", json={
            "recipient": {"id": customer.external_id},
            "messaging_type": "RESPONSE",
            "message": {"attachment": {"type": atype, "payload": {
                "attachment_id": attachment_id}}}})
        if caption:  # Messenger has no captions; send as follow-up text
            try:
                self.send_text(customer, caption)
            except Exception:
                log.exception("Attachment sent; caption failed")
        return str(result.get("message_id") or "")

    def _upload(self, path: Path, atype: str, mime: str) -> str:
        with path.open("rb") as fh:
            resp = requests.post(
                f"{self._api}/me/message_attachments",
                headers={"Authorization": f"Bearer {self._token}"},
                data={"message": json.dumps({"attachment": {
                    "type": atype, "payload": {"is_reusable": True}}})},
                files={"filedata": (path.name, fh, mime)},
                timeout=self._timeout)
        if not resp.ok:
            log.error("Meta attachment upload failed: %s %s",
                      resp.status_code, resp.text[:1000])
        resp.raise_for_status()
        attachment_id = resp.json().get("attachment_id")
        if not attachment_id:
            raise ValueError("Meta did not return an attachment ID")
        return str(attachment_id)
