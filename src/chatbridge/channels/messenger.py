"""Facebook Messenger channel adapter backed by the Meta Graph API.

Verifies webhook signatures, ignores echo events, resolves customer
names, and sends text and media. The Page token travels in the
Authorization header, never in a URL.
"""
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

from ..core.errors import PermanentSendError
from ..core.interfaces import ChannelAdapter
from ..services.cache import TtlCache
from ..core.contracts import Customer, Media, Message, Reaction
from ..core.enums import Channel, Direction, MessageType

log = logging.getLogger(__name__)

MAX_MEDIA_SIZE = 20 * 1024 * 1024
_ATTACHMENT_TYPES = {"image": MessageType.IMAGE, "video": MessageType.VIDEO,
                     "audio": MessageType.AUDIO, "file": MessageType.DOCUMENT,
                     "sticker": MessageType.STICKER}


_PERMANENT_META_CODES = {
    190: "token_expired",
    551: "customer_unavailable",
    100: "invalid_request",
    200: "permission_denied",
}


def _raise_for_meta_error(resp) -> None:
    """Raise PermanentSendError for Meta errors retrying cannot fix."""
    if resp.ok:
        return
    try:
        error = (resp.json() or {}).get("error") or {}
    except ValueError:
        error = {}
    code = error.get("code")
    subcode = error.get("error_subcode")
    detail = error.get("message") or resp.text[:500]
    if code == 10 and subcode == 2018278:
        raise PermanentSendError("outside_24h_window", detail)
    if code in _PERMANENT_META_CODES:
        raise PermanentSendError(_PERMANENT_META_CODES[code], detail)
    resp.raise_for_status()


class MessengerMeta(ChannelAdapter):
    """Messenger channel adapter using the Meta Graph API."""
    channel = Channel.MESSENGER

    def __init__(self, page_id: str, page_token: str,
                 app_secret: str | None = None, verify_token: str | None = None,
                 api_version: str = "v26.0", timeout: int = 30) -> None:
        """Store the Page credentials and Graph API settings."""
        self._page_id = page_id
        self._token = page_token
        self._secret = app_secret
        self.verify_token = verify_token
        self._api = f"https://graph.facebook.com/{api_version}"
        self._timeout = timeout
        self._name_cache = TtlCache()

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

    def is_relevant(self, payload: dict) -> bool:
        """Payloads holding a non-echo message or a reaction."""
        for entry in payload.get("entry") or []:
            for item in entry.get("messaging") or []:
                data = item.get("message") or {}
                if data.get("mid") and not data.get("is_echo"):
                    return True
                if (item.get("reaction") or {}).get("mid"):
                    return True
        return False

    def parse_reactions(self, payload: dict) -> list[Reaction]:
        """Extract reactions from message_reactions webhook events.

        Subscribe the app to the message_reactions field; an
        unreact action carries no emoji and removes the reaction."""
        reactions: list[Reaction] = []
        for entry in payload.get("entry") or []:
            for item in entry.get("messaging") or []:
                data = item.get("reaction") or {}
                psid = (item.get("sender") or {}).get("id")
                if not psid or not data.get("mid"):
                    continue
                emoji = data.get("emoji") if data.get(
                    "action") == "react" else None
                reactions.append(Reaction(
                    channel=self.channel,
                    customer_external_id=str(psid),
                    message_external_id=str(data["mid"]),
                    actor="customer", emoji=emoji))
        return reactions

    def send_reaction(self, customer: Customer,
                      message_external_id: str,
                      emoji: str | None) -> None:
        """Attach an emoji to a message; None removes it."""
        payload = {"message_id": message_external_id}
        if emoji:
            payload["reaction"] = emoji
        self._request("POST", f"{self._page_id}/messages", json={
            "recipient": {"id": customer.external_id},
            "sender_action": "react" if emoji else "unreact",
            "payload": payload})

    def parse_webhook(self, payload: dict) -> list[Message]:
        """Convert a Messenger webhook payload into normalized messages."""
        messages: list[Message] = []
        for entry in payload.get("entry") or []:
            for item in entry.get("messaging") or []:
                message = self._parse_item(item)
                if message:
                    messages.append(message)
        return messages

    def _parse_item(self, item: dict) -> Message | None:
        """Convert one Messenger event into a message, or None to ignore it."""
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
        """Convert a Messenger millisecond timestamp to UTC."""
        try:
            return datetime.fromtimestamp(float(value) / 1000, tz=timezone.utc)
        except (TypeError, ValueError, OverflowError, OSError):
            return datetime.now(timezone.utc)

    @staticmethod
    def _attachment(data: dict) -> tuple[Media | None, MessageType]:
        """Extract the first supported attachment from a Messenger event."""
        attachments = data.get("attachments") or []
        if not attachments:
            return None, MessageType.TEXT
        first = attachments[0] if isinstance(attachments[0], dict) else {}
        mtype = _ATTACHMENT_TYPES.get(first.get("type"))
        payload = first.get("payload") or {}
        if payload.get("sticker_id") or data.get("sticker_id"):
            mtype = MessageType.STICKER
        url = payload.get("url")
        if not mtype or not url:
            return None, MessageType.TEXT
        filename = Path(unquote(urlparse(url).path)).name or None
        return Media(type=mtype, url=url, filename=filename,
                     mime_type=mimetypes.guess_type(filename or "")[0]), mtype

    def _customer_name(self, psid: str) -> str | None:
        """Cached wrapper: one lookup per customer per hour."""
        if self._name_cache.has(psid):
            return self._name_cache.get(psid)
        name = self._lookup_customer_name(psid)
        self._name_cache.set(psid, name)
        return name

    def _lookup_customer_name(self, psid: str) -> str | None:
        """Resolve a customer's name.

        The profile API is tried first; when Meta gates those fields
        behind Advanced Access, the conversation participant name is
        used as a fallback.
        """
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
        """Call the Graph API and return its JSON response."""
        resp = requests.request(
            method, f"{self._api}/{endpoint.lstrip('/')}",
            headers={"Authorization": f"Bearer {self._token}"},
            timeout=self._timeout, **kwargs)
        if not resp.ok:
            log.error("Meta Graph %s %s failed: %s %s", method, endpoint,
                      resp.status_code, resp.text[:1000])
        _raise_for_meta_error(resp)
        return resp.json() if resp.text.strip() else {}

    def send_text(self, customer: Customer, text: str) -> str:
        """Send a text message and return the Messenger message id."""
        result = self._request("POST", f"{self._page_id}/messages", json={
            "recipient": {"id": customer.external_id},
            "message": {"text": text}, "messaging_type": "RESPONSE"})
        return str(result.get("message_id") or "")

    def send_sticker(self, customer: Customer,
                     file_path: str | Path | None = None,
                     sticker_id: str | None = None) -> str:
        """Send a sticker by id; return the Messenger message id.

        Meta only lets Pages send stickers from its free packs,
        one per message, inside the 24-hour window. Custom image
        files go through send_media as ordinary images."""
        if not sticker_id:
            raise ValueError(
                "Messenger stickers need a sticker_id from Meta's "
                "free sticker packs")
        result = self._request("POST", f"{self._page_id}/messages", json={
            "recipient": {"id": customer.external_id},
            "messaging_type": "RESPONSE",
            "message": {"attachment": {"type": "sticker", "payload": {
                "sticker_id": str(sticker_id)}}}})
        return str(result.get("message_id") or "")

    def send_media(self, customer: Customer, file_path: str | Path,
                   caption: str | None = None) -> str:
        """Upload and send a media file; return the Messenger message id."""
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
        """Upload a reusable Messenger attachment and return its id."""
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
        _raise_for_meta_error(resp)
        attachment_id = resp.json().get("attachment_id")
        if not attachment_id:
            raise ValueError("Meta did not return an attachment ID")
        return str(attachment_id)
