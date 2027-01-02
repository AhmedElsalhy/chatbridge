# Channels

## WhatsApp (WAHA)

- Subscribe the WAHA webhook to **`message.any` only**. Other events
  (acks, presence, session status) are filtered before queueing
  anyway, but not subscribing saves the requests entirely.
- WAHA signs webhooks with HMAC-SHA512 in the `X-Webhook-Hmac`
  header; the raw body is read before JSON parsing so signatures
  verify. Set the same key as `webhook_secret`.
- Chats may arrive with `@lid` ids; chatbridge resolves them to phone
  numbers via WAHA's LIDs API when the number is known to the
  account, and backfills name/phone on the customer row when learned.
- Sender names arrive in `notifyName` or `pushName`; both are read,
  incoming messages only.
- Group, newsletter, broadcast, and status traffic is ignored.
- Your own messages sent from the phone are stored as outgoing;
  self-chat is ignored.

## Messenger (Meta)

- Meta tokens travel in the `Authorization` header, never in URLs.
- Webhooks are verified with `X-Hub-Signature-256` against your app
  secret; echoes of your own sends are dropped before queueing.
- Profile names are gated behind Advanced Access for ordinary
  customers; chatbridge falls back to the conversation participant
  name.
- Media is limited to 20 MB by Meta.

## Adding a channel

Implement `ChannelAdapter` (`parse_webhook`, `verify_webhook`,
`send_text`, `send_media`, and optionally `is_relevant` for the
pre-queue filter). The handler, storage, and tasks never change.
