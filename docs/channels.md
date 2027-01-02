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


## Required webhook subscriptions

Subscribe only to what the package reads; everything else is
noise your server has to absorb:

- **WAHA session webhook:** `message.any` and `message.reaction`.
- **Meta app webhook fields:** `messages` and
  `message_reactions`. Fields such as `message_deliveries`,
  `message_reads`, `message_echoes`, `messaging_postbacks`, and
  `feed` are not read by chatbridge.

## Reactions

Reactions are stored per actor (`customer` / `me`) in
`chatbridge_reactions` and come back on
`StoredMessage.reactions` from the read API. Send one with
`chatbridge.send_reaction(customer, message_external_id, "❤️")`;
pass `None` to remove it. Register `@chatbridge.on_reaction` for
incoming reactions.

Setup: subscribe the WAHA session webhook to `message.reaction`
as well as `message.any`, and subscribe the Meta app to the
`message_reactions` field.


## Stickers

Incoming stickers are stored with type `sticker` on both channels
(WhatsApp WebP file downloaded like other media; Messenger sticker
attachment). Sending differs by channel:

```python
# WhatsApp: a WebP file (WAHA does not convert formats)
chatbridge.send_sticker(customer, file_path="sticker.webp")

# Messenger: a sticker_id from Meta's free sticker packs
# (Pages cannot send custom sticker files)
chatbridge.send_sticker(customer, sticker_id="369239263222822")
```


## Debounced batches for agents

Customers often send several short messages in a row. Set
`debounce_seconds` and register `on_messages` to receive the whole
burst once the customer has been quiet for that window
(`debounce_max_seconds`, default 30, caps the total wait):

```python
chatbridge = ChatBridge(..., debounce_seconds=7)

@chatbridge.on_messages
def answer(customer, messages):
    text = "\n".join(m.text for m in messages if m.text)
    reply = agent.run(text)
    chatbridge.send_text(customer, reply)
```

Buffering is per customer in Redis, so the backend URL must be
Redis. `on_message` still fires per message as before.

> **Note:** the 7 seconds is just an example value for
> `debounce_seconds` — set any quiet window you like. The result
> handed to `on_messages` is a **list of `Message` objects** in
> arrival order, together with the `customer` they belong to.

