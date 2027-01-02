"""Reactions: parsing both channels, storage, read API."""
from chatbridge import Channel, Customer, Message, Reaction
from chatbridge.channels.messenger import MessengerMeta
from chatbridge.channels.whatsapp import WhatsAppWAHA
from chatbridge.storage.postgres import PostgresStorage


def test_whatsapp_reaction_event_parses():
    """WAHA message.reaction becomes a customer Reaction."""
    adapter = WhatsAppWAHA("http://localhost:3000", "default", "key")
    payload = {"event": "message.reaction", "payload": {
        "from": "2010@c.us", "fromMe": False,
        "reaction": {"text": "❤️", "messageId": "false_2010@c.us_ABC"}}}
    assert adapter.is_relevant(payload)
    (reaction,) = adapter.parse_reactions(payload)
    assert reaction.emoji == "❤️"
    assert reaction.actor == "customer"
    assert reaction.message_external_id == "false_2010@c.us_ABC"
    payload["payload"]["reaction"]["text"] = ""
    assert adapter.parse_reactions(payload)[0].emoji is None


def test_messenger_reaction_event_parses():
    """Meta message_reactions react/unreact become Reactions."""
    adapter = MessengerMeta("page", "token")
    payload = {"entry": [{"messaging": [{
        "sender": {"id": "123"},
        "reaction": {"mid": "m_1", "action": "react",
                     "emoji": "👍"}}]}]}
    assert adapter.is_relevant(payload)
    (reaction,) = adapter.parse_reactions(payload)
    assert (reaction.emoji, reaction.actor) == ("👍", "customer")
    payload["entry"][0]["messaging"][0]["reaction"] = {
        "mid": "m_1", "action": "unreact"}
    assert adapter.parse_reactions(payload)[0].emoji is None


def test_reactions_store_replace_remove_and_read(tmp_path):
    """One reaction per actor; read API attaches them to messages."""
    storage = PostgresStorage(f"sqlite:///{tmp_path}/t.db")
    customer = Customer(Channel.WHATSAPP, "2010@c.us")
    storage.save_message(Message(
        channel=Channel.WHATSAPP, external_id="m1", customer=customer,
        direction=__import__("chatbridge").Direction.INCOMING,
        text="hi"))
    storage.save_reaction(Reaction(
        Channel.WHATSAPP, "2010@c.us", "m1", "customer", "❤️"))
    storage.save_reaction(Reaction(
        Channel.WHATSAPP, "2010@c.us", "m1", "customer", "👍"))
    storage.save_reaction(Reaction(
        Channel.WHATSAPP, "2010@c.us", "m1", "me", "🙏"))
    (stored,) = storage.list_messages(1)
    assert {(r.actor, r.emoji) for r in stored.reactions} == {
        ("customer", "👍"), ("me", "🙏")}
    storage.save_reaction(Reaction(
        Channel.WHATSAPP, "2010@c.us", "m1", "customer", None))
    (stored,) = storage.list_messages(1)
    assert [(r.actor, r.emoji) for r in stored.reactions] == [
        ("me", "🙏")]
