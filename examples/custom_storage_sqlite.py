"""Full example: chatbridge on your own database (SQLite here).

Implement the Storage methods with your database, pass the
object as ChatBridge(..., storage=...), and the package uses it
for saving, reading, and the idempotent outgoing claim.
"""
import sqlite3
from datetime import datetime

from chatbridge import (Channel, ChatBridge, Conversation, Customer,
                        Direction, Message, MessageType, StoredMessage,
                        WhatsAppWAHA, MessengerMeta)


class SqliteStorage:
    """chatbridge on the project's own SQLite database."""

    def __init__(self, path="chat.db"):
        self.db = sqlite3.connect(path, check_same_thread=False)
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS customers (
                id INTEGER PRIMARY KEY, channel TEXT, external_id TEXT,
                name TEXT, phone TEXT, UNIQUE(channel, external_id));
            CREATE TABLE IF NOT EXISTS messages (
                id INTEGER PRIMARY KEY, channel TEXT, external_id TEXT,
                customer_id INTEGER, direction TEXT, type TEXT, text TEXT,
                media_path TEXT, media_mime TEXT,
                status TEXT DEFAULT 'pending', status_updated_at TEXT,
                provider_id TEXT,
                timestamp TEXT,
                UNIQUE(channel, external_id));
            CREATE TABLE IF NOT EXISTS reactions (
                id INTEGER PRIMARY KEY, channel TEXT,
                message_external_id TEXT, customer_external_id TEXT,
                actor TEXT, emoji TEXT,
                UNIQUE(channel, message_external_id, actor,
                       customer_external_id));
        """)

    def _customer_id(self, customer):
        self.db.execute(
            "INSERT OR IGNORE INTO customers"
            " (channel, external_id, name, phone) VALUES (?, ?, ?, ?)",
            (customer.channel.value, customer.external_id,
             customer.name, customer.phone))
        row = self.db.execute(
            "SELECT id, name, phone FROM customers"
            " WHERE channel = ? AND external_id = ?",
            (customer.channel.value, customer.external_id)).fetchone()
        if (not row[1] and customer.name) or (not row[2] and customer.phone):
            self.db.execute(
                "UPDATE customers SET name = COALESCE(name, ?),"
                " phone = COALESCE(phone, ?) WHERE id = ?",
                (customer.name, customer.phone, row[0]))
        self.db.commit()
        return row[0]

    def save_message(self, message):
        customer_id = self._customer_id(message.customer)
        cursor = self.db.execute(
            "INSERT OR IGNORE INTO messages (channel, external_id,"
            " customer_id, direction, type, text, media_path, media_mime,"
            " timestamp) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (message.channel.value, message.external_id, customer_id,
             message.direction.value, message.type.value, message.text,
             message.media.local_path if message.media else None,
             message.media.mime_type if message.media else None,
             message.timestamp.isoformat()))
        self.db.commit()
        return cursor.rowcount == 1

    def message_exists(self, channel, external_id):
        return self.db.execute(
            "SELECT 1 FROM messages WHERE channel = ? AND external_id = ?",
            (channel.value, external_id)).fetchone() is not None

    def list_conversations(self, limit=50, offset=0):
        rows = self.db.execute("""
            SELECT c.id, c.channel, c.external_id, c.name, c.phone,
                   (SELECT text FROM messages WHERE customer_id = c.id
                    ORDER BY timestamp DESC, id DESC LIMIT 1),
                   MAX(m.timestamp)
            FROM customers c JOIN messages m ON m.customer_id = c.id
            GROUP BY c.id ORDER BY MAX(m.timestamp) DESC"
            " LIMIT ? OFFSET ?", (limit, offset)).fetchall()
        return [Conversation(
            id=r[0],
            customer=Customer(Channel(r[1]), r[2], name=r[3], phone=r[4]),
            last_message=r[5],
            last_message_at=datetime.fromisoformat(r[6])) for r in rows]

    def list_messages(self, conversation_id, limit=50, before_id=None):
        customer = self.get_customer(conversation_id)
        if customer is None:
            return []
        query = ("SELECT id, channel, external_id, direction, type, text,"
                 " status, timestamp FROM messages WHERE customer_id = ?")
        params = [conversation_id]
        if before_id is not None:
            query += " AND id < ?"
            params.append(before_id)
        query += " ORDER BY timestamp DESC, id DESC LIMIT ?"
        params.append(limit)
        rows = self.db.execute(query, params).fetchall()[::-1]
        return [StoredMessage(
            id=r[0], status=r[6],
            message=Message(
                channel=Channel(r[1]), external_id=r[2], customer=customer,
                direction=Direction(r[3]), type=MessageType(r[4]),
                text=r[5], timestamp=datetime.fromisoformat(r[7])))
            for r in rows]

    def get_customer(self, conversation_id):
        row = self.db.execute(
            "SELECT channel, external_id, name, phone FROM customers"
            " WHERE id = ?", (conversation_id,)).fetchone()
        if row is None:
            return None
        return Customer(Channel(row[0]), row[1], name=row[2], phone=row[3])

    def claim_outgoing(self, external_id):
        cursor = self.db.execute(
            "UPDATE messages SET status = 'sending',"
            " status_updated_at = datetime('now')"
            " WHERE external_id = ?"
            " AND status IN ('pending', 'failed')", (external_id,))
        self.db.commit()
        return cursor.rowcount == 1

    def set_provider_id(self, external_id, provider_id):
        self.db.execute(
            "UPDATE messages SET provider_id = ? WHERE external_id = ?",
            (provider_id, external_id))
        self.db.commit()

    def provider_id_for(self, external_id):
        row = self.db.execute(
            "SELECT provider_id FROM messages WHERE external_id = ?",
            (external_id,)).fetchone()
        return (row[0] if row and row[0] else external_id)

    def save_reaction(self, reaction):
        if not reaction.emoji:
            self.db.execute(
                "DELETE FROM reactions WHERE channel = ? AND"
                " message_external_id = ? AND actor = ? AND"
                " customer_external_id = ?",
                (reaction.channel.value, reaction.message_external_id,
                 reaction.actor, reaction.customer_external_id))
        else:
            self.db.execute(
                "INSERT OR REPLACE INTO reactions (channel,"
                " message_external_id, customer_external_id, actor,"
                " emoji) VALUES (?, ?, ?, ?, ?)",
                (reaction.channel.value, reaction.message_external_id,
                 reaction.customer_external_id, reaction.actor,
                 reaction.emoji))
        self.db.commit()

    def list_reactions(self, channel, message_external_ids):
        from chatbridge import Reaction

        grouped = {}
        for row in self.db.execute(
                "SELECT message_external_id, customer_external_id,"
                " actor, emoji FROM reactions WHERE channel = ?",
                (channel.value,)):
            if row[0] in message_external_ids:
                grouped.setdefault(row[0], []).append(Reaction(
                    channel=channel, customer_external_id=row[1],
                    message_external_id=row[0], actor=row[2],
                    emoji=row[3]))
        return grouped

    def set_media_path(self, external_id, media_path, media_mime=None):
        self.db.execute(
            "UPDATE messages SET media_path = ? WHERE external_id = ?",
            (media_path, external_id))
        self.db.commit()

    def set_status(self, external_id, status):
        self.db.execute(
            "UPDATE messages SET status = ?,"
            " status_updated_at = datetime('now')"
            " WHERE external_id = ?", (status, external_id))
        self.db.commit()

    def list_stuck_outgoing(self, older_than_seconds):
        rows = self.db.execute(
            "SELECT m.id, m.channel, m.external_id, m.direction, m.type,"
            " m.text, m.status, m.timestamp, m.customer_id"
            " FROM messages m WHERE m.direction = 'outgoing'"
            " AND m.status = 'sending'"
            " AND m.status_updated_at < datetime('now', ?)",
            (f"-{older_than_seconds} seconds",)).fetchall()
        return [StoredMessage(
            id=r[0], status=r[6],
            message=Message(
                channel=Channel(r[1]), external_id=r[2],
                customer=self.get_customer(r[8]),
                direction=Direction(r[3]), type=MessageType(r[4]),
                text=r[5], timestamp=datetime.fromisoformat(r[7])))
            for r in rows]

    def reset_stuck_outgoing(self, external_id, older_than_seconds):
        cursor = self.db.execute(
            "UPDATE messages SET status = 'failed',"
            " status_updated_at = datetime('now')"
            " WHERE external_id = ? AND status = 'sending'"
            " AND status_updated_at < datetime('now', ?)",
            (external_id, f"-{older_than_seconds} seconds"))
        self.db.commit()
        return cursor.rowcount == 1




chatbridge = ChatBridge(
    channels={
        "whatsapp": WhatsAppWAHA(base_url="http://localhost:3000",
                                 session="default", api_key="...",
                                 webhook_secret="..."),
        "messenger": MessengerMeta(page_id="...", page_token="...",
                                   verify_token="...", app_secret="..."),
    },
    channel_configs={...},  # same kwargs, for the worker
    broker_url="amqp://guest:guest@localhost//",
    backend_url="redis://localhost:6379/0",
    storage=SqliteStorage("chat.db"),   # <-- your database, no database_url
)
