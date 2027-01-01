"""chatbridge: WhatsApp (WAHA) + Messenger (Meta) behind one clean
interface, PostgreSQL storage, Celery task queue (RabbitMQ + Redis)."""
from .channels.messenger import MessengerMeta
from .channels.whatsapp import WhatsAppWAHA
from .core.models import Channel, Customer, Direction, Message, MessageType
from .kit import ChatBridge

__all__ = ["ChatBridge", "WhatsAppWAHA", "MessengerMeta", "Channel",
           "Customer", "Direction", "Message", "MessageType"]
__version__ = "0.1.0"
