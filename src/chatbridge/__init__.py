"""chatbridge: WhatsApp (WAHA) + Messenger (Meta) behind one clean
interface, PostgreSQL storage, Celery task queue (RabbitMQ + Redis)."""
from .channels.messenger import MessengerMeta
from .channels.whatsapp import WhatsAppWAHA
from .core.errors import PermanentSendError
from .core.interfaces import CustomerLock, Storage
from .core.contracts import (Conversation, Customer, Message,
                             Reaction, StoredMessage)
from .core.enums import Channel, Direction, MessageType
from .kit import ChatBridge
from .services.voice import VoiceAttachment, VoiceConversionError, create_voice_attachment

__all__ = ["ChatBridge", "WhatsAppWAHA", "MessengerMeta", "Channel",
           "Customer", "Direction", "Message", "MessageType",
           "Conversation", "StoredMessage", "Reaction", "Storage", "CustomerLock",
           "VoiceAttachment", "VoiceConversionError", "PermanentSendError",
           "create_voice_attachment"]
__version__ = "0.3.3"
