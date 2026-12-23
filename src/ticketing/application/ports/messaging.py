"""Outgoing messages. Adapters choose the topic and key for each message type."""

from typing import Protocol

from ticketing.application.models import DeadLetter
from ticketing.domain.events import Message


class EventPublisher(Protocol):
    """Publishes straight to the broker.

    Only for messages with no database change behind them, such as a new booking request.
    Everything else goes through ``Outbox``.
    """

    async def publish(self, message: Message) -> None:
        """Return once the broker acknowledges. Raise ``MessagePublishError`` otherwise."""
        ...


class Outbox(Protocol):
    """Stores messages in the current transaction. A relay publishes them later."""

    async def add(self, message: Message) -> None: ...


class DeadLetterReplayer(Protocol):
    async def replay(self, dead_letter: DeadLetter) -> None:
        """Send the message to its original topic, keeping its key and message id."""
        ...
