"""Transactional storage.

Lock the order before its seat. Using one order everywhere prevents deadlocks.

``save`` raises ``ConcurrentUpdateError`` if the row changed after it was loaded. Connection
problems and deadlocks surface as ``StorageUnavailableError``.
"""

from collections.abc import Sequence
from datetime import datetime
from types import TracebackType
from typing import Protocol, Self
from uuid import UUID

from ticketing.application.models import DeadLetter, DeadLetterStatus, OrderSummary
from ticketing.application.ports.messaging import Outbox
from ticketing.domain.entities import Order, Payment, Seat, TicketedEvent, User
from ticketing.domain.value_objects import Email, EventId, OrderId, SeatId, UserId


class EventRepository(Protocol):
    async def add(self, event: TicketedEvent) -> None: ...

    async def get(self, event_id: EventId) -> TicketedEvent | None: ...

    async def list_by_date(self, limit: int) -> Sequence[TicketedEvent]:
        """Return the events that start first."""
        ...


class SeatRepository(Protocol):
    async def add_all(self, new_seats: Sequence[Seat]) -> None: ...

    async def list_by_event(self, event_id: EventId) -> Sequence[Seat]: ...

    async def get(self, seat_id: SeatId) -> Seat | None: ...

    async def get_for_update(self, seat_id: SeatId) -> Seat | None:
        """Load the seat and lock its row until the transaction ends."""
        ...

    async def save(self, seat: Seat) -> None: ...


class OrderRepository(Protocol):
    async def get(self, order_id: OrderId) -> Order | None: ...

    async def get_for_update(self, order_id: OrderId) -> Order | None:
        """Load the order and lock its row until the transaction ends."""
        ...

    async def list_by_user(self, user_id: UserId, limit: int) -> Sequence[OrderSummary]:
        """Return the newest orders of the user first."""
        ...

    async def list_in_review(self, limit: int) -> Sequence[OrderSummary]:
        """Return the orders in ``PAYMENT_REVIEW``, those that wait the longest first."""
        ...

    async def lock_expired(self, now: datetime, limit: int) -> Sequence[Order]:
        """Lock unpaid orders whose hold ran out, skipping rows locked by others."""
        ...

    async def add(self, order: Order) -> None:
        """Insert the order.

        Raise ``OrderAlreadyExistsError`` if this order is already stored, or
        ``ActiveOrderExistsError`` if the user or the seat has another active one. The
        transaction stays usable in both cases, so the caller can store a rejection.
        """
        ...

    async def save(self, order: Order) -> None: ...


class PaymentRepository(Protocol):
    async def get_by_order(self, order_id: OrderId) -> Payment | None: ...

    async def add(self, payment: Payment) -> None: ...

    async def save(self, payment: Payment) -> None:
        """Raise ``GatewayReferenceUsedError`` if another payment has its gateway reference."""
        ...


class UserRepository(Protocol):
    async def get(self, user_id: UserId) -> User | None: ...

    async def get_by_email(self, email: Email) -> User | None: ...

    async def add(self, user: User) -> None:
        """Raise ``EmailTakenError`` if another account uses the email."""
        ...

    async def save(self, user: User) -> None: ...


class Inbox(Protocol):
    async def register(self, consumer_group: str, message_id: UUID) -> bool:
        """Record the message. Return ``False`` if this group already processed it."""
        ...


class DeadLetterRepository(Protocol):
    async def add(self, dead_letter: DeadLetter) -> None:
        """Store the message. Do nothing if its topic, partition and offset are known."""
        ...

    async def get_for_update(self, dead_letter_id: UUID) -> DeadLetter | None: ...

    async def list_by_status(self, status: DeadLetterStatus, limit: int) -> Sequence[DeadLetter]:
        """Return the oldest messages first."""
        ...

    async def set_status(self, dead_letter_id: UUID, status: DeadLetterStatus) -> None: ...


class UnitOfWork(Protocol):
    """One database transaction. Leaving the block without ``commit`` rolls it back."""

    @property
    def events(self) -> EventRepository: ...

    @property
    def seats(self) -> SeatRepository: ...

    @property
    def orders(self) -> OrderRepository: ...

    @property
    def payments(self) -> PaymentRepository: ...

    @property
    def users(self) -> UserRepository: ...

    @property
    def inbox(self) -> Inbox: ...

    @property
    def outbox(self) -> Outbox: ...

    @property
    def dead_letters(self) -> DeadLetterRepository: ...

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None: ...

    async def commit(self) -> None: ...


class UnitOfWorkFactory(Protocol):
    def __call__(self) -> UnitOfWork: ...
