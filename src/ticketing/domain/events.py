"""Messages that describe something that already happened."""

from dataclasses import dataclass, field
from datetime import datetime
from uuid import UUID, uuid4

from ticketing.domain.state_machine import OrderStatus, SeatStatus
from ticketing.domain.value_objects import EventId, OrderId, SeatId, UserId, require_aware


@dataclass(frozen=True, slots=True, kw_only=True)
class Message:
    """Base for events and commands. Consumers deduplicate by ``message_id``.

    It is not called ``event_id`` because that name belongs to the concert or show.
    """

    occurred_at: datetime
    message_id: UUID = field(default_factory=uuid4)

    def __post_init__(self) -> None:
        require_aware(self.occurred_at)


@dataclass(frozen=True, slots=True, kw_only=True)
class OrderStatusChanged(Message):
    order_id: OrderId
    user_id: UserId
    event_id: EventId
    seat_id: SeatId
    previous_status: OrderStatus
    status: OrderStatus
    reason: str | None
    expires_at: datetime | None
    version: int


@dataclass(frozen=True, slots=True, kw_only=True)
class SeatStateChanged(Message):
    """Full seat state, so a compacted topic needs only the latest message per seat."""

    seat_id: SeatId
    event_id: EventId
    label: str
    price_cents: int
    status: SeatStatus
    version: int


type DomainEvent = OrderStatusChanged | SeatStateChanged
