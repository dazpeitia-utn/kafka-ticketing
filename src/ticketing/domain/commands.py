"""Messages that ask a worker to do something."""

from dataclasses import dataclass

from ticketing.domain.events import Message
from ticketing.domain.value_objects import EventId, IdempotencyKey, OrderId, SeatId, UserId


@dataclass(frozen=True, slots=True, kw_only=True)
class RequestReservation(Message):
    order_id: OrderId
    user_id: UserId
    event_id: EventId
    seat_id: SeatId
    idempotency_key: IdempotencyKey


@dataclass(frozen=True, slots=True, kw_only=True)
class RequestPayment(Message):
    order_id: OrderId
    user_id: UserId


type Command = RequestReservation | RequestPayment
