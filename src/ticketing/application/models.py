"""Data the use cases exchange with adapters. None of it holds business rules."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from ticketing.domain.state_machine import OrderStatus
from ticketing.domain.value_objects import EventId, OrderId, SeatId, UserId


@dataclass(frozen=True, slots=True, kw_only=True)
class OrderView:
    """What the API shows about an order. ``version`` is 0 while it is queued."""

    order_id: OrderId
    user_id: UserId
    event_id: EventId
    seat_id: SeatId
    status: OrderStatus
    reason: str | None
    expires_at: datetime | None
    updated_at: datetime
    version: int


@dataclass(frozen=True, slots=True)
class ChargeApproved:
    gateway_ref: str


@dataclass(frozen=True, slots=True)
class ChargeDeclined:
    reason: str


type ChargeResult = ChargeApproved | ChargeDeclined


class DeadLetterStatus(StrEnum):
    PENDING = "PENDING"
    REPLAYED = "REPLAYED"
    DISCARDED = "DISCARDED"


@dataclass(frozen=True, slots=True, kw_only=True)
class DeadLetter:
    """A failed message, kept as raw bytes because it may be unreadable."""

    id: UUID
    message_id: UUID | None
    original_topic: str
    original_partition: int
    original_offset: int
    key: bytes | None
    payload: bytes | None
    headers: dict[str, str]
    error_type: str
    error_message: str | None
    retry_count: int
    status: DeadLetterStatus
    created_at: datetime
