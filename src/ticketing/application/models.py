"""Data the use cases exchange with adapters. None of it holds business rules."""

from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Self
from uuid import UUID

from ticketing.domain.entities import Order, Seat, UserRole
from ticketing.domain.state_machine import OrderStatus, SeatStatus
from ticketing.domain.value_objects import Email, EventId, OrderId, SeatId, UserId


@dataclass(frozen=True, slots=True, kw_only=True)
class Identity:
    """The user behind a request, as their token describes them."""

    user_id: UserId
    role: UserRole
    # Version of the account when the token was issued. Guests have no account and use 0.
    version: int

    @property
    def is_guest(self) -> bool:
        return self.version == 0


@dataclass(frozen=True, slots=True, kw_only=True)
class Account:
    user_id: UserId
    email: Email | None
    role: UserRole


@dataclass(frozen=True, slots=True, kw_only=True)
class Session:
    token: str
    expires_at: datetime
    account: Account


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

    @classmethod
    def of(cls, order: Order) -> Self:
        return cls(
            order_id=order.id,
            user_id=order.user_id,
            event_id=order.event_id,
            seat_id=order.seat_id,
            status=order.status,
            reason=order.failure_reason,
            expires_at=order.expires_at,
            updated_at=order.updated_at,
            version=order.version,
        )


@dataclass(frozen=True, slots=True, kw_only=True)
class OrderSummary:
    """An order with what a buyer needs to recognize it in a list."""

    order: OrderView
    event_name: str
    event_starts_at: datetime
    seat_label: str
    amount_cents: int
    idempotency_key: str
    created_at: datetime


@dataclass(frozen=True, slots=True, kw_only=True)
class SeatView:
    """What the seat map shows about a seat."""

    seat_id: SeatId
    event_id: EventId
    label: str
    price_cents: int
    status: SeatStatus
    version: int

    @classmethod
    def of(cls, seat: Seat) -> Self:
        return cls(
            seat_id=seat.id,
            event_id=seat.event_id,
            label=seat.label,
            price_cents=seat.price.cents,
            status=seat.status,
            version=seat.version,
        )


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
