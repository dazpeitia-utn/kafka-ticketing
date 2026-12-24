"""Entities that enforce the booking rules.

Each change bumps ``version`` and records an event. Consumers use the version to ignore
messages that arrive late or out of order.
"""

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from enum import StrEnum
from typing import Self

from ticketing.domain.events import OrderStatusChanged, SeatStateChanged
from ticketing.domain.exceptions import (
    InvalidStateTransitionError,
    InvalidValueError,
    ReservationExpiredError,
    ReservationNotExpiredError,
)
from ticketing.domain.state_machine import (
    ACTIVE_ORDER_STATUSES,
    ORDER_MACHINE,
    PAYMENT_MACHINE,
    SEAT_MACHINE,
    OrderStatus,
    PaymentStatus,
    SeatStatus,
)
from ticketing.domain.value_objects import (
    Email,
    EventId,
    IdempotencyKey,
    Money,
    OrderId,
    PaymentId,
    SeatId,
    UserId,
    derive_order_id,
    derive_payment_id,
    require_aware,
)


class RejectionReason(StrEnum):
    SEAT_UNAVAILABLE = "SEAT_UNAVAILABLE"
    ACTIVE_ORDER_EXISTS = "ACTIVE_ORDER_EXISTS"


@dataclass(frozen=True, slots=True, kw_only=True)
class TicketedEvent:
    """A concert, match or show with seats for sale."""

    id: EventId
    name: str
    starts_at: datetime

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise InvalidValueError("event name cannot be blank")
        require_aware(self.starts_at)


@dataclass(slots=True, kw_only=True)
class Seat:
    id: SeatId
    event_id: EventId
    label: str
    price: Money
    status: SeatStatus = SeatStatus.AVAILABLE
    version: int = 0
    _events: list[SeatStateChanged] = field(default_factory=list, repr=False, compare=False)

    @property
    def is_available(self) -> bool:
        return self.status is SeatStatus.AVAILABLE

    def announce(self, now: datetime) -> None:
        """Record the current state of a new seat, so consumers learn that it exists."""
        self._record_state(now)

    def hold(self, now: datetime) -> None:
        self._move_to(SeatStatus.HELD, now)

    def release(self, now: datetime) -> None:
        self._move_to(SeatStatus.AVAILABLE, now)

    def sell(self, now: datetime) -> None:
        self._move_to(SeatStatus.SOLD, now)

    def pull_events(self) -> list[SeatStateChanged]:
        """Return the pending events and clear them."""
        events, self._events = self._events, []
        return events

    def _move_to(self, target: SeatStatus, now: datetime) -> None:
        require_aware(now)
        SEAT_MACHINE.ensure(self.status, target)
        self.status = target
        self.version += 1
        self._record_state(now)

    def _record_state(self, now: datetime) -> None:
        self._events.append(
            SeatStateChanged(
                occurred_at=now,
                seat_id=self.id,
                event_id=self.event_id,
                label=self.label,
                price_cents=self.price.cents,
                status=self.status,
                version=self.version,
            )
        )


@dataclass(slots=True, kw_only=True)
class Order:
    """Purchase of one seat by one user. Create it with ``reserve`` or ``reject``."""

    id: OrderId
    user_id: UserId
    event_id: EventId
    seat_id: SeatId
    idempotency_key: IdempotencyKey
    amount: Money
    status: OrderStatus
    created_at: datetime
    updated_at: datetime
    expires_at: datetime | None = None
    failure_reason: str | None = None
    version: int = 0
    _events: list[OrderStatusChanged] = field(default_factory=list, repr=False, compare=False)

    @classmethod
    def reserve(
        cls,
        *,
        user_id: UserId,
        seat: Seat,
        idempotency_key: IdempotencyKey,
        now: datetime,
        hold_for: timedelta,
    ) -> Self:
        """Create an order that is waiting for payment. The caller must also hold the seat."""
        if hold_for <= timedelta(0):
            raise InvalidValueError("hold duration must be positive")
        order = cls._queued(user_id, seat, idempotency_key, now)
        order.expires_at = now + hold_for
        order._move_to(OrderStatus.PENDING_PAYMENT, now)
        return order

    @classmethod
    def reject(
        cls,
        *,
        user_id: UserId,
        seat: Seat,
        idempotency_key: IdempotencyKey,
        now: datetime,
        reason: RejectionReason,
    ) -> Self:
        order = cls._queued(user_id, seat, idempotency_key, now)
        order._move_to(OrderStatus.REJECTED, now, reason)
        return order

    @classmethod
    def _queued(
        cls, user_id: UserId, seat: Seat, idempotency_key: IdempotencyKey, now: datetime
    ) -> Self:
        require_aware(now)
        return cls(
            id=derive_order_id(user_id, idempotency_key),
            user_id=user_id,
            event_id=seat.event_id,
            seat_id=seat.id,
            idempotency_key=idempotency_key,
            amount=seat.price,
            status=OrderStatus.QUEUED,
            created_at=now,
            updated_at=now,
        )

    @property
    def is_active(self) -> bool:
        return self.status in ACTIVE_ORDER_STATUSES

    def hold_has_expired(self, now: datetime) -> bool:
        require_aware(now)
        return self.expires_at is not None and now >= self.expires_at

    def start_payment(self, now: datetime) -> None:
        """Freeze the hold. From here on the order can no longer expire."""
        ORDER_MACHINE.ensure(self.status, OrderStatus.PAYMENT_PROCESSING)
        if self.hold_has_expired(now):
            raise ReservationExpiredError(f"order {self.id} expired at {self.expires_at}")
        self._move_to(OrderStatus.PAYMENT_PROCESSING, now)

    def resume_payment(self, now: datetime) -> None:
        """Charge again an order in review. Nobody can resolve it by hand meanwhile."""
        if self.status is not OrderStatus.PAYMENT_REVIEW:
            raise InvalidStateTransitionError("order", self.status, OrderStatus.PAYMENT_PROCESSING)
        self._move_to(OrderStatus.PAYMENT_PROCESSING, now)

    def confirm(self, now: datetime) -> None:
        self._move_to(OrderStatus.CONFIRMED, now)

    def fail_payment(self, reason: str, now: datetime) -> None:
        self._move_to(OrderStatus.PAYMENT_FAILED, now, reason)

    def send_to_review(self, reason: str, now: datetime) -> None:
        """The charge outcome is unknown, so the seat stays held."""
        self._move_to(OrderStatus.PAYMENT_REVIEW, now, reason)

    def expire(self, now: datetime) -> None:
        ORDER_MACHINE.ensure(self.status, OrderStatus.EXPIRED)
        if not self.hold_has_expired(now):
            raise ReservationNotExpiredError(f"order {self.id} is valid until {self.expires_at}")
        self._move_to(OrderStatus.EXPIRED, now)

    def pull_events(self) -> list[OrderStatusChanged]:
        """Return the pending events and clear them."""
        events, self._events = self._events, []
        return events

    def _move_to(self, target: OrderStatus, now: datetime, reason: str | None = None) -> None:
        require_aware(now)
        ORDER_MACHINE.ensure(self.status, target)
        previous, self.status = self.status, target
        self.failure_reason = reason
        self.updated_at = now
        self.version += 1
        self._events.append(
            OrderStatusChanged(
                occurred_at=now,
                order_id=self.id,
                user_id=self.user_id,
                event_id=self.event_id,
                seat_id=self.seat_id,
                previous_status=previous,
                status=target,
                reason=reason,
                expires_at=self.expires_at,
                version=self.version,
            )
        )


@dataclass(slots=True, kw_only=True)
class Payment:
    """The only payment of an order. Every retry reuses its id."""

    id: PaymentId
    order_id: OrderId
    amount: Money
    status: PaymentStatus = PaymentStatus.PROCESSING
    gateway_ref: str | None = None
    attempts: int = 0

    @classmethod
    def start(cls, order: Order) -> Self:
        return cls(id=derive_payment_id(order.id), order_id=order.id, amount=order.amount)

    @property
    def is_settled(self) -> bool:
        return PAYMENT_MACHINE.is_terminal(self.status)

    def register_attempt(self) -> None:
        """Count a call to the gateway. A settled payment must not be charged again."""
        PAYMENT_MACHINE.ensure(self.status, PaymentStatus.SUCCEEDED)
        self.attempts += 1

    def succeed(self, gateway_ref: str) -> None:
        self._move_to(PaymentStatus.SUCCEEDED)
        self.gateway_ref = gateway_ref

    def decline(self) -> None:
        self._move_to(PaymentStatus.DECLINED)

    def resume(self) -> None:
        self._move_to(PaymentStatus.PROCESSING)

    def mark_unknown(self) -> None:
        self._move_to(PaymentStatus.UNKNOWN)

    def _move_to(self, target: PaymentStatus) -> None:
        PAYMENT_MACHINE.ensure(self.status, target)
        self.status = target


class UserRole(StrEnum):
    BUYER = "BUYER"
    ORGANIZER = "ORGANIZER"
    OPERATOR = "OPERATOR"


@dataclass(slots=True, kw_only=True)
class User:
    """``version`` changes with the role or password, which ends the old staff sessions."""

    id: UserId
    email: Email
    password_hash: str = field(repr=False)
    role: UserRole
    version: int = 1

    def replace_access(self, password_hash: str, role: UserRole) -> None:
        self.password_hash = password_hash
        self.role = role
        self.version += 1
