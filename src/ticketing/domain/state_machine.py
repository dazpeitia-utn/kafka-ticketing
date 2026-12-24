"""Allowed status transitions for orders, seats and payments."""

from collections.abc import Mapping
from enum import StrEnum

from ticketing.domain.exceptions import InvalidStateTransitionError


class OrderStatus(StrEnum):
    QUEUED = "QUEUED"  # Accepted by the API, not yet stored in the database.
    REJECTED = "REJECTED"
    PENDING_PAYMENT = "PENDING_PAYMENT"
    PAYMENT_PROCESSING = "PAYMENT_PROCESSING"
    PAYMENT_REVIEW = "PAYMENT_REVIEW"  # We don't know whether the user was charged.
    CONFIRMED = "CONFIRMED"
    PAYMENT_FAILED = "PAYMENT_FAILED"
    EXPIRED = "EXPIRED"


class SeatStatus(StrEnum):
    AVAILABLE = "AVAILABLE"
    HELD = "HELD"
    SOLD = "SOLD"


class PaymentStatus(StrEnum):
    PROCESSING = "PROCESSING"
    SUCCEEDED = "SUCCEEDED"
    DECLINED = "DECLINED"
    UNKNOWN = "UNKNOWN"


class StateMachine[S: StrEnum]:
    def __init__(self, name: str, transitions: Mapping[S, frozenset[S]]) -> None:
        self._name = name
        self._transitions = transitions

    def can(self, current: S, target: S) -> bool:
        return target in self._transitions[current]

    def ensure(self, current: S, target: S) -> None:
        if not self.can(current, target):
            raise InvalidStateTransitionError(self._name, current, target)

    def is_terminal(self, status: S) -> bool:
        return not self._transitions[status]


ORDER_MACHINE = StateMachine[OrderStatus](
    "order",
    {
        OrderStatus.QUEUED: frozenset({OrderStatus.PENDING_PAYMENT, OrderStatus.REJECTED}),
        OrderStatus.PENDING_PAYMENT: frozenset(
            {OrderStatus.PAYMENT_PROCESSING, OrderStatus.EXPIRED}
        ),
        # No EXPIRED here: a seat is never released while its charge is in flight.
        OrderStatus.PAYMENT_PROCESSING: frozenset(
            {OrderStatus.CONFIRMED, OrderStatus.PAYMENT_FAILED, OrderStatus.PAYMENT_REVIEW}
        ),
        # Back to PAYMENT_PROCESSING when an operator replays the payment.
        OrderStatus.PAYMENT_REVIEW: frozenset(
            {OrderStatus.CONFIRMED, OrderStatus.PAYMENT_FAILED, OrderStatus.PAYMENT_PROCESSING}
        ),
        OrderStatus.CONFIRMED: frozenset(),
        OrderStatus.REJECTED: frozenset(),
        OrderStatus.PAYMENT_FAILED: frozenset(),
        OrderStatus.EXPIRED: frozenset(),
    },
)

SEAT_MACHINE = StateMachine[SeatStatus](
    "seat",
    {
        SeatStatus.AVAILABLE: frozenset({SeatStatus.HELD}),
        SeatStatus.HELD: frozenset({SeatStatus.AVAILABLE, SeatStatus.SOLD}),
        SeatStatus.SOLD: frozenset(),
    },
)

PAYMENT_MACHINE = StateMachine[PaymentStatus](
    "payment",
    {
        PaymentStatus.PROCESSING: frozenset(
            {PaymentStatus.SUCCEEDED, PaymentStatus.DECLINED, PaymentStatus.UNKNOWN}
        ),
        PaymentStatus.UNKNOWN: frozenset(
            {PaymentStatus.SUCCEEDED, PaymentStatus.DECLINED, PaymentStatus.PROCESSING}
        ),
        PaymentStatus.SUCCEEDED: frozenset(),
        PaymentStatus.DECLINED: frozenset(),
    },
)

# Statuses that occupy the seat. The partial unique indexes in PostgreSQL use the same set.
ACTIVE_ORDER_STATUSES = frozenset(
    {
        OrderStatus.PENDING_PAYMENT,
        OrderStatus.PAYMENT_PROCESSING,
        OrderStatus.PAYMENT_REVIEW,
        OrderStatus.CONFIRMED,
    }
)
