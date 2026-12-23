from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from ticketing.domain.entities import Order, Seat
from ticketing.domain.value_objects import EventId, IdempotencyKey, Money, SeatId, UserId

HOLD = timedelta(seconds=120)


@pytest.fixture
def now() -> datetime:
    return datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


@pytest.fixture
def seat() -> Seat:
    return Seat(id=SeatId(uuid4()), event_id=EventId(uuid4()), label="A-1", price=Money(5_000))


@pytest.fixture
def order(seat: Seat, now: datetime) -> Order:
    """An order waiting for payment, with its creation event already pulled."""
    order = Order.reserve(
        user_id=UserId(uuid4()),
        seat=seat,
        idempotency_key=IdempotencyKey("key-1"),
        now=now,
        hold_for=HOLD,
    )
    order.pull_events()
    return order
