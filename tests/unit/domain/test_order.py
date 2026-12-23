from datetime import datetime, timedelta
from uuid import uuid4

import pytest

from ticketing.domain.entities import Order, RejectionReason, Seat
from ticketing.domain.exceptions import (
    InvalidStateTransitionError,
    InvalidValueError,
    ReservationExpiredError,
    ReservationNotExpiredError,
)
from ticketing.domain.state_machine import OrderStatus
from ticketing.domain.value_objects import IdempotencyKey, UserId, derive_order_id

HOLD = timedelta(seconds=120)
TICK = timedelta(microseconds=1)


def test_reserve_creates_an_order_waiting_for_payment(seat: Seat, now: datetime) -> None:
    user_id, key = UserId(uuid4()), IdempotencyKey("key-1")

    order = Order.reserve(user_id=user_id, seat=seat, idempotency_key=key, now=now, hold_for=HOLD)

    assert order.id == derive_order_id(user_id, key)
    assert order.status is OrderStatus.PENDING_PAYMENT
    assert order.is_active
    assert (order.seat_id, order.event_id, order.amount) == (seat.id, seat.event_id, seat.price)
    [event] = order.pull_events()
    assert event.previous_status is OrderStatus.QUEUED
    assert event.status is OrderStatus.PENDING_PAYMENT
    assert event.expires_at == order.expires_at == now + HOLD
    assert event.version == order.version == 1


@pytest.mark.parametrize("hold_for", [timedelta(0), timedelta(seconds=-1)])
def test_hold_must_be_positive(seat: Seat, now: datetime, hold_for: timedelta) -> None:
    with pytest.raises(InvalidValueError):
        Order.reserve(
            user_id=UserId(uuid4()),
            seat=seat,
            idempotency_key=IdempotencyKey("key-1"),
            now=now,
            hold_for=hold_for,
        )


def test_rejected_orders_are_final_and_do_not_occupy_the_seat(seat: Seat, now: datetime) -> None:
    order = Order.reject(
        user_id=UserId(uuid4()),
        seat=seat,
        idempotency_key=IdempotencyKey("key-1"),
        now=now,
        reason=RejectionReason.SEAT_UNAVAILABLE,
    )

    assert order.status is OrderStatus.REJECTED
    assert not order.is_active
    assert order.expires_at is None
    [event] = order.pull_events()
    assert event.reason == "SEAT_UNAVAILABLE"
    with pytest.raises(InvalidStateTransitionError):
        order.start_payment(now)


def test_successful_payment(order: Order, now: datetime) -> None:
    later = now + timedelta(seconds=5)
    order.start_payment(now)
    order.confirm(later)

    assert order.status is OrderStatus.CONFIRMED
    assert order.updated_at == later
    assert [(e.previous_status, e.status, e.version) for e in order.pull_events()] == [
        (OrderStatus.PENDING_PAYMENT, OrderStatus.PAYMENT_PROCESSING, 2),
        (OrderStatus.PAYMENT_PROCESSING, OrderStatus.CONFIRMED, 3),
    ]
    assert order.pull_events() == []


def test_declined_payment_stops_occupying_the_seat(order: Order, now: datetime) -> None:
    order.start_payment(now)
    order.fail_payment("card_declined", now)

    assert order.status is OrderStatus.PAYMENT_FAILED
    assert order.failure_reason == "card_declined"
    assert not order.is_active


def test_at_the_deadline_the_order_expires_and_cannot_be_paid(order: Order, now: datetime) -> None:
    deadline = now + HOLD

    with pytest.raises(ReservationExpiredError):
        order.start_payment(deadline)
    assert order.version == 1

    order.expire(deadline)
    assert order.status is OrderStatus.EXPIRED
    assert not order.is_active


def test_just_before_the_deadline_the_order_is_payable(order: Order, now: datetime) -> None:
    almost = now + HOLD - TICK

    with pytest.raises(ReservationNotExpiredError):
        order.expire(almost)

    order.start_payment(almost)
    assert order.status is OrderStatus.PAYMENT_PROCESSING


def test_an_order_being_charged_never_expires(order: Order, now: datetime) -> None:
    order.start_payment(now)

    with pytest.raises(InvalidStateTransitionError):
        order.expire(now + timedelta(days=1))

    assert order.is_active


@pytest.mark.parametrize("charged", [True, False])
def test_review_keeps_the_seat_until_it_is_resolved(
    order: Order, now: datetime, charged: bool
) -> None:
    order.start_payment(now)
    order.send_to_review("gateway_timeout", now)
    assert order.is_active
    assert order.failure_reason == "gateway_timeout"

    if charged:
        order.confirm(now)
        assert order.failure_reason is None
    else:
        order.fail_payment("not_charged", now)
    assert order.is_active is charged


def test_a_confirmed_order_cannot_be_paid_again(order: Order, now: datetime) -> None:
    order.start_payment(now)
    order.confirm(now)
    order.pull_events()

    with pytest.raises(InvalidStateTransitionError):
        order.start_payment(now)
    with pytest.raises(InvalidStateTransitionError):
        order.confirm(now)

    assert order.version == 3
    assert order.pull_events() == []
