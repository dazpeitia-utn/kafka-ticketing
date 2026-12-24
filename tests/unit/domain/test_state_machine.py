"""Compare each machine with every possible pair of statuses."""

from enum import StrEnum
from itertools import product

import pytest

from ticketing.domain.exceptions import InvalidStateTransitionError
from ticketing.domain.state_machine import (
    ACTIVE_ORDER_STATUSES,
    ORDER_MACHINE,
    PAYMENT_MACHINE,
    SEAT_MACHINE,
    StateMachine,
)
from ticketing.domain.state_machine import OrderStatus as O
from ticketing.domain.state_machine import PaymentStatus as P
from ticketing.domain.state_machine import SeatStatus as S

ORDER_ALLOWED = {
    (O.QUEUED, O.PENDING_PAYMENT),
    (O.QUEUED, O.REJECTED),
    (O.PENDING_PAYMENT, O.PAYMENT_PROCESSING),
    (O.PENDING_PAYMENT, O.EXPIRED),
    (O.PAYMENT_PROCESSING, O.CONFIRMED),
    (O.PAYMENT_PROCESSING, O.PAYMENT_FAILED),
    (O.PAYMENT_PROCESSING, O.PAYMENT_REVIEW),
    (O.PAYMENT_REVIEW, O.CONFIRMED),
    (O.PAYMENT_REVIEW, O.PAYMENT_FAILED),
    (O.PAYMENT_REVIEW, O.PAYMENT_PROCESSING),
}
SEAT_ALLOWED = {(S.AVAILABLE, S.HELD), (S.HELD, S.AVAILABLE), (S.HELD, S.SOLD)}
PAYMENT_ALLOWED = {
    (P.PROCESSING, P.SUCCEEDED),
    (P.PROCESSING, P.DECLINED),
    (P.PROCESSING, P.UNKNOWN),
    (P.UNKNOWN, P.SUCCEEDED),
    (P.UNKNOWN, P.DECLINED),
    (P.UNKNOWN, P.PROCESSING),
}


def check[T: StrEnum](machine: StateMachine[T], current: T, target: T, allowed: bool) -> None:
    assert machine.can(current, target) is allowed
    if allowed:
        machine.ensure(current, target)
    else:
        with pytest.raises(InvalidStateTransitionError):
            machine.ensure(current, target)


@pytest.mark.parametrize(("current", "target"), list(product(O, O)))
def test_order_transitions(current: O, target: O) -> None:
    check(ORDER_MACHINE, current, target, (current, target) in ORDER_ALLOWED)


@pytest.mark.parametrize(("current", "target"), list(product(S, S)))
def test_seat_transitions(current: S, target: S) -> None:
    check(SEAT_MACHINE, current, target, (current, target) in SEAT_ALLOWED)


@pytest.mark.parametrize(("current", "target"), list(product(P, P)))
def test_payment_transitions(current: P, target: P) -> None:
    check(PAYMENT_MACHINE, current, target, (current, target) in PAYMENT_ALLOWED)


def test_unfinished_and_confirmed_orders_occupy_the_seat() -> None:
    unfinished = {s for s in O if not ORDER_MACHINE.is_terminal(s)} - {O.QUEUED}
    assert unfinished | {O.CONFIRMED} == ACTIVE_ORDER_STATUSES
