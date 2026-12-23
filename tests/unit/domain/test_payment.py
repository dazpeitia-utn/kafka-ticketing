import pytest

from ticketing.domain.entities import Order, Payment
from ticketing.domain.exceptions import InvalidStateTransitionError
from ticketing.domain.state_machine import PaymentStatus


def test_an_order_always_gets_the_same_payment_id(order: Order) -> None:
    first, second = Payment.start(order), Payment.start(order)

    assert first.id == second.id
    assert first.amount == order.amount


def test_retries_can_succeed(order: Order) -> None:
    payment = Payment.start(order)
    payment.register_attempt()
    payment.register_attempt()
    payment.succeed("ref-1")

    assert payment.attempts == 2
    assert payment.gateway_ref == "ref-1"
    assert payment.is_settled


def test_an_unknown_payment_can_be_retried_and_settled(order: Order) -> None:
    payment = Payment.start(order)
    payment.register_attempt()
    payment.mark_unknown()
    assert not payment.is_settled

    payment.register_attempt()
    payment.decline()
    assert payment.status is PaymentStatus.DECLINED


@pytest.mark.parametrize("approved", [True, False])
def test_a_settled_payment_is_never_charged_again(order: Order, approved: bool) -> None:
    payment = Payment.start(order)
    payment.register_attempt()
    if approved:
        payment.succeed("ref-1")
    else:
        payment.decline()

    with pytest.raises(InvalidStateTransitionError):
        payment.register_attempt()
    with pytest.raises(InvalidStateTransitionError):
        payment.succeed("ref-2")

    assert payment.attempts == 1
    assert payment.gateway_ref == ("ref-1" if approved else None)
