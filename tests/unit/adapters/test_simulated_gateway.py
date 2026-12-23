from random import Random
from uuid import uuid4

import pytest

from ticketing.adapters.outbound.payment.simulated import SimulatedPaymentGateway
from ticketing.application.errors import GatewayTimeoutError, GatewayUnavailableError
from ticketing.application.models import ChargeApproved, ChargeDeclined
from ticketing.domain.commands import PaymentScenario
from ticketing.domain.value_objects import Money, PaymentId

AMOUNT = Money(5_000)


async def test_rates_of_one_force_each_outcome() -> None:
    payment_id = PaymentId(uuid4())
    assert await SimulatedPaymentGateway().charge(payment_id, AMOUNT) == ChargeApproved(
        f"sim_{payment_id}"
    )
    assert await SimulatedPaymentGateway(decline_rate=1).charge(
        payment_id, AMOUNT
    ) == ChargeDeclined("card_declined")
    with pytest.raises(GatewayUnavailableError):
        await SimulatedPaymentGateway(unavailable_rate=1).charge(payment_id, AMOUNT)
    with pytest.raises(GatewayTimeoutError):
        await SimulatedPaymentGateway(timeout_rate=1).charge(payment_id, AMOUNT)


async def test_every_retry_gets_the_same_answer() -> None:
    gateway = SimulatedPaymentGateway(decline_rate=0.5, random=Random(1))
    results = []
    for _ in range(50):
        payment_id = PaymentId(uuid4())
        first = await gateway.charge(payment_id, AMOUNT)
        assert await gateway.charge(payment_id, AMOUNT) == first
        results.append(type(first))
    assert set(results) == {ChargeApproved, ChargeDeclined}


async def test_a_scenario_wins_over_the_rates() -> None:
    payment_id = PaymentId(uuid4())
    failing = SimulatedPaymentGateway(unavailable_rate=1)
    approved = await failing.charge(payment_id, AMOUNT, PaymentScenario.APPROVED)
    assert approved == ChargeApproved(f"sim_{payment_id}")
    working = SimulatedPaymentGateway()
    declined = await working.charge(payment_id, AMOUNT, PaymentScenario.DECLINED)
    assert declined == ChargeDeclined("card_declined")
    with pytest.raises(GatewayTimeoutError):
        await working.charge(payment_id, AMOUNT, PaymentScenario.TIMEOUT)
    with pytest.raises(GatewayUnavailableError):
        await working.charge(payment_id, AMOUNT, PaymentScenario.UNAVAILABLE)
