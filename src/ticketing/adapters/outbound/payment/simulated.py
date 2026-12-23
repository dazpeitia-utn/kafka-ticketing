import asyncio
from random import Random

from ticketing.application.errors import GatewayTimeoutError, GatewayUnavailableError
from ticketing.application.models import ChargeApproved, ChargeDeclined, ChargeResult
from ticketing.domain.value_objects import Money, PaymentId


class SimulatedPaymentGateway:
    """Fake gateway with configurable latency and failures.

    Whether a payment is approved depends only on its id, so every retry gets the same answer,
    as with a real idempotency key. Technical failures are random. A rate of 1 forces an
    outcome and 0 rules it out.
    """

    def __init__(
        self,
        latency_seconds: float = 0,
        decline_rate: float = 0,
        unavailable_rate: float = 0,
        timeout_rate: float = 0,
        random: Random | None = None,
    ) -> None:
        self._latency_seconds = latency_seconds
        self._decline_rate = decline_rate
        self._unavailable_rate = unavailable_rate
        self._timeout_rate = timeout_rate
        self._random = random or Random()

    async def charge(self, payment_id: PaymentId, amount: Money) -> ChargeResult:
        await asyncio.sleep(self._latency_seconds)
        failure = self._random.random()
        if failure < self._unavailable_rate:
            raise GatewayUnavailableError("simulated 503")
        if failure < self._unavailable_rate + self._timeout_rate:
            raise GatewayTimeoutError("simulated timeout")
        if Random(payment_id.int).random() < self._decline_rate:
            return ChargeDeclined("card_declined")
        return ChargeApproved(f"sim_{payment_id}")
