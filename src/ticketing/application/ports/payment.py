from typing import Protocol

from ticketing.application.models import ChargeResult
from ticketing.domain.commands import PaymentScenario
from ticketing.domain.value_objects import Money, PaymentId


class PaymentGateway(Protocol):
    async def charge(
        self, payment_id: PaymentId, amount: Money, scenario: PaymentScenario | None = None
    ) -> ChargeResult:
        """Charge once per ``payment_id``, no matter how many times it is called.

        Raise ``GatewayUnavailableError`` if nothing was charged, or ``GatewayTimeoutError``
        if the outcome is unknown.

        ``scenario`` asks a simulated gateway for a result. A real one ignores it.
        """
        ...
