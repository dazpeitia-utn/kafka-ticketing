from ticketing.application.errors import OrderNotFoundError, SeatNotFoundError
from ticketing.application.models import ChargeApproved, ChargeResult
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.payment import PaymentGateway
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.use_cases._events import store_events
from ticketing.domain.commands import PaymentScenario, RequestPayment
from ticketing.domain.entities import Payment
from ticketing.domain.state_machine import OrderStatus

_CHARGEABLE = {OrderStatus.PAYMENT_PROCESSING, OrderStatus.PAYMENT_REVIEW}


class ProcessPayment:
    """Charge an order and close it with the result.

    The charge happens between two transactions, so no lock is held while the gateway answers.
    A repeated message charges again with the same payment id, which the gateway ignores, or
    finds the order closed. That is why this use case does not need the inbox.
    """

    def __init__(self, new_uow: UnitOfWorkFactory, gateway: PaymentGateway, clock: Clock) -> None:
        self._new_uow = new_uow
        self._gateway = gateway
        self._clock = clock

    async def __call__(self, command: RequestPayment) -> None:
        started = await self._begin(command)
        if started is None:
            return
        payment, scenario = started
        result = await self._gateway.charge(payment.id, payment.amount, scenario)
        await self._finish(command, result)

    async def _begin(
        self, command: RequestPayment
    ) -> tuple[Payment, PaymentScenario | None] | None:
        """Return the payment and the result to simulate, or ``None`` if the order is closed."""
        async with self._new_uow() as uow:
            order = await uow.orders.get_for_update(command.order_id)
            if order is None or order.user_id != command.user_id:
                raise OrderNotFoundError(f"order {command.order_id} not found")
            if order.status not in _CHARGEABLE:
                return None
            payment = await uow.payments.get_by_order(order.id)
            if payment is None:
                raise OrderNotFoundError(f"order {order.id} has no payment")
            scenario = command.scenario
            if order.status is OrderStatus.PAYMENT_REVIEW:  # An operator replayed it.
                scenario = None  # The simulated outage is over.
                payment.resume()
                order.resume_payment(self._clock.now())
                await uow.orders.save(order)
                await store_events(uow, order)
            payment.register_attempt()
            await uow.payments.save(payment)
            await uow.commit()
            return payment, scenario

    async def _finish(self, command: RequestPayment, result: ChargeResult) -> None:
        async with self._new_uow() as uow:
            order = await uow.orders.get_for_update(command.order_id)
            if order is None or order.status not in _CHARGEABLE:
                return  # Another delivery of this payment finished first.
            payment = await uow.payments.get_by_order(order.id)
            seat = await uow.seats.get_for_update(order.seat_id)
            if payment is None or seat is None:
                raise SeatNotFoundError(f"order {order.id} is missing its payment or seat")

            now = self._clock.now()
            if isinstance(result, ChargeApproved):
                payment.succeed(result.gateway_ref)
                order.confirm(now)
                seat.sell(now)
            else:
                payment.decline()
                order.fail_payment(result.reason, now)
                seat.release(now)
            await uow.payments.save(payment)
            await uow.orders.save(order)
            await uow.seats.save(seat)
            await store_events(uow, order, seat)
            await uow.commit()
