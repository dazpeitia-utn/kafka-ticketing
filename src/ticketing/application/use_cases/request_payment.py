from ticketing.application.errors import DemoModeDisabledError, OrderNotFoundError
from ticketing.application.models import OrderView
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.use_cases._events import store_events
from ticketing.domain.commands import PaymentScenario, RequestPayment
from ticketing.domain.entities import Payment
from ticketing.domain.value_objects import OrderId, UserId


class RequestOrderPayment:
    """Freeze the hold and ask the payment worker to charge the order.

    The hold freezes here and not in the worker. Otherwise a slow queue could expire the order
    of a user who paid in time.

    Only a demo may choose the result of the payment.
    """

    def __init__(self, new_uow: UnitOfWorkFactory, clock: Clock, demo_mode: bool = False) -> None:
        self._new_uow = new_uow
        self._clock = clock
        self._demo_mode = demo_mode

    async def __call__(
        self, order_id: OrderId, user_id: UserId, scenario: PaymentScenario | None = None
    ) -> OrderView:
        if scenario is not None and not self._demo_mode:
            raise DemoModeDisabledError("payment results can only be chosen in demo mode")
        async with self._new_uow() as uow:
            order = await uow.orders.get_for_update(order_id)
            # Same answer in both cases, so nobody can probe for other users' orders.
            if order is None or order.user_id != user_id:
                raise OrderNotFoundError(f"order {order_id} not found")
            now = self._clock.now()
            order.start_payment(now)
            await uow.orders.save(order)
            await uow.payments.add(Payment.start(order))
            await store_events(uow, order)
            await uow.outbox.add(
                RequestPayment(
                    occurred_at=now, order_id=order_id, user_id=user_id, scenario=scenario
                )
            )
            await uow.commit()
            return OrderView.of(order)
