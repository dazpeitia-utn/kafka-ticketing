"""Decisions of an operator about orders in ``PAYMENT_REVIEW``.

Only an order in review can be resolved. While a replayed payment is being charged, its order is in
``PAYMENT_PROCESSING``, so a seat cannot be released in the middle of a charge.
"""

from collections.abc import Sequence

from ticketing.application.errors import OrderNotFoundError, SeatNotFoundError
from ticketing.application.models import OrderSummary, OrderView
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.persistence import UnitOfWork, UnitOfWorkFactory
from ticketing.application.use_cases._events import store_events
from ticketing.domain.entities import Order, Payment, Seat
from ticketing.domain.exceptions import InvalidStateTransitionError
from ticketing.domain.state_machine import OrderStatus
from ticketing.domain.value_objects import OrderId

CANCELLED_BY_OPERATOR = "CANCELLED_BY_OPERATOR"


class ListPaymentReviews:
    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(self, limit: int) -> Sequence[OrderSummary]:
        async with self._new_uow() as uow:
            return await uow.orders.list_in_review(limit)


class ConfirmReviewedOrder:
    """Sell the seat. The operator found the charge in the gateway."""

    def __init__(self, new_uow: UnitOfWorkFactory, clock: Clock) -> None:
        self._new_uow = new_uow
        self._clock = clock

    async def __call__(self, order_id: OrderId, gateway_ref: str) -> OrderView:
        async with self._new_uow() as uow:
            order, payment, seat = await _load(uow, order_id, OrderStatus.CONFIRMED)
            now = self._clock.now()
            payment.succeed(gateway_ref)
            order.confirm(now)
            seat.sell(now)
            return await _store(uow, order, payment, seat)


class CancelReviewedOrder:
    """Release the seat. The operator checked that the user was not charged, or was refunded."""

    def __init__(self, new_uow: UnitOfWorkFactory, clock: Clock) -> None:
        self._new_uow = new_uow
        self._clock = clock

    async def __call__(self, order_id: OrderId) -> OrderView:
        async with self._new_uow() as uow:
            order, payment, seat = await _load(uow, order_id, OrderStatus.PAYMENT_FAILED)
            now = self._clock.now()
            payment.decline()
            order.fail_payment(CANCELLED_BY_OPERATOR, now)
            seat.release(now)
            return await _store(uow, order, payment, seat)


async def _load(
    uow: UnitOfWork, order_id: OrderId, target: OrderStatus
) -> tuple[Order, Payment, Seat]:
    order = await uow.orders.get_for_update(order_id)
    if order is None:
        raise OrderNotFoundError(f"order {order_id} not found")
    if order.status is not OrderStatus.PAYMENT_REVIEW:
        raise InvalidStateTransitionError("order", order.status, target)
    payment = await uow.payments.get_by_order(order_id)
    seat = await uow.seats.get_for_update(order.seat_id)
    if payment is None or seat is None:
        raise SeatNotFoundError(f"order {order_id} is missing its payment or seat")
    return order, payment, seat


async def _store(uow: UnitOfWork, order: Order, payment: Payment, seat: Seat) -> OrderView:
    await uow.payments.save(payment)
    await uow.orders.save(order)
    await uow.seats.save(seat)
    await store_events(uow, order, seat)
    await uow.commit()
    return OrderView.of(order)
