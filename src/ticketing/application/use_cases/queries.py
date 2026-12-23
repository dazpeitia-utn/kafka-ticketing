"""Reads for the API. They use the fast copies and fall back to PostgreSQL."""

from collections.abc import AsyncGenerator, Sequence
from contextlib import aclosing
from dataclasses import dataclass

from ticketing.application.errors import EventNotFoundError, OrderNotFoundError
from ticketing.application.models import OrderSummary, OrderView, SeatView
from ticketing.application.ports.admission import WaitingRoom
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.ports.read_models import OrderStatusStore, SeatMapStore
from ticketing.domain.entities import TicketedEvent
from ticketing.domain.state_machine import ORDER_MACHINE, OrderStatus
from ticketing.domain.value_objects import EventId, OrderId, UserId


@dataclass(frozen=True, slots=True)
class OrderProgress:
    order: OrderView
    queue_position: int | None


class GetOrder:
    def __init__(
        self,
        statuses: OrderStatusStore,
        waiting_room: WaitingRoom,
        new_uow: UnitOfWorkFactory,
    ) -> None:
        self._statuses = statuses
        self._waiting_room = waiting_room
        self._new_uow = new_uow

    async def __call__(self, order_id: OrderId, user_id: UserId) -> OrderProgress:
        view = await self._statuses.get(order_id)
        if view is None:
            view = await self._load(order_id)
        # Same answer in both cases, so nobody can probe for other users' orders.
        if view is None or view.user_id != user_id:
            raise OrderNotFoundError(f"order {order_id} not found")
        return await self._with_position(view)

    async def _load(self, order_id: OrderId) -> OrderView | None:
        async with self._new_uow() as uow:
            order = await uow.orders.get(order_id)
        if order is None:
            return None
        view = OrderView.of(order)
        await self._statuses.put(view)
        return view

    async def _with_position(self, view: OrderView) -> OrderProgress:
        position = None
        if view.status is OrderStatus.QUEUED:
            position = await self._waiting_room.position(view.event_id, view.order_id)
        return OrderProgress(view, position)


class WatchOrder:
    """Yield the order now and after each change, until it reaches a final status."""

    def __init__(self, statuses: OrderStatusStore) -> None:
        self._statuses = statuses

    async def __call__(self, order_id: OrderId) -> AsyncGenerator[OrderView]:
        async with aclosing(self._statuses.subscribe(order_id)) as views:
            async for view in views:
                yield view
                if ORDER_MACHINE.is_terminal(view.status):
                    return


class ListEvents:
    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(self, limit: int) -> Sequence[TicketedEvent]:
        async with self._new_uow() as uow:
            return await uow.events.list_by_date(limit)


class GetEvent:
    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(self, event_id: EventId) -> TicketedEvent:
        async with self._new_uow() as uow:
            event = await uow.events.get(event_id)
        if event is None:
            raise EventNotFoundError(f"event {event_id} not found")
        return event


class ListOrders:
    """List the orders of a user. One that is still queued is not in PostgreSQL yet."""

    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(self, user_id: UserId, limit: int) -> Sequence[OrderSummary]:
        async with self._new_uow() as uow:
            return await uow.orders.list_by_user(user_id, limit)


class GetSeatMap:
    def __init__(self, seat_map: SeatMapStore, new_uow: UnitOfWorkFactory) -> None:
        self._seat_map = seat_map
        self._new_uow = new_uow

    async def __call__(self, event_id: EventId) -> Sequence[SeatView]:
        views = await self._seat_map.list_by_event(event_id)
        if not views:
            async with self._new_uow() as uow:
                views = [SeatView.of(seat) for seat in await uow.seats.list_by_event(event_id)]
        if not views:
            raise EventNotFoundError(f"event {event_id} not found")
        return sorted(views, key=lambda view: view.label)
