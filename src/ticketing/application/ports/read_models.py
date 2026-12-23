"""Fast copies of the data that the API reads."""

from collections.abc import AsyncGenerator, Sequence
from typing import Protocol

from ticketing.application.models import OrderView, SeatView
from ticketing.domain.value_objects import EventId, OrderId, SeatId


class OrderStatusStore(Protocol):
    """Fast read model behind the status and SSE endpoints."""

    async def create_queued(self, view: OrderView) -> OrderView | None:
        """Store a queued order. If it already exists, change nothing and return it."""
        ...

    async def discard_queued(self, order_id: OrderId) -> None:
        """Forget an order that never reached the queue. Ignore it if it has moved on."""
        ...

    async def get(self, order_id: OrderId) -> OrderView | None: ...

    async def put(self, view: OrderView) -> None:
        """Store the view and notify subscribers. Ignore versions that are not newer."""
        ...

    def subscribe(self, order_id: OrderId) -> AsyncGenerator[OrderView]:
        """Yield the current view, then every later change."""
        ...


class SeatMapStore(Protocol):
    """Current state of every seat, rebuilt from the compacted topic."""

    async def get(self, event_id: EventId, seat_id: SeatId) -> SeatView | None: ...

    async def list_by_event(self, event_id: EventId) -> Sequence[SeatView]: ...

    async def put(self, view: SeatView) -> None:
        """Store the view. Ignore versions that are not newer."""
        ...
