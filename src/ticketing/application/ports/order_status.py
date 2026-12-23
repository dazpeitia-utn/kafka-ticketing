from collections.abc import AsyncIterator
from typing import Protocol

from ticketing.application.models import OrderView
from ticketing.domain.value_objects import OrderId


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

    def subscribe(self, order_id: OrderId) -> AsyncIterator[OrderView]:
        """Yield the current view, then every later change."""
        ...
