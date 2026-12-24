"""Traffic control in front of the queue.

These ports only save work. PostgreSQL is what prevents overselling.
"""

from datetime import datetime, timedelta
from typing import Protocol

from ticketing.domain.value_objects import EventId, OrderId, SeatId


class RateLimiter(Protocol):
    async def acquire(self, key: str) -> int | None:
        """Count a request of ``key``, such as a user.

        Return the seconds to wait if it is over the limit, or ``None``.
        """
        ...


class LockService(Protocol):
    """Short-lived seat lock, used to turn away hopeless requests early."""

    async def acquire_seat(self, seat_id: SeatId, owner: OrderId, ttl: timedelta) -> bool:
        """Return ``True`` if ``owner`` now holds the lock or already held it."""
        ...

    async def release_seat(self, seat_id: SeatId, owner: OrderId) -> None:
        """Release the lock only if ``owner`` holds it."""
        ...


class WaitingRoom(Protocol):
    async def enter(self, event_id: EventId, order_id: OrderId, now: datetime) -> None: ...

    async def position(self, event_id: EventId, order_id: OrderId) -> int | None:
        """Return the approximate position from 1, or ``None`` if it is not waiting."""
        ...

    async def leave(self, event_id: EventId, order_id: OrderId) -> None: ...
