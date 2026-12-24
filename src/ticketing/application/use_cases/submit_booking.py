from datetime import timedelta

from ticketing.application.errors import (
    IdempotencyKeyReusedError,
    MessagePublishError,
    RateLimitedError,
    SeatNotFoundError,
    SeatUnavailableError,
)
from ticketing.application.models import OrderView, SeatView
from ticketing.application.ports.admission import LockService, RateLimiter, WaitingRoom
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.messaging import EventPublisher
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.ports.read_models import OrderStatusStore, SeatMapStore
from ticketing.domain.commands import RequestReservation
from ticketing.domain.state_machine import OrderStatus, SeatStatus
from ticketing.domain.value_objects import (
    EventId,
    IdempotencyKey,
    OrderId,
    SeatId,
    UserId,
    derive_order_id,
)

# Only covers the time a request normally spends in the queue.
_LOCK_TTL = timedelta(seconds=10)


class SubmitBooking:
    """Accept a booking and put it in the queue, without writing to PostgreSQL.

    The checks here turn away requests that cannot succeed. They may be slightly out of date.
    The reservation worker makes the real decision.
    """

    def __init__(
        self,
        publisher: EventPublisher,
        statuses: OrderStatusStore,
        seat_map: SeatMapStore,
        locks: LockService,
        waiting_room: WaitingRoom,
        rate_limiter: RateLimiter,
        new_uow: UnitOfWorkFactory,
        clock: Clock,
    ) -> None:
        self._publisher = publisher
        self._statuses = statuses
        self._seat_map = seat_map
        self._locks = locks
        self._waiting_room = waiting_room
        self._rate_limiter = rate_limiter
        self._new_uow = new_uow
        self._clock = clock

    async def __call__(
        self, user_id: UserId, event_id: EventId, seat_id: SeatId, key: IdempotencyKey
    ) -> OrderView:
        retry_after = await self._rate_limiter.acquire(str(user_id))
        if retry_after is not None:
            raise RateLimitedError(retry_after)

        now = self._clock.now()
        queued = OrderView(
            order_id=derive_order_id(user_id, key),
            user_id=user_id,
            event_id=event_id,
            seat_id=seat_id,
            status=OrderStatus.QUEUED,
            reason=None,
            expires_at=None,
            updated_at=now,
            version=0,
        )
        # Before looking at the seat: a client that repeats a request already holds it.
        existing = await self._statuses.get(queued.order_id)
        if existing is not None:
            return _same_purchase(existing, queued)

        seat = await self._find_seat(event_id, seat_id)
        if seat.status is not SeatStatus.AVAILABLE:
            raise SeatUnavailableError(f"seat {seat.label} is taken")
        if not await self._locks.acquire_seat(seat_id, queued.order_id, _LOCK_TTL):
            raise SeatUnavailableError(f"another request for seat {seat.label} is in progress")

        existing = await self._find_processed(queued.order_id)
        if existing is not None:
            await self._statuses.put(existing)
            await self._locks.release_seat(seat_id, queued.order_id)
            return _same_purchase(existing, queued)
        existing = await self._statuses.create_queued(queued)
        if existing is not None:  # The same request arrived twice at once.
            return _same_purchase(existing, queued)
        await self._waiting_room.enter(event_id, queued.order_id, now)
        try:
            await self._publisher.publish(
                RequestReservation(
                    occurred_at=now,
                    order_id=queued.order_id,
                    user_id=user_id,
                    event_id=event_id,
                    seat_id=seat_id,
                    idempotency_key=key,
                )
            )
        except MessagePublishError:
            # If Kafka did store it, the order simply appears later.
            await self._statuses.discard_queued(queued.order_id)
            await self._waiting_room.leave(event_id, queued.order_id)
            await self._locks.release_seat(seat_id, queued.order_id)
            raise
        return queued

    async def _find_processed(self, order_id: OrderId) -> OrderView | None:
        """Look for an old order that Redis forgot. The worker would ignore it as a duplicate."""
        async with self._new_uow() as uow:
            order = await uow.orders.get(order_id)
        return None if order is None else OrderView.of(order)

    async def _find_seat(self, event_id: EventId, seat_id: SeatId) -> SeatView:
        view = await self._seat_map.get(event_id, seat_id)
        if view is not None:
            return view
        # The seat map can be behind for a new event or after Redis restarts.
        async with self._new_uow() as uow:
            seat = await uow.seats.get(seat_id)
        if seat is None or seat.event_id != event_id:
            raise SeatNotFoundError(f"event {event_id} has no seat {seat_id}")
        return SeatView.of(seat)


def _same_purchase(existing: OrderView, requested: OrderView) -> OrderView:
    if (existing.event_id, existing.seat_id) != (requested.event_id, requested.seat_id):
        raise IdempotencyKeyReusedError("this idempotency key was used for another seat")
    return existing
