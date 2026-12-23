from ticketing.application.errors import SeatNotFoundError
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.use_cases._events import store_events


class ReleaseExpiredReservations:
    """Expire unpaid orders and free their seats. Safe to run in several processes."""

    def __init__(self, new_uow: UnitOfWorkFactory, clock: Clock, batch_size: int = 100) -> None:
        self._new_uow = new_uow
        self._clock = clock
        self.batch_size = batch_size

    async def __call__(self) -> int:
        """Release one batch and return how many orders expired."""
        async with self._new_uow() as uow:
            now = self._clock.now()
            orders = await uow.orders.lock_expired(now, self.batch_size)
            for order in orders:
                seat = await uow.seats.get_for_update(order.seat_id)
                if seat is None:
                    raise SeatNotFoundError(f"order {order.id} is missing its seat")
                order.expire(now)
                seat.release(now)
                await uow.orders.save(order)
                await uow.seats.save(seat)
                await store_events(uow, order, seat)
            await uow.commit()
            return len(orders)
