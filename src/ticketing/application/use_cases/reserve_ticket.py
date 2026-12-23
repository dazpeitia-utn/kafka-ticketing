from contextlib import suppress
from datetime import timedelta

from ticketing.application.errors import (
    ActiveOrderExistsError,
    OrderAlreadyExistsError,
    SeatNotFoundError,
)
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.persistence import UnitOfWork, UnitOfWorkFactory
from ticketing.application.use_cases._events import store_events
from ticketing.domain.commands import RequestReservation
from ticketing.domain.entities import Order, RejectionReason, Seat

CONSUMER_GROUP = "reservation-worker"


class ReserveTicket:
    """Hold the seat for the user, or store why it was not possible."""

    def __init__(self, new_uow: UnitOfWorkFactory, clock: Clock, hold_for: timedelta) -> None:
        self._new_uow = new_uow
        self._clock = clock
        self._hold_for = hold_for

    async def __call__(self, command: RequestReservation) -> None:
        async with self._new_uow() as uow:
            if not await uow.inbox.register(CONSUMER_GROUP, command.message_id):
                return
            seat = await uow.seats.get(command.seat_id)
            if seat is None or seat.event_id != command.event_id:
                raise SeatNotFoundError(f"event {command.event_id} has no seat {command.seat_id}")
            # If the client sent the same purchase twice, only the inbox entry is new.
            with suppress(OrderAlreadyExistsError):
                await self._reserve_or_reject(uow, command, seat)
            await uow.commit()

    async def _reserve_or_reject(
        self, uow: UnitOfWork, command: RequestReservation, seat: Seat
    ) -> None:
        # Skips a doomed insert. The unique indexes decide when several users race.
        if not seat.is_available:
            await self._reject(uow, command, seat, RejectionReason.SEAT_UNAVAILABLE)
            return
        now = self._clock.now()
        order = Order.reserve(
            user_id=command.user_id,
            seat=seat,
            idempotency_key=command.idempotency_key,
            now=now,
            hold_for=self._hold_for,
        )
        try:
            await uow.orders.add(order)
        except ActiveOrderExistsError as conflict:
            await self._reject(uow, command, seat, conflict.reason)
            return
        locked_seat = await uow.seats.get_for_update(seat.id)
        if locked_seat is None:
            raise SeatNotFoundError(f"seat {seat.id} was deleted")
        locked_seat.hold(now)
        await uow.seats.save(locked_seat)
        await store_events(uow, order, locked_seat)

    async def _reject(
        self, uow: UnitOfWork, command: RequestReservation, seat: Seat, reason: RejectionReason
    ) -> None:
        order = Order.reject(
            user_id=command.user_id,
            seat=seat,
            idempotency_key=command.idempotency_key,
            now=self._clock.now(),
            reason=reason,
        )
        await uow.orders.add(order)
        await store_events(uow, order)
