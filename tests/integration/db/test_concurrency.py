"""Races between real transactions on separate connections."""

import asyncio
from collections import Counter
from datetime import datetime
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.outbound.db.tables import orders, seats
from ticketing.application.errors import ActiveOrderExistsError, StorageUnavailableError
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.domain.state_machine import OrderStatus, SeatStatus
from ticketing.domain.value_objects import SeatId, UserId

from ..conftest import SeedSeats
from ..helpers import HOLD, load_seat, new_user, reserve


async def try_to_book(
    new_uow: UnitOfWorkFactory, seat_id: SeatId, user_id: UserId, now: datetime, key: str = "k"
) -> bool:
    """Book without looking at the seat status first, so only PostgreSQL can stop it."""
    async with new_uow() as uow:
        try:
            await uow.orders.add(reserve(await load_seat(uow, seat_id), now, user_id, key))
        except ActiveOrderExistsError:
            return False
        seat = await uow.seats.get_for_update(seat_id)
        assert seat is not None
        seat.hold(now)
        await uow.seats.save(seat)
        await uow.commit()
        return True


async def test_100_users_racing_for_10_seats_never_oversell(
    new_uow: UnitOfWorkFactory, engine: AsyncEngine, seed_seats: SeedSeats, now: datetime
) -> None:
    seat_ids = await seed_seats(10)

    results = await asyncio.gather(
        *(try_to_book(new_uow, seat_ids[n % 10], new_user(), now) for n in range(100))
    )

    assert Counter(results) == {True: 10, False: 90}
    async with engine.connect() as connection:
        per_seat = (
            await connection.execute(
                select(func.count()).select_from(orders).group_by(orders.c.seat_id)
            )
        ).scalars()
        assert list(per_seat) == [1] * 10
        statuses = (await connection.execute(select(seats.c.status))).scalars()
        assert set(statuses) == {SeatStatus.HELD}


async def test_one_user_racing_for_many_seats_gets_only_one(
    new_uow: UnitOfWorkFactory, engine: AsyncEngine, seed_seats: SeedSeats, now: datetime
) -> None:
    seat_ids = await seed_seats(20)
    user = new_user()

    results = await asyncio.gather(
        *(try_to_book(new_uow, seat_id, user, now, f"k{n}") for n, seat_id in enumerate(seat_ids))
    )

    assert Counter(results) == {True: 1, False: 19}
    async with engine.connect() as connection:
        held = select(func.count()).where(seats.c.status == SeatStatus.HELD)
        assert await connection.scalar(held) == 1


async def test_a_message_delivered_many_times_at_once_is_registered_once(
    new_uow: UnitOfWorkFactory,
) -> None:
    message_id = uuid4()

    async def register() -> bool:
        async with new_uow() as uow:
            is_new = await uow.inbox.register("payments", message_id)
            await uow.commit()
            return is_new

    results = await asyncio.gather(*(register() for _ in range(20)))

    assert Counter(results) == {True: 1, False: 19}


async def test_expiration_skips_orders_locked_by_a_payment(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats, now: datetime
) -> None:
    placed = []
    async with new_uow() as uow:
        for seat_id in await seed_seats(3):
            order = reserve(await load_seat(uow, seat_id), now)
            await uow.orders.add(order)
            placed.append(order)
        await uow.commit()
    being_paid, *unpaid = placed

    async with new_uow() as payment, new_uow() as sweeper:
        locked = await payment.orders.get_for_update(being_paid.id)
        assert locked is not None

        assert await sweeper.orders.lock_expired(now, 10) == []
        expired = await sweeper.orders.lock_expired(now + HOLD, 10)
        assert {order.id for order in expired} == {order.id for order in unpaid}
        for order in expired:
            order.expire(now + HOLD)
            await sweeper.orders.save(order)
        await sweeper.commit()

        locked.start_payment(now)
        await payment.orders.save(locked)
        await payment.commit()

    async with new_uow() as uow:
        assert await uow.orders.lock_expired(now + HOLD, 10) == []
        stored = await uow.orders.get(being_paid.id)
        assert stored is not None
        assert stored.status is OrderStatus.PAYMENT_PROCESSING


async def test_a_deadlock_is_a_transient_error(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats
) -> None:
    first, second = await seed_seats(2)
    both_locked = asyncio.Barrier(2)

    async def lock(one: SeatId, other: SeatId) -> None:
        async with new_uow() as uow:
            await uow.seats.get_for_update(one)
            await both_locked.wait()
            await uow.seats.get_for_update(other)

    results = await asyncio.gather(lock(first, second), lock(second, first), return_exceptions=True)

    errors = [result for result in results if result is not None]
    assert len(errors) == 1
    with pytest.raises(StorageUnavailableError):
        raise errors[0]
