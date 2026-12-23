from dataclasses import replace
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from ticketing.adapters.message_codec import encode
from ticketing.adapters.outbound.db.tables import outbox
from ticketing.adapters.outbound.db.unit_of_work import PostgresUnitOfWork, create_engine
from ticketing.application.errors import (
    ActiveOrderExistsError,
    ConcurrentUpdateError,
    OrderAlreadyExistsError,
    StorageUnavailableError,
)
from ticketing.application.models import DeadLetter, DeadLetterStatus
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.domain.entities import Order, Payment, RejectionReason
from ticketing.domain.state_machine import ACTIVE_ORDER_STATUSES, OrderStatus, SeatStatus
from ticketing.domain.value_objects import IdempotencyKey, OrderId, SeatId

from ..conftest import SeedSeats
from ..helpers import HOLD, load_seat, new_user, reserve


async def test_order_and_seat_survive_a_round_trip(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as uow:
        seat = await load_seat(uow, seat_id)
        order = reserve(seat, now)
        await uow.orders.add(order)
        seat.hold(now)
        await uow.seats.save(seat)
        order.start_payment(now)
        await uow.orders.save(order)
        order.send_to_review("gateway_timeout", now + timedelta(seconds=1))
        await uow.orders.save(order)
        await uow.commit()

    async with new_uow() as uow:
        assert await uow.orders.get(order.id) == order
        assert await uow.orders.get_for_update(order.id) == order
        assert await uow.seats.get_for_update(seat_id) == seat


async def test_missing_rows_are_none(new_uow: UnitOfWorkFactory) -> None:
    async with new_uow() as uow:
        assert await uow.orders.get(OrderId(uuid4())) is None
        assert await uow.seats.get_for_update(SeatId(uuid4())) is None
        assert await uow.payments.get_by_order(OrderId(uuid4())) is None
        assert await uow.dead_letters.get_for_update(uuid4()) is None


async def test_nothing_is_stored_without_commit(
    new_uow: UnitOfWorkFactory, engine: AsyncEngine, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as uow:
        order = reserve(await load_seat(uow, seat_id), now)
        await uow.orders.add(order)
        for event in order.pull_events():
            await uow.outbox.add(event)

    async with new_uow() as uow:
        assert await uow.orders.get(order.id) is None
    async with engine.connect() as connection:
        assert await connection.scalar(select(func.count()).select_from(outbox)) == 0


async def test_outbox_stores_the_encoded_message(
    new_uow: UnitOfWorkFactory, engine: AsyncEngine, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as uow:
        order = reserve(await load_seat(uow, seat_id), now)
        await uow.orders.add(order)
        [event] = order.pull_events()
        await uow.outbox.add(event)
        await uow.commit()

    async with engine.connect() as connection:
        row = (await connection.execute(select(outbox))).one()
    expected = encode(event)
    assert (row.message_id, row.topic, row.partition_key, row.message_type, row.payload) == (
        event.message_id,
        expected.topic,
        expected.key,
        expected.type,
        expected.payload,
    )
    assert row.published_at is None


async def test_a_repeated_order_is_not_a_conflict_with_another_one(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as uow:
        order = reserve(await load_seat(uow, seat_id), now)
        await uow.orders.add(order)
        await uow.commit()

    async with new_uow() as uow:
        with pytest.raises(OrderAlreadyExistsError):
            await uow.orders.add(order)


async def test_a_conflict_leaves_the_transaction_usable(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as uow:
        await uow.orders.add(reserve(await load_seat(uow, seat_id), now))
        await uow.commit()

    loser = new_user()
    async with new_uow() as uow:
        seat = await load_seat(uow, seat_id)
        with pytest.raises(ActiveOrderExistsError):
            await uow.orders.add(reserve(seat, now, loser))
        rejected = Order.reject(
            user_id=loser,
            seat=seat,
            idempotency_key=IdempotencyKey("key-1"),
            now=now,
            reason=RejectionReason.SEAT_UNAVAILABLE,
        )
        await uow.orders.add(rejected)
        await uow.commit()

    async with new_uow() as uow:
        assert await uow.orders.get(rejected.id) == rejected


@pytest.mark.parametrize("same", ["seat", "user"])
@pytest.mark.parametrize("status", sorted(set(OrderStatus) - {OrderStatus.QUEUED}))
async def test_only_active_orders_block_new_ones(
    new_uow: UnitOfWorkFactory,
    seed_seats: SeedSeats,
    now: datetime,
    status: OrderStatus,
    same: str,
) -> None:
    first_seat, other_seat = await seed_seats(2)
    async with new_uow() as uow:
        first = replace(reserve(await load_seat(uow, first_seat), now), status=status)
        await uow.orders.add(first)

        if same == "seat":
            second = reserve(await load_seat(uow, first_seat), now)
        else:
            second = reserve(await load_seat(uow, other_seat), now, first.user_id, key="key-2")

        if status in ACTIVE_ORDER_STATUSES:
            with pytest.raises(ActiveOrderExistsError):
                await uow.orders.add(second)
        else:
            await uow.orders.add(second)


async def test_an_order_must_match_the_event_of_its_seat(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    [seat_of_other_event] = await seed_seats(1)
    async with new_uow() as uow:
        order = reserve(await load_seat(uow, seat_id), now)
        order.seat_id = seat_of_other_event
        with pytest.raises(IntegrityError):
            await uow.orders.add(order)


async def test_saving_stale_data_fails(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as stale, new_uow() as fresh:
        stale_seat = await load_seat(stale, seat_id)
        fresh_seat = await load_seat(fresh, seat_id)
        fresh_seat.hold(now)
        await fresh.seats.save(fresh_seat)
        await fresh.commit()

        stale_seat.hold(now)
        with pytest.raises(ConcurrentUpdateError):
            await stale.seats.save(stale_seat)


async def test_payment_round_trip(
    new_uow: UnitOfWorkFactory, seed_seats: SeedSeats, now: datetime
) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as uow:
        order = reserve(await load_seat(uow, seat_id), now)
        await uow.orders.add(order)
        payment = Payment.start(order)
        await uow.payments.add(payment)
        payment.register_attempt()
        payment.succeed("ref-1")
        await uow.payments.save(payment)
        await uow.commit()

    async with new_uow() as uow:
        assert await uow.payments.get_by_order(order.id) == payment


async def test_inbox_remembers_messages_per_consumer_group(new_uow: UnitOfWorkFactory) -> None:
    message_id = uuid4()
    async with new_uow() as uow:
        assert await uow.inbox.register("reservations", message_id)
        await uow.commit()

    async with new_uow() as uow:
        assert not await uow.inbox.register("reservations", message_id)
        assert await uow.inbox.register("payments", message_id)


async def test_dead_letters(new_uow: UnitOfWorkFactory, now: datetime) -> None:
    letter = DeadLetter(
        id=uuid4(),
        message_id=None,
        original_topic="ticket.payment.requested",
        original_partition=2,
        original_offset=41,
        key=b"\xff\x00",
        payload=b"not json",
        headers={"traceparent": "abc"},
        error_type="JSONDecodeError",
        error_message="bad payload",
        retry_count=0,
        status=DeadLetterStatus.PENDING,
        created_at=now,
    )
    older = replace(letter, id=uuid4(), original_offset=7, created_at=now - HOLD)
    async with new_uow() as uow:
        await uow.dead_letters.add(letter)
        await uow.dead_letters.add(older)
        await uow.dead_letters.add(replace(letter, id=uuid4()))  # Same origin, ignored.
        await uow.commit()

    async with new_uow() as uow:
        assert await uow.dead_letters.list_by_status(DeadLetterStatus.PENDING, 10) == [
            older,
            letter,
        ]
        assert await uow.dead_letters.list_by_status(DeadLetterStatus.PENDING, 1) == [older]
        await uow.dead_letters.set_status(letter.id, DeadLetterStatus.REPLAYED)
        assert await uow.dead_letters.get_for_update(letter.id) == replace(
            letter, status=DeadLetterStatus.REPLAYED
        )


async def test_an_unreachable_database_is_a_transient_error() -> None:
    engine = create_engine("postgresql+psycopg://u:p@127.0.0.1:1/db", pool_size=1)
    with pytest.raises(StorageUnavailableError):
        async with PostgresUnitOfWork(engine):
            pass
    await engine.dispose()


async def test_seats_start_available(new_uow: UnitOfWorkFactory, seed_seats: SeedSeats) -> None:
    [seat_id] = await seed_seats(1)
    async with new_uow() as uow:
        seat = await load_seat(uow, seat_id)
    assert (seat.status, seat.version) == (SeatStatus.AVAILABLE, 0)


async def test_a_busy_connection_pool_is_a_transient_error(database_url: str) -> None:
    engine = create_async_engine(database_url, pool_size=1, max_overflow=0, pool_timeout=0.05)
    async with PostgresUnitOfWork(engine):
        with pytest.raises(StorageUnavailableError):
            async with PostgresUnitOfWork(engine):
                pass
    await engine.dispose()
