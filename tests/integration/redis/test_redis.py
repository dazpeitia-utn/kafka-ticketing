import asyncio
import os
from collections import Counter
from contextlib import aclosing
from dataclasses import replace
from datetime import datetime, timedelta
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from ticketing.adapters.outbound.redis.admission import (
    RedisLockService,
    RedisRateLimiter,
    RedisWaitingRoom,
)
from ticketing.adapters.outbound.redis.client import create_redis
from ticketing.adapters.outbound.redis.read_models import (
    RedisOrderStatusStore,
    RedisSeatMapStore,
)
from ticketing.application.errors import StorageUnavailableError
from ticketing.application.models import OrderView, SeatView
from ticketing.domain.state_machine import OrderStatus, SeatStatus
from ticketing.domain.value_objects import EventId, OrderId, SeatId, UserId


@pytest.fixture
def view(now: datetime) -> OrderView:
    return OrderView(
        order_id=OrderId(uuid4()),
        user_id=UserId(uuid4()),
        event_id=EventId(uuid4()),
        seat_id=SeatId(uuid4()),
        status=OrderStatus.QUEUED,
        reason=None,
        expires_at=None,
        updated_at=now,
        version=0,
    )


async def test_a_seat_lock_has_one_owner(redis: Redis, namespace: str) -> None:
    locks, seat = RedisLockService(redis, namespace), SeatId(uuid4())
    owners = [OrderId(uuid4()) for _ in range(20)]
    ttl = timedelta(seconds=30)
    results = await asyncio.gather(*(locks.acquire_seat(seat, owner, ttl) for owner in owners))
    assert Counter(results) == {True: 1, False: 19}

    winner, loser = owners[results.index(True)], owners[results.index(False)]
    assert await locks.acquire_seat(seat, winner, ttl)
    await locks.release_seat(seat, loser)  # Not theirs, so nothing happens.
    assert not await locks.acquire_seat(seat, loser, ttl)
    await locks.release_seat(seat, winner)
    assert await locks.acquire_seat(seat, loser, ttl)


async def test_a_seat_lock_ends_by_itself(redis: Redis, namespace: str) -> None:
    locks, seat = RedisLockService(redis, namespace), SeatId(uuid4())
    assert await locks.acquire_seat(seat, OrderId(uuid4()), timedelta(milliseconds=50))
    await asyncio.sleep(0.1)
    assert await locks.acquire_seat(seat, OrderId(uuid4()), timedelta(seconds=1))


async def test_the_rate_limit_is_per_user_and_resets(redis: Redis, namespace: str) -> None:
    limiter = RedisRateLimiter(redis, limit=3, window_seconds=1, namespace=namespace)
    user = UserId(uuid4())
    results = await asyncio.gather(*(limiter.acquire(str(user)) for _ in range(5)))
    assert Counter(results) == {None: 3, 1: 2}
    assert await limiter.acquire(str(uuid4())) is None
    await asyncio.sleep(1.1)
    assert await limiter.acquire(str(user)) is None


async def test_the_waiting_room_keeps_the_order_of_arrival(
    redis: Redis, namespace: str, now: datetime
) -> None:
    room, event = RedisWaitingRoom(redis, namespace), EventId(uuid4())
    first, second, abandoned = (OrderId(uuid4()) for _ in range(3))
    await room.enter(event, abandoned, now - timedelta(hours=2))
    await room.enter(event, first, now)
    await room.enter(event, second, now + timedelta(seconds=1))
    await room.enter(event, first, now + timedelta(seconds=2))  # Keeps its place.

    assert await room.position(event, abandoned) is None
    assert [await room.position(event, order) for order in (first, second)] == [1, 2]
    await room.leave(event, first)
    assert [await room.position(event, order) for order in (first, second)] == [None, 1]


async def test_order_views_never_go_back(
    redis: Redis, namespace: str, view: OrderView, now: datetime
) -> None:
    store = RedisOrderStatusStore(redis, namespace)
    assert await store.get(view.order_id) is None
    assert await store.create_queued(view) is None
    assert await store.create_queued(replace(view, seat_id=SeatId(uuid4()))) == view

    held = replace(view, status=OrderStatus.PENDING_PAYMENT, version=1, expires_at=now)
    paid = replace(view, status=OrderStatus.CONFIRMED, version=3)
    await store.put(paid)
    await store.put(held)
    await store.discard_queued(view.order_id)
    assert await store.get(view.order_id) == paid


async def test_a_queued_order_can_be_discarded(
    redis: Redis, namespace: str, view: OrderView
) -> None:
    store = RedisOrderStatusStore(redis, namespace)
    await store.create_queued(view)
    await store.discard_queued(view.order_id)
    assert await store.get(view.order_id) is None


async def test_subscribers_see_the_current_view_and_each_change_once(
    redis: Redis, namespace: str, view: OrderView
) -> None:
    store = RedisOrderStatusStore(redis, namespace)
    await store.create_queued(view)
    seen = []
    async with asyncio.timeout(10), aclosing(store.subscribe(view.order_id)) as views:
        async for current in views:
            seen.append(current.version)
            if current.version == 3:
                break
            await store.put(replace(view, version=current.version))  # Repeated, so ignored.
            await store.put(replace(view, version=current.version + 1))
    assert seen == [0, 1, 2, 3]


async def test_the_seat_map_keeps_the_newest_version(redis: Redis, namespace: str) -> None:
    store, event = RedisSeatMapStore(redis, namespace), EventId(uuid4())
    seat = SeatView(
        seat_id=SeatId(uuid4()),
        event_id=event,
        label="A-01",
        price_cents=1,
        status=SeatStatus.AVAILABLE,
        version=0,
    )
    held = replace(seat, status=SeatStatus.HELD, version=1)
    assert await store.list_by_event(event) == []
    for view in (seat, held, seat):
        await store.put(view)
    assert await store.get(event, seat.seat_id) == held
    assert await store.list_by_event(event) == [held]


async def test_an_unreachable_redis_is_a_transient_error() -> None:
    client = create_redis("redis://127.0.0.1:1/0")
    with pytest.raises(StorageUnavailableError):
        await RedisRateLimiter(client, 1, 1).acquire(str(uuid4()))
    await client.aclose()


async def test_many_streams_share_a_few_connections(
    redis: Redis, namespace: str, view: OrderView
) -> None:
    small = create_redis(str(os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6379/0")), 3)
    store = RedisOrderStatusStore(small, namespace)
    views = [replace(view, order_id=OrderId(uuid4())) for _ in range(200)]
    await asyncio.gather(*(store.put(view) for view in views))
    started = 0

    async def follow(order_id: OrderId) -> list[int]:
        nonlocal started
        seen = []
        async with aclosing(store.subscribe(order_id)) as changes:
            async for change in changes:
                assert change.order_id == order_id
                seen.append(change.version)
                started += 1
                if change.version == 1:
                    break
        return seen

    async with asyncio.timeout(20):
        followers = [asyncio.create_task(follow(view.order_id)) for view in views]
        while started < len(views):
            await asyncio.sleep(0.01)
        await asyncio.gather(*(store.put(replace(view, version=1)) for view in views))
        assert await asyncio.gather(*followers) == [[0, 1]] * len(views)
    await small.aclose()


async def test_a_broken_subscription_ends_the_streams_and_the_next_one_reconnects(
    redis: Redis, namespace: str, view: OrderView
) -> None:
    store = RedisOrderStatusStore(redis, namespace)
    await store.create_queued(view)
    async with asyncio.timeout(10):
        changes = store.subscribe(view.order_id)
        assert await anext(changes) == view
        for client in await redis.client_list():
            if client["psub"] == "1" and client["cmd"].startswith("psubscribe"):
                pattern_owner = client["id"]
        await redis.client_kill_filter(_id=pattern_owner)
        with pytest.raises(StorageUnavailableError):
            await anext(changes)

        again = store.subscribe(view.order_id)
        assert await anext(again) == view
        await store.put(replace(view, version=1))
        assert (await anext(again)).version == 1
        await again.aclose()


async def test_commands_get_a_connection_in_order_of_arrival(redis: Redis) -> None:
    small = create_redis(os.environ.get("TEST_REDIS_URL", "redis://127.0.0.1:6379/0"), 1)
    pool, order = small.connection_pool, []
    busy = await pool.get_connection()  # type: ignore[no-untyped-call]

    async def command(number: int) -> None:
        connection = await pool.get_connection()  # type: ignore[no-untyped-call]
        order.append(number)
        await asyncio.sleep(0)
        await pool.release(connection)

    waiting = [asyncio.create_task(command(number)) for number in range(5)]
    await asyncio.sleep(0.05)
    await pool.release(busy)
    late = asyncio.create_task(command(5))
    async with asyncio.timeout(5):
        await asyncio.gather(*waiting, late)
    assert order == [0, 1, 2, 3, 4, 5]
    await small.aclose()
