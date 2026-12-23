"""Relay behavior against PostgreSQL, with a fake broker that can fail."""

import asyncio
import json
from datetime import datetime
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.outbound.db.tables import outbox
from ticketing.adapters.outbound.outbox_relay import BatchResult, OutboxRelay
from ticketing.application.errors import MessagePublishError
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.domain.events import SeatStateChanged
from ticketing.domain.state_machine import SeatStatus
from ticketing.domain.value_objects import EventId, SeatId


class FakeBroker:
    def __init__(self) -> None:
        self.received: list[tuple[str, int]] = []
        self.failures: dict[tuple[str, int], Exception] = {}
        self.gate = asyncio.Event()
        self.gate.set()

    async def send(
        self, topic: str, key: bytes | None, value: bytes | None, headers: dict[str, str]
    ) -> None:
        assert key is not None
        assert value is not None
        payload = json.loads(value)
        assert headers["message_id"] == payload["message_id"]
        message = (key.decode(), payload["data"]["version"])
        await self.gate.wait()
        if message in self.failures:
            raise self.failures.pop(message)
        self.received.append(message)


@pytest.fixture
def broker() -> FakeBroker:
    return FakeBroker()


async def store(
    new_uow: UnitOfWorkFactory, now: datetime, versions: int, seat: SeatId | None = None
) -> str:
    """Store consecutive versions of one seat and return its key."""
    seat = seat or SeatId(uuid4())
    async with new_uow() as uow:
        for version in range(1, versions + 1):
            await uow.outbox.add(
                SeatStateChanged(
                    occurred_at=now,
                    seat_id=seat,
                    event_id=EventId(uuid4()),
                    label="A-1",
                    price_cents=1,
                    status=SeatStatus.HELD,
                    version=version,
                )
            )
        await uow.commit()
    return str(seat)


async def pending(engine: AsyncEngine) -> int:
    async with engine.connect() as connection:
        query = select(func.count()).select_from(outbox).where(outbox.c.published_at.is_(None))
        return await connection.scalar(query) or 0


async def test_publishes_in_order_and_only_once(
    engine: AsyncEngine, new_uow: UnitOfWorkFactory, broker: FakeBroker, now: datetime
) -> None:
    key = await store(new_uow, now, versions=5)
    relay = OutboxRelay(engine, broker, batch_size=3)

    assert await relay.publish_batch() == BatchResult(published=3)
    assert await relay.publish_batch() == BatchResult(published=2)
    assert await relay.publish_batch() == BatchResult()
    assert broker.received == [(key, n) for n in range(1, 6)]
    assert await pending(engine) == 0


async def test_after_a_failure_the_newest_version_is_still_the_last_one_sent(
    engine: AsyncEngine, new_uow: UnitOfWorkFactory, broker: FakeBroker, now: datetime
) -> None:
    broken = await store(new_uow, now, versions=3)
    healthy = await store(new_uow, now, versions=1)
    broker.failures[broken, 2] = MessagePublishError("timeout")
    relay = OutboxRelay(engine, broker)

    assert await relay.publish_batch() == BatchResult(published=2, failed=2)
    assert await relay.publish_batch() == BatchResult(published=2)

    assert broker.received.count((healthy, 1)) == 1
    assert [version for key, version in broker.received if key == broken] == [1, 3, 2, 3]


async def test_a_crash_before_the_commit_loses_nothing(
    engine: AsyncEngine, new_uow: UnitOfWorkFactory, broker: FakeBroker, now: datetime
) -> None:
    key = await store(new_uow, now, versions=2)
    broker.failures[key, 2] = RuntimeError("crash")
    relay = OutboxRelay(engine, broker)

    with pytest.raises(RuntimeError):
        await relay.publish_batch()
    assert await pending(engine) == 2

    assert await relay.publish_batch() == BatchResult(published=2)
    assert broker.received == [(key, 1), (key, 1), (key, 2)]


async def test_only_one_relay_works_at_a_time(
    engine: AsyncEngine, new_uow: UnitOfWorkFactory, broker: FakeBroker, now: datetime
) -> None:
    await store(new_uow, now, versions=1)
    broker.gate.clear()
    active = asyncio.create_task(OutboxRelay(engine, broker).publish_batch())
    await asyncio.sleep(0.2)

    assert await OutboxRelay(engine, broker).publish_batch() == BatchResult()

    broker.gate.set()
    assert await active == BatchResult(published=1)


async def test_run_recovers_from_failures_and_finishes_the_batch_when_stopped(
    engine: AsyncEngine, new_uow: UnitOfWorkFactory, broker: FakeBroker, now: datetime
) -> None:
    key = await store(new_uow, now, versions=1)
    broker.failures[key, 1] = MessagePublishError("timeout")
    stop = asyncio.Event()
    running = asyncio.create_task(OutboxRelay(engine, broker, poll_interval=0.01).run(stop))
    async with asyncio.timeout(5):
        while await pending(engine):
            await asyncio.sleep(0.01)

        broker.gate.clear()
        await store(new_uow, now, versions=1)
        await asyncio.sleep(0.2)
        stop.set()
        await asyncio.sleep(0.05)
        assert not running.done()
        broker.gate.set()
        await running

    assert await pending(engine) == 0
