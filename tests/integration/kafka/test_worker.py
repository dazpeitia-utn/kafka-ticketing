"""The consumer loop against real Kafka."""

import asyncio
import time
from collections import Counter, defaultdict
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition

from ticketing.adapters.inbound.kafka.worker import (
    ConsumerWorker,
    PausePartition,
    Record,
    RecordHandler,
)
from ticketing.adapters.outbound.kafka.producer import KafkaProducer


async def produce(config: dict[str, str], topic: str, count: int, keys: int = 10) -> None:
    producer = KafkaProducer(config)
    await asyncio.gather(
        *(producer.send(topic, f"k{n % keys}".encode(), str(n).encode(), {}) for n in range(count))
    )
    await producer.close()


@asynccontextmanager
async def running(
    config: dict[str, str], group: str, topic: str, handler: RecordHandler
) -> AsyncIterator[None]:
    stop = asyncio.Event()
    task = asyncio.create_task(ConsumerWorker(config, group, [topic], handler).run(stop))
    try:
        yield
    finally:
        stop.set()
        await task


async def eventually(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(25):
        while not condition():
            await asyncio.sleep(0.02)


def committed(config: dict[str, str], group: str, topic: str) -> int:
    consumer = Consumer({**config, "group.id": group})
    offsets = consumer.committed([TopicPartition(topic, n) for n in range(3)], timeout=10)
    consumer.close()
    return sum(max(partition.offset, 0) for partition in offsets)


@pytest.fixture
def group() -> str:
    return f"test-{uuid4().hex}"


async def test_records_are_handled_in_order_and_committed(
    kafka_config: dict[str, str], topic: str, group: str
) -> None:
    await produce(kafka_config, topic, 300)
    seen = defaultdict(list)

    async def handler(record: Record) -> None:
        await asyncio.sleep(0)
        seen[record.key].append(int(record.value or b""))

    async with running(kafka_config, group, topic, handler):
        await eventually(lambda: sum(map(len, seen.values())) >= 300)

    assert seen == {f"k{k}".encode(): list(range(k, 300, 10)) for k in range(10)}
    assert await asyncio.to_thread(committed, kafka_config, group, topic) == 300


async def test_a_crash_repeats_the_records_that_were_not_committed(
    kafka_config: dict[str, str], topic: str, group: str
) -> None:
    await produce(kafka_config, topic, 30)
    seen: Counter[bytes | None] = Counter()

    async def crash(record: Record) -> None:
        seen[record.value] += 1
        if sum(seen.values()) == 10:
            raise RuntimeError("crash")

    async def handler(record: Record) -> None:
        seen[record.value] += 1

    with pytest.raises(ExceptionGroup):
        await ConsumerWorker(kafka_config, group, [topic], crash).run(asyncio.Event())
    async with running(kafka_config, group, topic, handler):
        await eventually(lambda: len(seen) == 30)

    assert await asyncio.to_thread(committed, kafka_config, group, topic) == 30


async def test_a_paused_partition_waits_without_losing_order_or_blocking_others(
    kafka_config: dict[str, str], topic: str, group: str
) -> None:
    await produce(kafka_config, topic, 60)
    seen = defaultdict(list)
    pauses: list[float] = []
    finished_at: dict[int, float] = {}

    async def handler(record: Record) -> None:
        if record.partition == 0 and record.offset == 3 and len(pauses) < 2:
            pauses.append(time.monotonic())
            raise PausePartition(1.0)
        seen[record.partition].append(record.offset)
        finished_at[record.partition] = time.monotonic()

    async with running(kafka_config, group, topic, handler):
        await eventually(lambda: sum(map(len, seen.values())) >= 60)

    assert all(offsets == list(range(len(offsets))) for offsets in seen.values())
    assert pauses[1] - pauses[0] >= 1.0
    others = [moment for partition, moment in finished_at.items() if partition != 0]
    assert others
    assert max(others) < pauses[1]


async def test_a_second_worker_takes_over_part_of_the_partitions(
    kafka_config: dict[str, str], topic: str, group: str
) -> None:
    seen: Counter[bytes | None] = Counter()
    by_worker: dict[str, set[int]] = {"a": set(), "b": set()}

    def worker(name: str) -> RecordHandler:
        async def handler(record: Record) -> None:
            seen[record.value] += 1
            by_worker[name].add(record.partition)

        return handler

    async with running(kafka_config, group, topic, worker("a")):
        await produce(kafka_config, topic, 30)
        await eventually(lambda: len(seen) == 30)
        async with running(kafka_config, group, topic, worker("b")):
            async with asyncio.timeout(25):
                while not by_worker["b"]:
                    await produce(kafka_config, topic, 30)
                    await asyncio.sleep(0.2)
        before = sum(seen.values())
        await produce(kafka_config, topic, 30)
        await eventually(lambda: sum(seen.values()) == before + 30)

    total = await asyncio.to_thread(committed, kafka_config, group, topic)
    assert sum(seen.values()) == total  # Nothing lost or repeated in a clean handover.
