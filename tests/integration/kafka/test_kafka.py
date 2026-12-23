import asyncio
import json
from collections import defaultdict
from datetime import datetime
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, Message
from confluent_kafka.admin import AdminClient, ConfigResource  # type: ignore[attr-defined]
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.outbound.db.tables import outbox
from ticketing.adapters.outbound.kafka.admin import (
    TopicMismatchError,
    call_with_retries,
    create_topics,
)
from ticketing.adapters.outbound.kafka.producer import KafkaEventPublisher, KafkaProducer
from ticketing.adapters.outbound.outbox_relay import OutboxRelay
from ticketing.adapters.topics import TopicSpec
from ticketing.application.errors import MessagePublishError
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.domain.commands import RequestPayment
from ticketing.domain.value_objects import OrderId, UserId

from ..conftest import NewTopicName


def consume(config: dict[str, str], topic: str, count: int) -> list[Message]:
    """Read ``count`` messages, then check that no more arrive."""
    consumer = Consumer(
        {**config, "group.id": f"test-{uuid4().hex}", "auto.offset.reset": "earliest"}
    )
    consumer.subscribe([topic])
    messages = consumer.consume(count, timeout=20)
    messages += consumer.consume(1, timeout=0.5)
    consumer.close()
    assert all(message.error() is None for message in messages)
    return messages


def test_topics_are_created_once_with_their_settings(
    kafka_config: dict[str, str], new_topic_name: NewTopicName
) -> None:
    spec = TopicSpec(new_topic_name(), partitions=6, config={"cleanup.policy": "compact"})

    assert create_topics(kafka_config, [spec], 1) == [spec.name]
    assert create_topics(kafka_config, [spec], 1) == []

    resource = ConfigResource(ConfigResource.Type.TOPIC, spec.name)
    admin = AdminClient({**kafka_config})  # Its futures fail if it is garbage collected.
    config = call_with_retries(lambda: admin.describe_configs([resource])[resource].result())
    assert config["cleanup.policy"].value == "compact"

    with pytest.raises(TopicMismatchError):
        create_topics(kafka_config, [TopicSpec(spec.name, partitions=3)], 1)


async def test_messages_with_the_same_key_stay_in_order(
    kafka_config: dict[str, str], topic: str
) -> None:
    producer = KafkaProducer(kafka_config)
    await asyncio.gather(
        *(
            producer.send(topic, f"k{n % 5}".encode(), str(n).encode(), {"n": str(n)})
            for n in range(500)
        )
    )
    await producer.close()

    messages = await asyncio.to_thread(consume, kafka_config, topic, 500)

    by_key = defaultdict(list)
    partitions = defaultdict(set)
    for message in messages:
        key, value = message.key(), message.value()
        by_key[key].append(int(value or b""))
        partitions[key].add(message.partition())
        assert message.headers() == [("n", value)]
    assert by_key == {f"k{k}".encode(): list(range(k, 500, 5)) for k in range(5)}
    assert all(len(used) == 1 for used in partitions.values())


async def test_an_unknown_topic_is_a_publish_error(
    kafka_config: dict[str, str], new_topic_name: NewTopicName
) -> None:
    producer = KafkaProducer(kafka_config, delivery_timeout_ms=1_500)
    with pytest.raises(MessagePublishError):
        await producer.send(new_topic_name(), b"k", b"v", {})
    await producer.close()


async def test_an_unreachable_broker_is_a_publish_error() -> None:
    producer = KafkaProducer(
        {"bootstrap.servers": "127.0.0.1:1", "log_level": "0"}, delivery_timeout_ms=1_000
    )
    with pytest.raises(MessagePublishError):
        await producer.send("any", b"k", b"v", {})
    await producer.close()


async def test_event_publisher_sends_the_encoded_message(now: datetime) -> None:
    sent = []

    class Recorder:
        async def send(self, *args: object) -> None:
            sent.append(args)

    command = RequestPayment(occurred_at=now, order_id=OrderId(uuid4()), user_id=UserId(uuid4()))
    await KafkaEventPublisher(Recorder()).publish(command)

    [(topic, key, value, headers)] = sent
    assert (topic, key) == ("ticket.payment.requested", str(command.user_id).encode())
    assert isinstance(value, bytes)
    assert json.loads(value)["message_id"] == str(command.message_id)
    assert headers == {
        "message_id": str(command.message_id),
        "message_type": "payment.requested",
        "schema_version": "1",
    }


async def test_two_relays_deliver_every_committed_message_in_order(
    kafka_config: dict[str, str],
    topic: str,
    engine: AsyncEngine,
    new_uow: UnitOfWorkFactory,
    now: datetime,
) -> None:
    users = [UserId(uuid4()) for _ in range(10)]
    expected = defaultdict(list)
    async with new_uow() as uow:
        for n in range(300):
            command = RequestPayment(
                occurred_at=now, order_id=OrderId(uuid4()), user_id=users[n % 10]
            )
            await uow.outbox.add(command)
            expected[str(command.user_id).encode()].append(str(command.message_id))
        await uow.commit()
    async with new_uow() as uow:  # Rolled back, so it must never reach Kafka.
        await uow.outbox.add(
            RequestPayment(occurred_at=now, order_id=OrderId(uuid4()), user_id=users[0])
        )
    async with engine.begin() as connection:
        await connection.execute(update(outbox).values(topic=topic))

    producers = [KafkaProducer(kafka_config) for _ in range(2)]
    stop = asyncio.Event()
    relays = [
        asyncio.create_task(
            OutboxRelay(engine, producer, batch_size=40, poll_interval=0.01).run(stop)
        )
        for producer in producers
    ]
    pending = select(func.count()).select_from(outbox).where(outbox.c.published_at.is_(None))
    async with asyncio.timeout(20):
        while True:
            async with engine.connect() as connection:
                if await connection.scalar(pending) == 0:
                    break
            await asyncio.sleep(0.05)
        stop.set()
        await asyncio.gather(*relays)
        await asyncio.gather(*(producer.close() for producer in producers))

    messages = await asyncio.to_thread(consume, kafka_config, topic, 300)
    received = defaultdict(list)
    for message in messages:
        received[message.key()].append(json.loads(message.value() or b"")["message_id"])
    assert received == expected
