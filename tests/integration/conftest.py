"""Services for the integration tests.

PostgreSQL: ``TEST_DATABASE_URL`` if set, or an embedded server.
Kafka: ``TEST_KAFKA_BOOTSTRAP_SERVERS``, or localhost:9092 as published by Docker Compose.
Redis: ``TEST_REDIS_URL``, or localhost:6379 as published by Docker Compose.

Each run creates its own database, topics and keys and deletes them at the end, so existing data
is safe.
"""

import os
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from pydantic import SecretStr
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import create_engine as create_sync_engine
from sqlalchemy import insert, make_url, text
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.outbound.db.tables import events, metadata, seats
from ticketing.adapters.outbound.db.unit_of_work import (
    PostgresUnitOfWorkFactory,
    create_engine,
)
from ticketing.adapters.outbound.kafka.admin import call_with_retries, create_topics
from ticketing.adapters.outbound.redis.client import create_redis
from ticketing.adapters.topics import TopicSpec
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.domain.value_objects import SeatId
from ticketing.infrastructure.config import DatabaseSettings

ROOT = Path(__file__).parents[2]

type NewTopicName = Callable[[], str]
type SeedSeats = Callable[[int], Awaitable[list[SeatId]]]


def alembic_config(url: str) -> Config:
    config = Config(ROOT / "alembic.ini")
    config.set_main_option("sqlalchemy.url", url.replace("%", "%%"))
    return config


@contextmanager
def temporary_database(server_url: str) -> Iterator[str]:
    name = f"ticketing_test_{uuid4().hex}"
    admin = create_sync_engine(server_url, isolation_level="AUTOCOMMIT")
    with admin.connect() as connection:
        connection.execute(text(f"CREATE DATABASE {name}"))
    try:
        yield make_url(server_url).set(database=name).render_as_string(hide_password=False)
    finally:
        with admin.connect() as connection:
            connection.execute(text(f"DROP DATABASE {name} WITH (FORCE)"))
        admin.dispose()


@pytest.fixture(scope="session")
def server_url(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    url = os.environ.get("TEST_DATABASE_URL")
    if url:
        yield DatabaseSettings(url=SecretStr(url)).url.get_secret_value()
        return
    pgserver = pytest.importorskip("pgserver", reason="set TEST_DATABASE_URL to run these tests")
    server = pgserver.get_server(tmp_path_factory.mktemp("postgres"), cleanup_mode="stop")
    yield DatabaseSettings(url=server.get_uri()).url.get_secret_value()
    server.cleanup()


@pytest.fixture(scope="session")
def database_url(server_url: str) -> Iterator[str]:
    with temporary_database(server_url) as url:
        command.upgrade(alembic_config(url), "head")
        yield url


@pytest.fixture
async def engine(database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = create_engine(database_url, pool_size=20)
    yield engine
    tables = ", ".join(table.name for table in metadata.sorted_tables)
    async with engine.begin() as connection:
        await connection.execute(text(f"TRUNCATE {tables}"))
    await engine.dispose()


@pytest.fixture
def new_uow(engine: AsyncEngine) -> UnitOfWorkFactory:
    return PostgresUnitOfWorkFactory(engine)


@pytest.fixture
def now() -> datetime:
    return datetime(2026, 1, 1, 12, 0, tzinfo=UTC)


@pytest.fixture
def seed_seats(engine: AsyncEngine, now: datetime) -> SeedSeats:
    """Create one event with the given number of seats."""

    async def seed(count: int) -> list[SeatId]:
        event_id = uuid4()
        ids = [SeatId(uuid4()) for _ in range(count)]
        async with engine.begin() as connection:
            await connection.execute(
                insert(events).values(id=event_id, name="Concert", starts_at=now)
            )
            await connection.execute(
                insert(seats),
                [
                    {"id": id_, "event_id": event_id, "label": f"A-{n}", "price_cents": 5_000}
                    for n, id_ in enumerate(ids)
                ],
            )
        return ids

    return seed


@pytest.fixture(scope="session")
def kafka_config() -> dict[str, str]:
    servers = os.environ.get("TEST_KAFKA_BOOTSTRAP_SERVERS")
    config = {"bootstrap.servers": servers or "localhost:9092"}
    try:
        AdminClient({**config, "log_level": 0}).list_topics(timeout=5)
    except KafkaException:
        if servers:  # Asked for explicitly, so a missing broker is a failure.
            raise
        pytest.skip("Kafka is not running: docker compose up -d kafka")
    return config


@pytest.fixture
def new_topic_name(kafka_config: dict[str, str]) -> Iterator[NewTopicName]:
    """Give out unique topic names and delete those topics afterwards."""
    names: list[str] = []

    def new() -> str:
        names.append(f"test.{uuid4().hex}")
        return names[-1]

    yield new
    if names:
        admin = AdminClient({**kafka_config})  # Its futures fail if it is garbage collected.
        for name in names:
            try:
                call_with_retries(lambda name=name: admin.delete_topics([name])[name].result())  # type: ignore[misc]
            except KafkaException as error:
                # The test may not have created it.
                if error.args[0].code() != KafkaError.UNKNOWN_TOPIC_OR_PART:
                    raise


@pytest.fixture
def topic(kafka_config: dict[str, str], new_topic_name: NewTopicName) -> str:
    name = new_topic_name()
    create_topics(kafka_config, [TopicSpec(name, partitions=3)], replication_factor=1)
    return name


@pytest.fixture
def namespace() -> str:
    """Prefix for the Redis keys of one test."""
    return f"test:{uuid4().hex}:"


@pytest.fixture
async def redis(namespace: str) -> AsyncIterator[Redis]:
    url = os.environ.get("TEST_REDIS_URL")
    client = create_redis(url or "redis://127.0.0.1:6379/0")
    try:
        await client.ping()
    except RedisError:
        await client.aclose()
        if url:  # Asked for explicitly, so a missing server is a failure.
            raise
        pytest.skip("Redis is not running: docker compose up -d redis")
    yield client
    async for key in client.scan_iter(f"{namespace}*"):
        await client.delete(key)
    await client.aclose()
