"""Builds the adapters each process needs and closes them at the end."""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass

from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.inbound.kafka.failures import KafkaDeadLetterReplayer
from ticketing.adapters.outbound.db.unit_of_work import PostgresUnitOfWorkFactory, create_engine
from ticketing.adapters.outbound.kafka.producer import KafkaProducer
from ticketing.application.use_cases.dead_letters import (
    DiscardDeadLetter,
    ListDeadLetters,
    ReplayDeadLetter,
)
from ticketing.infrastructure.config import DatabaseSettings, KafkaSettings


@asynccontextmanager
async def database(pool_size: int | None = None) -> AsyncIterator[AsyncEngine]:
    settings = DatabaseSettings()
    engine = create_engine(settings.url.get_secret_value(), pool_size or settings.pool_size)
    try:
        yield engine
    finally:
        await engine.dispose()


@asynccontextmanager
async def producer() -> AsyncIterator[KafkaProducer]:
    kafka_producer = KafkaProducer(KafkaSettings().client_config())
    try:
        yield kafka_producer
    finally:
        await kafka_producer.close()


@dataclass(frozen=True, slots=True)
class DeadLetterTools:
    list: ListDeadLetters
    replay: ReplayDeadLetter
    discard: DiscardDeadLetter


@asynccontextmanager
async def dead_letter_tools() -> AsyncIterator[DeadLetterTools]:
    async with database(pool_size=1) as engine, producer() as sender:
        new_uow = PostgresUnitOfWorkFactory(engine)
        yield DeadLetterTools(
            ListDeadLetters(new_uow),
            ReplayDeadLetter(new_uow, KafkaDeadLetterReplayer(sender)),
            DiscardDeadLetter(new_uow),
        )
