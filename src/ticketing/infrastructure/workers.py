"""Background processes. Each one runs until ``stop`` is set."""

import asyncio
from collections.abc import Awaitable, Callable, Mapping

import structlog

from ticketing.adapters import topics
from ticketing.adapters.inbound.kafka.failures import (
    DeadLetterRecorder,
    FailureRouter,
    RetryForwarder,
    with_retries,
)
from ticketing.adapters.inbound.kafka.handlers import handle_with
from ticketing.adapters.inbound.kafka.worker import ConsumerWorker
from ticketing.adapters.inbound.periodic import run_periodically
from ticketing.adapters.outbound.clock import SystemClock
from ticketing.adapters.outbound.db.maintenance import purge_history
from ticketing.adapters.outbound.db.unit_of_work import PostgresUnitOfWorkFactory
from ticketing.adapters.outbound.outbox_relay import OutboxRelay
from ticketing.adapters.outbound.payment.simulated import SimulatedPaymentGateway
from ticketing.adapters.outbound.redis.admission import RedisLockService, RedisWaitingRoom
from ticketing.adapters.outbound.redis.read_models import (
    RedisOrderStatusStore,
    RedisSeatMapStore,
)
from ticketing.application.use_cases.dead_letters import HandleDeadLetter
from ticketing.application.use_cases.process_payment import ProcessPayment
from ticketing.application.use_cases.project_state import ProjectOrderStatus, ProjectSeatState
from ticketing.application.use_cases.release_expired_reservations import (
    ReleaseExpiredReservations,
)
from ticketing.application.use_cases.reserve_ticket import CONSUMER_GROUP, ReserveTicket
from ticketing.domain.commands import RequestPayment, RequestReservation
from ticketing.domain.events import OrderStatusChanged, SeatStateChanged
from ticketing.infrastructure.config import (
    BookingSettings,
    KafkaSettings,
    OutboxSettings,
    PaymentSettings,
)
from ticketing.infrastructure.container import database, producer, redis_client

type Worker = Callable[[asyncio.Event], Awaitable[None]]

log = structlog.get_logger(__name__)

_EXPIRATION_INTERVAL_SECONDS = 1.0
_PURGE_INTERVAL_SECONDS = 3600.0
# Payments are slow. A small batch keeps each round far below the 5 minutes Kafka allows.
_PAYMENT_BATCH_SIZE = 10


async def outbox_relay(stop: asyncio.Event) -> None:
    settings = OutboxSettings()
    async with database(pool_size=1) as engine, producer() as sender:
        relay = OutboxRelay(engine, sender, settings.batch_size, settings.poll_interval_seconds)
        await relay.run(stop)


async def reservation_worker(stop: asyncio.Event) -> None:
    clock = SystemClock()
    async with database() as engine, producer() as sender:
        use_case = ReserveTicket(
            PostgresUnitOfWorkFactory(engine), clock, BookingSettings().hold_for
        )
        handler = with_retries(
            handle_with({RequestReservation: use_case}), FailureRouter(sender, clock)
        )
        await ConsumerWorker(
            KafkaSettings().client_config(),
            CONSUMER_GROUP,
            [topics.RESERVATION_REQUESTED],
            handler,
        ).run(stop)


async def payment_worker(stop: asyncio.Event) -> None:
    clock, settings = SystemClock(), PaymentSettings()
    gateway = SimulatedPaymentGateway(
        latency_seconds=settings.latency_ms / 1000,
        decline_rate=settings.decline_rate,
        unavailable_rate=settings.unavailable_rate,
        timeout_rate=settings.timeout_rate,
    )
    async with database() as engine, producer() as sender:
        use_case = ProcessPayment(PostgresUnitOfWorkFactory(engine), gateway, clock)
        handler = with_retries(
            handle_with({RequestPayment: use_case}), FailureRouter(sender, clock)
        )
        await ConsumerWorker(
            KafkaSettings().client_config(),
            "payment-worker",
            [topics.PAYMENT_REQUESTED],
            handler,
            batch_size=_PAYMENT_BATCH_SIZE,
        ).run(stop)


async def retry_worker(stop: asyncio.Event) -> None:
    clock = SystemClock()
    async with producer() as sender:
        await ConsumerWorker(
            KafkaSettings().client_config(),
            "retry-worker",
            [topics.RETRY_5S, topics.RETRY_30S],
            RetryForwarder(sender, FailureRouter(sender, clock), clock),
        ).run(stop)


async def dlq_worker(stop: asyncio.Event) -> None:
    clock = SystemClock()
    async with database() as engine:
        handler = DeadLetterRecorder(
            HandleDeadLetter(PostgresUnitOfWorkFactory(engine), clock), clock
        )
        await ConsumerWorker(
            KafkaSettings().client_config(), "dlq-worker", [topics.DLQ], handler
        ).run(stop)


async def projector(stop: asyncio.Event) -> None:
    """Copy orders and seats to Redis for the API.

    It reads the compacted seat topic from the beginning on every start, so an empty Redis is
    filled again.
    """
    clock = SystemClock()
    async with redis_client() as redis, producer() as sender:
        project_order = ProjectOrderStatus(
            RedisOrderStatusStore(redis), RedisWaitingRoom(redis), RedisLockService(redis)
        )
        project_seat = ProjectSeatState(RedisSeatMapStore(redis))
        handler = with_retries(
            handle_with({OrderStatusChanged: project_order, SeatStateChanged: project_seat}),
            FailureRouter(sender, clock),
        )
        await ConsumerWorker(
            KafkaSettings().client_config(),
            "projector",
            [topics.ORDER_EVENTS, topics.SEAT_STATE],
            handler,
            batch_size=200,
            replay_topics=[topics.SEAT_STATE],
        ).run(stop)


async def expiration_worker(stop: asyncio.Event) -> None:
    """Release unpaid seats every second and delete old history every hour."""
    clock = SystemClock()
    async with database(pool_size=2) as engine:
        release = ReleaseExpiredReservations(PostgresUnitOfWorkFactory(engine), clock)

        async def release_batch() -> bool:
            expired = await release()
            if expired:
                log.info("reservations_expired", count=expired)
            return expired == release.batch_size

        async def purge() -> bool:
            log.info("history_purged", rows=await purge_history(engine, clock.now()))
            return False

        async with asyncio.TaskGroup() as group:
            group.create_task(run_periodically(release_batch, _EXPIRATION_INTERVAL_SECONDS, stop))
            group.create_task(run_periodically(purge, _PURGE_INTERVAL_SECONDS, stop))


async def run_together(workers: Mapping[str, Worker], stop: asyncio.Event) -> None:
    """Run several workers in this process. If one fails, all of them end.

    A platform that restarts failed processes then starts them all again.
    """

    async def run(name: str, worker: Worker) -> None:
        structlog.contextvars.bind_contextvars(process=name)  # Only affects this task.
        await worker(stop)

    async with asyncio.TaskGroup() as group:
        for name, worker in workers.items():
            group.create_task(run(name, worker))
