"""Builds the adapters each process needs and closes them at the end."""

import secrets
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import timedelta

import structlog
from redis.asyncio import Redis
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.inbound.api.services import ApiServices
from ticketing.adapters.inbound.kafka.failures import KafkaDeadLetterReplayer
from ticketing.adapters.outbound.clock import SystemClock
from ticketing.adapters.outbound.db.unit_of_work import (
    PostgresUnitOfWorkFactory,
    create_engine,
    translate_errors,
)
from ticketing.adapters.outbound.kafka.producer import KafkaEventPublisher, KafkaProducer
from ticketing.adapters.outbound.redis.admission import (
    RedisLockService,
    RedisRateLimiter,
    RedisWaitingRoom,
)
from ticketing.adapters.outbound.redis.client import create_redis
from ticketing.adapters.outbound.redis.client import translate_errors as translate_redis_errors
from ticketing.adapters.outbound.redis.read_models import (
    RedisOrderStatusStore,
    RedisSeatMapStore,
)
from ticketing.adapters.outbound.security.passwords import Argon2PasswordHasher
from ticketing.adapters.outbound.security.tokens import JwtTokenIssuer
from ticketing.application.use_cases.accounts import (
    GetAccount,
    LogIn,
    RequireRole,
    Sessions,
    SignUp,
    StartGuestSession,
)
from ticketing.application.use_cases.create_event import CreateEvent
from ticketing.application.use_cases.dead_letters import (
    DiscardDeadLetter,
    ListDeadLetters,
    ReplayDeadLetter,
)
from ticketing.application.use_cases.payment_reviews import (
    CancelReviewedOrder,
    ConfirmReviewedOrder,
    ListPaymentReviews,
)
from ticketing.application.use_cases.queries import (
    GetEvent,
    GetOrder,
    GetSeatMap,
    ListEvents,
    ListOrders,
    WatchOrder,
)
from ticketing.application.use_cases.request_payment import RequestOrderPayment
from ticketing.application.use_cases.submit_booking import SubmitBooking
from ticketing.infrastructure.config import (
    ApiSettings,
    DatabaseSettings,
    KafkaSettings,
    RedisSettings,
)

log = structlog.get_logger(__name__)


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


@asynccontextmanager
async def redis_client() -> AsyncIterator[Redis]:
    redis = create_redis(RedisSettings().url.get_secret_value())
    try:
        yield redis
    finally:
        await redis.aclose()


@asynccontextmanager
async def api_services() -> AsyncIterator[ApiServices]:
    settings, clock = ApiSettings(), SystemClock()
    async with database() as engine, redis_client() as redis, producer() as sender:
        new_uow = PostgresUnitOfWorkFactory(engine)
        statuses = RedisOrderStatusStore(redis)
        seat_map = RedisSeatMapStore(redis)
        waiting_room = RedisWaitingRoom(redis)

        passwords = Argon2PasswordHasher()
        sessions = Sessions(
            JwtTokenIssuer(_token_secret(settings)),
            clock,
            timedelta(minutes=settings.token_minutes),
        )

        async def check_postgres() -> None:
            with translate_errors():
                async with engine.connect() as connection:
                    await connection.execute(text("SELECT 1"))

        async def check_redis() -> None:
            with translate_redis_errors():
                await redis.ping()

        yield ApiServices(
            sessions=sessions,
            sign_up=SignUp(new_uow, passwords, sessions),
            log_in=LogIn(
                new_uow, passwords, sessions, RedisRateLimiter(redis, limit=10, window_seconds=900)
            ),
            start_guest_session=StartGuestSession(sessions, settings.demo_mode),
            get_account=GetAccount(new_uow),
            require_role=RequireRole(new_uow),
            address_limiter=RedisRateLimiter(redis, settings.auth_rate_limit, window_seconds=60),
            submit_booking=SubmitBooking(
                KafkaEventPublisher(sender),
                statuses,
                seat_map,
                RedisLockService(redis),
                waiting_room,
                RedisRateLimiter(redis, settings.rate_limit, settings.rate_window_seconds),
                new_uow,
                clock,
            ),
            get_order=GetOrder(statuses, waiting_room, new_uow),
            watch_order=WatchOrder(statuses),
            list_orders=ListOrders(new_uow),
            request_payment=RequestOrderPayment(new_uow, clock, settings.demo_mode),
            list_events=ListEvents(new_uow),
            get_event=GetEvent(new_uow),
            get_seat_map=GetSeatMap(seat_map, new_uow),
            create_event=CreateEvent(new_uow, clock),
            list_payment_reviews=ListPaymentReviews(new_uow),
            confirm_reviewed_order=ConfirmReviewedOrder(new_uow, clock),
            cancel_reviewed_order=CancelReviewedOrder(new_uow, clock),
            list_dead_letters=ListDeadLetters(new_uow),
            replay_dead_letter=ReplayDeadLetter(new_uow, KafkaDeadLetterReplayer(sender)),
            discard_dead_letter=DiscardDeadLetter(new_uow),
            readiness_checks={
                "postgres": check_postgres,
                "redis": check_redis,
                "kafka": sender.check,
            },
        )


def _token_secret(settings: ApiSettings) -> str:
    if settings.token_secret is not None:
        return settings.token_secret.get_secret_value()
    log.warning("temporary_token_secret", hint="set API_TOKEN_SECRET to keep sessions on restart")
    return secrets.token_hex(32)
