"""Entry point of every process: ``ticketing <command>``."""

import argparse
import asyncio
import getpass
import json
import os
import signal
import sys
from datetime import UTC, datetime, timedelta
from functools import partial
from uuid import UUID

import structlog
import uvicorn
from prometheus_client import start_http_server

from ticketing.adapters.inbound.api.app import create_app
from ticketing.adapters.outbound.clock import SystemClock
from ticketing.adapters.outbound.db.unit_of_work import PostgresUnitOfWorkFactory
from ticketing.adapters.outbound.kafka.admin import create_topics
from ticketing.adapters.outbound.security.passwords import Argon2PasswordHasher
from ticketing.adapters.topics import TOPICS
from ticketing.application.errors import ApplicationError
from ticketing.application.models import DeadLetter, DeadLetterStatus
from ticketing.application.use_cases.accounts import SaveAccount
from ticketing.application.use_cases.create_event import CreateEvent, seat_labels
from ticketing.domain.entities import UserRole
from ticketing.domain.exceptions import DomainError
from ticketing.domain.value_objects import Email, Money
from ticketing.infrastructure import container, workers
from ticketing.infrastructure.config import ApiSettings, KafkaSettings, MetricsSettings
from ticketing.infrastructure.logging import configure_logging

log = structlog.get_logger(__name__)

WORKERS: dict[str, workers.Worker] = {
    "outbox-relay": workers.outbox_relay,
    "reservation-worker": workers.reservation_worker,
    "payment-worker": workers.payment_worker,
    "retry-worker": workers.retry_worker,
    "dlq-worker": workers.dlq_worker,
    "expiration-worker": workers.expiration_worker,
    "projector": workers.projector,
}


def main() -> None:
    arguments = _parse_arguments()
    configure_logging()
    structlog.contextvars.bind_contextvars(process=arguments.command)
    if arguments.command == "create-topics":
        _create_topics()
    elif arguments.command == "api":
        _run_api()
    elif arguments.command == "create-event":
        asyncio.run(_create_event(arguments))
    elif arguments.command == "save-user":
        try:
            asyncio.run(_save_user(arguments))
        except (ApplicationError, DomainError) as error:
            sys.exit(str(error))
    elif arguments.command == "dlq":
        try:
            asyncio.run(_manage_dead_letters(arguments))
        except ApplicationError as error:
            sys.exit(str(error))
    elif arguments.command == "all-workers":
        asyncio.run(_run_worker(partial(workers.run_together, WORKERS)))
    else:
        asyncio.run(_run_worker(WORKERS[arguments.command]))


def _parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="ticketing")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("create-topics", help="create the missing Kafka topics")
    commands.add_parser("api", help="run the HTTP API")
    event = commands.add_parser("create-event", help="put an event on sale")
    event.add_argument("name")
    event.add_argument("--rows", type=int, default=5)
    event.add_argument("--seats-per-row", type=int, default=10)
    event.add_argument("--price-cents", type=int, default=5_000)
    user = commands.add_parser(
        "save-user",
        help="create an account, or replace its role and password",
        description="The password comes from USER_PASSWORD, or is asked for.",
    )
    user.add_argument("email")
    user.add_argument("--role", type=UserRole, choices=list(UserRole), required=True)
    commands.add_parser("all-workers", help="run every worker in one process")
    for name in WORKERS:
        commands.add_parser(name, help=f"run the {name} process")

    dlq = commands.add_parser("dlq", help="inspect and replay failed messages")
    actions = dlq.add_subparsers(dest="action", required=True)
    list_ = actions.add_parser("list", help="print failed messages, one JSON object per line")
    list_.add_argument("--status", type=DeadLetterStatus, default=DeadLetterStatus.PENDING)
    list_.add_argument("--limit", type=int, default=50)
    for name, help_ in (
        ("replay", "send a message back to its original topic"),
        ("discard", "mark a message as not worth replaying"),
    ):
        actions.add_parser(name, help=help_).add_argument("id", type=UUID)
    return parser.parse_args()


def _create_topics() -> None:
    settings = KafkaSettings()
    created = create_topics(settings.client_config(), TOPICS, settings.replication_factor)
    log.info("topics_ready", created=created, total=len(TOPICS))


def _run_api() -> None:
    settings = ApiSettings()
    app = create_app(
        container.api_services,
        [origin.strip() for origin in settings.cors_origins.split(",") if origin.strip()],
    )
    uvicorn.run(
        app,
        host=settings.host,
        port=settings.port,
        log_config=None,
        access_log=False,
        # Longer than the idle limit of most proxies, or they reuse connections already closed.
        timeout_keep_alive=75,
        # Live streams never end by themselves.
        timeout_graceful_shutdown=5,
    )


async def _create_event(arguments: argparse.Namespace) -> None:
    async with container.database(pool_size=1) as engine:
        create_event = CreateEvent(PostgresUnitOfWorkFactory(engine), SystemClock())
        event = await create_event(
            arguments.name,
            datetime.now(UTC) + timedelta(days=30),
            seat_labels(arguments.rows, arguments.seats_per_row),
            Money(arguments.price_cents),
        )
    log.info("event_created", id=str(event.id), name=event.name)


async def _save_user(arguments: argparse.Namespace) -> None:
    # Never as an argument, which other programs could read.
    password = os.environ.get("USER_PASSWORD") or getpass.getpass("New password: ")
    async with container.database(pool_size=1) as engine:
        save_account = SaveAccount(PostgresUnitOfWorkFactory(engine), Argon2PasswordHasher())
        user = await save_account(Email(arguments.email), password, arguments.role)
    log.info("user_saved", id=str(user.id), role=user.role)


async def _run_worker(worker: workers.Worker) -> None:
    metrics_port = MetricsSettings().port
    if metrics_port:
        start_http_server(metrics_port)
    log.info("started")
    await worker(_stop_on_signal())
    log.info("stopped")


async def _manage_dead_letters(arguments: argparse.Namespace) -> None:
    async with container.dead_letter_tools() as tools:
        if arguments.action == "list":
            for dead_letter in await tools.list(arguments.status, arguments.limit):
                print(json.dumps(_describe(dead_letter), ensure_ascii=False))
        elif arguments.action == "replay":
            await tools.replay(arguments.id)
            log.info("dead_letter_replayed", id=str(arguments.id))
        else:
            await tools.discard(arguments.id)
            log.info("dead_letter_discarded", id=str(arguments.id))


def _describe(dead_letter: DeadLetter) -> dict[str, object]:
    return {
        "id": str(dead_letter.id),
        "status": dead_letter.status,
        "created_at": dead_letter.created_at.isoformat(),
        "origin": (
            f"{dead_letter.original_topic}"
            f"[{dead_letter.original_partition}]@{dead_letter.original_offset}"
        ),
        "retry_count": dead_letter.retry_count,
        "error": f"{dead_letter.error_type}: {dead_letter.error_message}",
        "payload": (dead_letter.payload or b"").decode(errors="replace"),
    }


def _stop_on_signal() -> asyncio.Event:
    """Return an event that is set on SIGINT or SIGTERM."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_number, stop.set)
    return stop
