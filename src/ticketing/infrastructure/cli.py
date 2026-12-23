"""Entry point of every process: ``ticketing <command>``."""

import argparse
import asyncio
import json
import signal
import sys
from uuid import UUID

import structlog

from ticketing.adapters.outbound.kafka.admin import create_topics
from ticketing.adapters.topics import TOPICS
from ticketing.application.errors import ApplicationError
from ticketing.application.models import DeadLetter, DeadLetterStatus
from ticketing.infrastructure import container, workers
from ticketing.infrastructure.config import KafkaSettings
from ticketing.infrastructure.logging import configure_logging

log = structlog.get_logger(__name__)

WORKERS: dict[str, workers.Worker] = {
    "outbox-relay": workers.outbox_relay,
    "reservation-worker": workers.reservation_worker,
    "payment-worker": workers.payment_worker,
    "retry-worker": workers.retry_worker,
    "dlq-worker": workers.dlq_worker,
    "expiration-worker": workers.expiration_worker,
}


def main() -> None:
    arguments = _parse_arguments()
    configure_logging()
    structlog.contextvars.bind_contextvars(process=arguments.command)
    if arguments.command == "create-topics":
        _create_topics()
    elif arguments.command == "dlq":
        try:
            asyncio.run(_manage_dead_letters(arguments))
        except ApplicationError as error:
            sys.exit(str(error))
    else:
        asyncio.run(_run_worker(WORKERS[arguments.command]))


def _parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="ticketing")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("create-topics", help="create the missing Kafka topics")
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


async def _run_worker(worker: workers.Worker) -> None:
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
