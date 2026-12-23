"""Entry point of every process: ``ticketing <command>``."""

import argparse
import asyncio
import signal

import structlog

from ticketing.adapters.outbound.db.unit_of_work import create_engine
from ticketing.adapters.outbound.kafka.admin import create_topics
from ticketing.adapters.outbound.kafka.producer import KafkaProducer
from ticketing.adapters.outbound.outbox_relay import OutboxRelay
from ticketing.adapters.topics import TOPICS
from ticketing.infrastructure.config import DatabaseSettings, KafkaSettings, OutboxSettings
from ticketing.infrastructure.logging import configure_logging

log = structlog.get_logger(__name__)


def main() -> None:
    parser = argparse.ArgumentParser(prog="ticketing")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("create-topics", help="create the missing Kafka topics")
    commands.add_parser("outbox-relay", help="publish outbox messages to Kafka")
    command = parser.parse_args().command

    configure_logging()
    structlog.contextvars.bind_contextvars(process=command)
    if command == "create-topics":
        _create_topics()
    else:
        asyncio.run(_run_outbox_relay())


def _create_topics() -> None:
    settings = KafkaSettings()
    created = create_topics(settings.client_config(), TOPICS, settings.replication_factor)
    log.info("topics_ready", created=created, total=len(TOPICS))


async def _run_outbox_relay() -> None:
    database, outbox = DatabaseSettings(), OutboxSettings()
    engine = create_engine(database.url.get_secret_value(), pool_size=1)
    producer = KafkaProducer(KafkaSettings().client_config())
    relay = OutboxRelay(engine, producer, outbox.batch_size, outbox.poll_interval_seconds)
    log.info("started")
    try:
        await relay.run(_stop_on_signal())
    finally:
        await producer.close()
        await engine.dispose()
        log.info("stopped")


def _stop_on_signal() -> asyncio.Event:
    """Return an event that is set on SIGINT or SIGTERM."""
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signal_number in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(signal_number, stop.set)
    return stop
