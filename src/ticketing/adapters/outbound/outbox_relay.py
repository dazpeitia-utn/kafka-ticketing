"""Publishes the messages stored in the outbox table."""

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import structlog
from sqlalchemy import Row, func, select, update
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters import metrics
from ticketing.adapters.message_codec import to_bytes
from ticketing.adapters.outbound.db.tables import outbox
from ticketing.adapters.outbound.db.unit_of_work import translate_errors
from ticketing.adapters.outbound.kafka.producer import MessageSender, message_headers
from ticketing.adapters.stopping import sleep_unless_stopped
from ticketing.application.errors import MessagePublishError, TransientError

# Any constant works, as long as nothing else in this database uses it.
_ADVISORY_LOCK_ID = 7_305_114_001
_MAX_BACKOFF_SECONDS = 5.0

log = structlog.get_logger(__name__)


@dataclass(frozen=True, slots=True)
class BatchResult:
    published: int = 0
    failed: int = 0


class OutboxRelay:
    """Moves messages from the outbox to Kafka, at least once and in order per key.

    A crash between the broker acknowledgement and the commit publishes the batch again.
    Consumers discard those duplicates by ``message_id``.
    """

    def __init__(
        self,
        engine: AsyncEngine,
        sender: MessageSender,
        batch_size: int = 500,
        poll_interval: float = 0.2,
    ) -> None:
        self._engine = engine
        self._sender = sender
        self._batch_size = batch_size
        self._poll_interval = poll_interval

    async def run(self, stop: asyncio.Event) -> None:
        """Publish until ``stop`` is set, always finishing the batch in progress."""
        backoff = self._poll_interval
        while not stop.is_set():
            try:
                result = await self.publish_batch()
            except TransientError as error:
                log.warning("outbox_batch_failed", error=str(error))
                result = BatchResult(failed=1)
            if result.failed:
                await sleep_unless_stopped(stop, backoff)
                backoff = min(backoff * 2, _MAX_BACKOFF_SECONDS)
                continue
            backoff = self._poll_interval
            if result.published < self._batch_size:
                await sleep_unless_stopped(stop, self._poll_interval)

    async def publish_batch(self) -> BatchResult:
        """Publish the oldest pending messages. Do nothing if another relay is at work."""
        with translate_errors():
            async with self._engine.begin() as connection:
                # Two relays at once could reorder messages. The lock lasts one transaction,
                # so it also works behind poolers such as PgBouncer.
                if not await connection.scalar(
                    select(func.pg_try_advisory_xact_lock(_ADVISORY_LOCK_ID))
                ):
                    return BatchResult()
                rows = (
                    await connection.execute(
                        select(outbox)
                        .where(outbox.c.published_at.is_(None))
                        .order_by(outbox.c.id)
                        .limit(self._batch_size)
                    )
                ).all()
                oldest = rows[0].created_at if rows else None
                metrics.OUTBOX_DELAY_SECONDS.set(
                    0 if oldest is None else (datetime.now(UTC) - oldest).total_seconds()
                )
                if not rows:
                    return BatchResult()

                published = await self._send(rows)
                if published:
                    await connection.execute(
                        update(outbox)
                        .where(outbox.c.id.in_(published))
                        .values(published_at=func.clock_timestamp())
                    )
        result = BatchResult(published=len(published), failed=len(rows) - len(published))
        log.info("outbox_batch", published=result.published, failed=result.failed)
        return result

    async def _send(self, rows: Sequence[Row[Any]]) -> list[int]:
        """Send every row and return the ids that can be marked as published."""
        outcomes = await asyncio.gather(
            *(
                self._sender.send(
                    row.topic,
                    row.partition_key.encode(),
                    to_bytes(row.payload),
                    {**row.headers, **message_headers(str(row.message_id), row.message_type)},
                )
                for row in rows
            ),
            return_exceptions=True,
        )
        published: list[int] = []
        blocked: set[tuple[str, str]] = set()
        for row, outcome in zip(rows, outcomes, strict=True):
            target = (row.topic, row.partition_key)
            if isinstance(outcome, MessagePublishError):
                log.warning(
                    "outbox_publish_failed", message_id=str(row.message_id), topic=row.topic
                )
                blocked.add(target)
            elif isinstance(outcome, BaseException):
                raise outcome
            elif target not in blocked:
                # After a failure, later messages with the same key are sent again too, so the
                # last one Kafka receives is always the newest.
                published.append(row.id)
        return published
