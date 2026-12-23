"""Generic consumer loop with manual commits."""

import asyncio
from collections import defaultdict
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import cast

import structlog
from confluent_kafka import Consumer, KafkaException, Message, TopicPartition

log = structlog.get_logger(__name__)

type Partition = tuple[str, int]


@dataclass(frozen=True, slots=True, kw_only=True)
class Record:
    topic: str
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    headers: dict[str, str]


type RecordHandler = Callable[[Record], Awaitable[None]]


class PausePartition(Exception):  # noqa: N818 - a signal, not an error
    """The record cannot be processed yet. Read it again after ``seconds``."""

    def __init__(self, seconds: float) -> None:
        super().__init__(f"paused for {seconds:.3f} s")
        self.seconds = seconds


class ConsumerWorker:
    """Runs a handler for each record and commits its offset only when the handler returns.

    Partitions are processed in parallel, and each one strictly in order. A crash repeats the
    records that were not committed, so handlers must tolerate duplicates.

    The handler deals with its own failures. Any exception except ``PausePartition`` stops the
    process without committing.
    """

    def __init__(
        self,
        client_config: dict[str, str],
        group_id: str,
        topics: Sequence[str],
        handler: RecordHandler,
        batch_size: int = 50,
    ) -> None:
        self._consumer = Consumer(
            {
                **client_config,
                "group.id": group_id,
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
                # If a worker dies, others take over its partitions after 10 s, not 45 s.
                "session.timeout.ms": 10_000,
                "heartbeat.interval.ms": 3_000,
                # A rebalance only stops the partitions that move.
                "partition.assignment.strategy": "cooperative-sticky",
            }
        )
        self._group_id = group_id
        self._topics = list(topics)
        self._handler = handler
        self._batch_size = batch_size
        self._resume_at: dict[Partition, float] = {}

    async def run(self, stop: asyncio.Event) -> None:
        """Consume until ``stop`` is set, always finishing the batch in progress."""
        self._consumer.subscribe(
            self._topics,
            on_assign=self._on_assign,
            on_revoke=self._on_revoke,
            on_lost=self._on_lost,
        )
        try:
            while not stop.is_set():
                self._resume_due_partitions()
                # Rebalance callbacks run inside this call, when no record is in progress and
                # every finished one is committed. A revoked partition leaves nothing behind.
                messages = await asyncio.to_thread(self._consumer.consume, self._batch_size, 0.1)
                await self._process(messages)
        finally:
            await asyncio.to_thread(self._consumer.close)

    async def _process(self, messages: Sequence[Message]) -> None:
        by_partition: dict[Partition, list[Record]] = defaultdict(list)
        for message in messages:
            error = message.error()
            if error is not None:
                if error.fatal():
                    raise KafkaException(error)
                log.warning("consume_error", error=error.str())
                continue
            record = _to_record(message)
            by_partition[record.topic, record.partition].append(record)
        if not by_partition:
            return

        async with asyncio.TaskGroup() as group:
            tasks = [
                group.create_task(self._process_partition(partition, records))
                for partition, records in by_partition.items()
            ]
        offsets = [offset for task in tasks if (offset := task.result()) is not None]
        if offsets:
            await self._commit(offsets)

    async def _process_partition(
        self, partition: Partition, records: Sequence[Record]
    ) -> TopicPartition | None:
        """Return the offset to commit, or ``None`` if no record was completed."""
        if partition in self._resume_at:  # Fetched before the pause. It will be read again.
            return None
        next_offset = None
        for record in records:
            try:
                await self._handler(record)
            except PausePartition as pause:
                self._pause(record, pause.seconds)
                break
            next_offset = record.offset + 1
        return None if next_offset is None else TopicPartition(*partition, next_offset)

    async def _commit(self, offsets: list[TopicPartition]) -> None:
        try:
            await asyncio.to_thread(
                lambda: self._consumer.commit(offsets=offsets, asynchronous=False)
            )
        except KafkaException as error:
            # Typically a rebalance took the partition away. Its new owner repeats the records.
            log.warning("commit_failed", error=str(error))

    def _pause(self, record: Record, seconds: float) -> None:
        partition = TopicPartition(record.topic, record.partition, record.offset)
        self._consumer.pause([partition])
        self._consumer.seek(partition)
        loop = asyncio.get_running_loop()
        self._resume_at[record.topic, record.partition] = loop.time() + seconds

    def _resume_due_partitions(self) -> None:
        now = asyncio.get_running_loop().time()
        due = [partition for partition, moment in self._resume_at.items() if moment <= now]
        for partition in due:
            del self._resume_at[partition]
        if due:
            self._consumer.resume([TopicPartition(*partition) for partition in due])

    def _on_assign(self, _: Consumer, partitions: list[TopicPartition]) -> None:
        self._log_rebalance("partitions_assigned", partitions)

    def _on_revoke(self, _: Consumer, partitions: list[TopicPartition]) -> None:
        self._forget(partitions)
        self._log_rebalance("partitions_revoked", partitions)

    def _on_lost(self, _: Consumer, partitions: list[TopicPartition]) -> None:
        self._forget(partitions)
        self._log_rebalance("partitions_lost", partitions)

    def _forget(self, partitions: list[TopicPartition]) -> None:
        for partition in partitions:
            self._resume_at.pop((partition.topic, partition.partition), None)

    def _log_rebalance(self, event: str, partitions: list[TopicPartition]) -> None:
        names = [f"{partition.topic}[{partition.partition}]" for partition in partitions]
        log.info(event, group=self._group_id, partitions=names)


def _to_record(message: Message) -> Record:
    topic, partition, offset = message.topic(), message.partition(), message.offset()
    if topic is None or partition is None or offset is None:
        raise ValueError("record without a position")
    headers = {
        name: (value or b"").decode(errors="replace")
        for name, value in cast("list[tuple[str, bytes | None]]", message.headers() or [])
    }
    return Record(
        topic=topic,
        partition=partition,
        offset=offset,
        key=_to_bytes(message.key()),
        value=_to_bytes(message.value()),
        headers=headers,
    )


def _to_bytes(data: str | bytes | None) -> bytes | None:
    return data.encode() if isinstance(data, str) else data
