"""What happens to a record whose handler failed: retry topics and the DLQ."""

from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import UUID, uuid4

import structlog

from ticketing.adapters import metrics, topics
from ticketing.adapters.inbound.kafka.worker import PausePartition, Record, RecordHandler
from ticketing.adapters.message_codec import MalformedMessageError, decode
from ticketing.adapters.outbound.kafka.producer import MessageSender
from ticketing.application.errors import (
    MessagePublishError,
    StorageUnavailableError,
    TransientError,
)
from ticketing.application.models import DeadLetter, DeadLetterStatus
from ticketing.application.ports.clock import Clock
from ticketing.application.use_cases.dead_letters import HandleDeadLetter

log = structlog.get_logger(__name__)

RETRY_COUNT = "retry_count"
NOT_BEFORE = "not_before"
ORIGINAL_TOPIC = "original_topic"
ORIGINAL_PARTITION = "original_partition"
ORIGINAL_OFFSET = "original_offset"
ERROR_TYPE = "error_type"
ERROR_MESSAGE = "error_message"
FAILED_AT = "failed_at"

FAILURE_HEADERS = frozenset(
    {
        RETRY_COUNT,
        NOT_BEFORE,
        ORIGINAL_TOPIC,
        ORIGINAL_PARTITION,
        ORIGINAL_OFFSET,
        ERROR_TYPE,
        ERROR_MESSAGE,
        FAILED_AT,
    }
)

_OUTAGE_PAUSE_SECONDS = 1.0
_MAX_ERROR_LENGTH = 500


@dataclass(frozen=True, slots=True)
class RetryStep:
    topic: str
    delay: timedelta


RETRY_STEPS = (
    RetryStep(topics.RETRY_5S, timedelta(seconds=5)),
    RetryStep(topics.RETRY_30S, timedelta(seconds=30)),
)

# The only topics the retry worker may write to, apart from the DLQ.
_RETRYABLE_TOPICS = frozenset({topics.RESERVATION_REQUESTED, topics.PAYMENT_REQUESTED})


class FailureRouter:
    """Moves a failed record out of the way so the rest of its partition can continue."""

    def __init__(self, sender: MessageSender, clock: Clock) -> None:
        self._sender = sender
        self._clock = clock

    async def retry(self, record: Record, error: Exception) -> None:
        """Send the record to the next retry topic, or to the DLQ after the last one."""
        attempt = _to_int(record.headers.get(RETRY_COUNT))
        if attempt >= len(RETRY_STEPS):
            await self.dead_letter(record, error)
            return
        step = RETRY_STEPS[attempt]
        headers = self._failure_headers(record, error)
        headers[RETRY_COUNT] = str(attempt + 1)
        headers[NOT_BEFORE] = (self._clock.now() + step.delay).isoformat()
        await self._forward(step.topic, record, headers)

    async def dead_letter(self, record: Record, error: Exception) -> None:
        await self._forward(topics.DLQ, record, self._failure_headers(record, error))

    def _failure_headers(self, record: Record, error: Exception) -> dict[str, str]:
        return {
            # Defaults for the first failure. Later ones keep the original position.
            ORIGINAL_TOPIC: record.topic,
            ORIGINAL_PARTITION: str(record.partition),
            ORIGINAL_OFFSET: str(record.offset),
            RETRY_COUNT: "0",
            **record.headers,
            ERROR_TYPE: type(error).__name__,
            ERROR_MESSAGE: str(error)[:_MAX_ERROR_LENGTH],
            FAILED_AT: self._clock.now().isoformat(),
        }

    async def _forward(self, topic: str, record: Record, headers: dict[str, str]) -> None:
        await _send_or_pause(self._sender, topic, record, headers)
        metrics.FORWARDED.labels(headers[ORIGINAL_TOPIC], topic).inc()
        log.warning(
            "message_forwarded",
            to=topic,
            message_id=headers.get("message_id"),
            retry_count=headers[RETRY_COUNT],
            error_type=headers[ERROR_TYPE],
            error=headers[ERROR_MESSAGE],
        )


def with_retries(handler: RecordHandler, router: FailureRouter) -> RecordHandler:
    """Wrap a handler so that every failure is retried, dead-lettered or waited out."""

    async def handle(record: Record) -> None:
        try:
            await handler(record)
        except StorageUnavailableError as error:
            log.warning("storage_unavailable", error=str(error))
            raise PausePartition(_OUTAGE_PAUSE_SECONDS) from error
        except TransientError as error:
            await router.retry(record, error)
        except Exception as error:
            # Includes bugs. The message waits in the DLQ until the fix is deployed.
            await router.dead_letter(record, error)

    return handle


class RetryForwarder:
    """Holds each record until its time comes, then returns it to its original topic.

    Every record in a retry topic waits the same time, so the first one is always the next
    one due and pausing the partition delays nobody else.
    """

    def __init__(self, sender: MessageSender, router: FailureRouter, clock: Clock) -> None:
        self._sender = sender
        self._router = router
        self._clock = clock

    async def __call__(self, record: Record) -> None:
        try:
            topic = record.headers[ORIGINAL_TOPIC]
            if topic not in _RETRYABLE_TOPICS:
                raise MalformedMessageError(f"cannot retry messages from {topic}")
            not_before = datetime.fromisoformat(record.headers[NOT_BEFORE])
            wait = (not_before - self._clock.now()).total_seconds()
        except (KeyError, ValueError, TypeError, MalformedMessageError) as error:
            await self._router.dead_letter(record, error)
            return
        if wait > 0:
            raise PausePartition(wait)
        await _send_or_pause(self._sender, topic, record, record.headers)


class DeadLetterRecorder:
    """Stores each record of the DLQ in the database, however broken it is."""

    def __init__(self, handle_dead_letter: HandleDeadLetter, clock: Clock) -> None:
        self._handle_dead_letter = handle_dead_letter
        self._clock = clock

    async def __call__(self, record: Record) -> None:
        try:
            message = decode(record.value)
        except MalformedMessageError:
            message = None
        try:
            await self._handle_dead_letter(self._to_dead_letter(record), message)
        except StorageUnavailableError as error:
            log.warning("storage_unavailable", error=str(error))
            raise PausePartition(_OUTAGE_PAUSE_SECONDS) from error

    def _to_dead_letter(self, record: Record) -> DeadLetter:
        # PostgreSQL text cannot store NUL characters.
        headers = {
            name.replace("\0", "�"): value.replace("\0", "�")
            for name, value in record.headers.items()
        }
        return DeadLetter(
            id=uuid4(),
            message_id=_to_uuid(headers.get("message_id")),
            original_topic=headers.get(ORIGINAL_TOPIC, record.topic),
            original_partition=_to_int(headers.get(ORIGINAL_PARTITION), record.partition),
            original_offset=_to_int(headers.get(ORIGINAL_OFFSET), record.offset),
            key=record.key,
            payload=record.value,
            headers=headers,
            error_type=headers.get(ERROR_TYPE, "Unknown"),
            error_message=headers.get(ERROR_MESSAGE),
            retry_count=_to_int(headers.get(RETRY_COUNT)),
            status=DeadLetterStatus.PENDING,
            created_at=self._clock.now(),
        )


class KafkaDeadLetterReplayer:
    """Replays start from zero: they get the full set of retries again."""

    def __init__(self, sender: MessageSender) -> None:
        self._sender = sender

    async def replay(self, dead_letter: DeadLetter) -> None:
        headers = {
            name: value
            for name, value in dead_letter.headers.items()
            if name not in FAILURE_HEADERS
        }
        await self._sender.send(
            dead_letter.original_topic, dead_letter.key, dead_letter.payload, headers
        )


async def _send_or_pause(
    sender: MessageSender, topic: str, record: Record, headers: dict[str, str]
) -> None:
    """If Kafka rejects the message, keep the record and try again later."""
    try:
        await sender.send(topic, record.key, record.value, headers)
    except MessagePublishError as error:
        log.warning("forward_failed", to=topic, error=str(error))
        raise PausePartition(_OUTAGE_PAUSE_SECONDS) from error


def _to_int(text: str | None, default: int = 0) -> int:
    try:
        return int(text) if text is not None else default
    except ValueError:
        return default


def _to_uuid(text: str | None) -> UUID | None:
    try:
        return UUID(text) if text is not None else None
    except ValueError:
        return None
