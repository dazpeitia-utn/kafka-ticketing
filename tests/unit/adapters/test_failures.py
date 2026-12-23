from collections.abc import Awaitable, Callable
from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from ticketing.adapters.inbound.kafka.failures import (
    FailureRouter,
    RetryForwarder,
    with_retries,
)
from ticketing.adapters.inbound.kafka.worker import PausePartition, Record
from ticketing.application.errors import (
    GatewayTimeoutError,
    MessagePublishError,
    OrderNotFoundError,
    StorageUnavailableError,
)

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
RECORD = Record(
    topic="ticket.payment.requested",
    partition=2,
    offset=41,
    key=b"user",
    value=b"payload",
    headers={"message_id": "m-1"},
)


class FakeClock:
    def __init__(self) -> None:
        self.time = NOW

    def now(self) -> datetime:
        return self.time


class FakeSender:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes | None, bytes | None, dict[str, str]]] = []
        self.broken = False

    async def send(
        self, topic: str, key: bytes | None, value: bytes | None, headers: dict[str, str]
    ) -> None:
        if self.broken:
            raise MessagePublishError("down")
        self.sent.append((topic, key, value, headers))


def failing_with(error: Exception) -> Callable[[Record], Awaitable[None]]:
    async def handler(_: Record) -> None:
        raise error

    return handler


@pytest.fixture
def clock() -> FakeClock:
    return FakeClock()


@pytest.fixture
def sender() -> FakeSender:
    return FakeSender()


@pytest.fixture
def router(sender: FakeSender, clock: FakeClock) -> FailureRouter:
    return FailureRouter(sender, clock)


async def test_transient_errors_go_through_both_retry_topics_and_then_the_dlq(
    sender: FakeSender, router: FailureRouter, clock: FakeClock
) -> None:
    handle = with_retries(failing_with(GatewayTimeoutError("slow")), router)
    forward = RetryForwarder(sender, router, clock)
    record = RECORD
    path = []
    for offset in range(100, 103):
        await handle(record)
        topic, key, value, headers = sender.sent.pop()
        path.append(topic)
        assert (key, value) == (b"user", b"payload")
        if topic == "ticket.dlq":
            break
        in_retry = replace(record, topic=topic, partition=0, offset=offset, headers=headers)
        with pytest.raises(PausePartition) as pause:
            await forward(in_retry)
        clock.time += timedelta(seconds=pause.value.seconds)
        await forward(in_retry)
        topic, key, value, headers = sender.sent.pop()
        assert topic == RECORD.topic
        record = replace(record, offset=offset, headers=headers)

    assert path == ["ticket.retry.5s", "ticket.retry.30s", "ticket.dlq"]
    assert clock.time == NOW + timedelta(seconds=35)
    assert headers["message_id"] == "m-1"
    assert headers["retry_count"] == "2"
    assert headers["original_topic"] == RECORD.topic
    assert headers["original_partition"] == "2"
    assert headers["error_type"] == "GatewayTimeoutError"
    assert headers["error_message"] == "slow"
    assert headers["failed_at"] == clock.time.isoformat()


@pytest.mark.parametrize("error", [OrderNotFoundError("gone"), KeyError("a bug")])
async def test_permanent_errors_and_bugs_go_straight_to_the_dlq(
    sender: FakeSender, router: FailureRouter, error: Exception
) -> None:
    await with_retries(failing_with(error), router)(RECORD)

    [(topic, _, _, headers)] = sender.sent
    assert topic == "ticket.dlq"
    assert headers["retry_count"] == "0"
    assert headers["original_offset"] == "41"


async def test_a_database_outage_waits_instead_of_filling_the_dlq(
    sender: FakeSender, router: FailureRouter
) -> None:
    with pytest.raises(PausePartition):
        await with_retries(failing_with(StorageUnavailableError("down")), router)(RECORD)
    assert sender.sent == []


async def test_a_record_that_cannot_be_forwarded_is_kept(
    sender: FakeSender, router: FailureRouter
) -> None:
    sender.broken = True
    with pytest.raises(PausePartition):
        await with_retries(failing_with(GatewayTimeoutError("slow")), router)(RECORD)


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"original_topic": "ticket.payment.requested"},
        {"original_topic": "ticket.payment.requested", "not_before": "soon"},
        {"original_topic": "ticket.payment.requested", "not_before": "2026-01-01T12:00:00"},
        {"original_topic": "someone.elses.topic", "not_before": NOW.isoformat()},
    ],
)
async def test_unusable_retry_headers_go_to_the_dlq(
    sender: FakeSender, router: FailureRouter, clock: FakeClock, headers: dict[str, str]
) -> None:
    await RetryForwarder(sender, router, clock)(replace(RECORD, headers=headers))

    assert [topic for topic, *_ in sender.sent] == ["ticket.dlq"]
