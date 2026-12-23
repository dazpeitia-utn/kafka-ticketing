from collections.abc import Sequence
from concurrent.futures import Future
from typing import Any

import pytest
from confluent_kafka import KafkaError, KafkaException

from ticketing.adapters.outbound.kafka import admin
from ticketing.adapters.topics import TopicSpec

LOST = KafkaError._DESTROY_BROKER
DENIED = KafkaError.TOPIC_AUTHORIZATION_FAILED


class FakeAdmin:
    def __init__(self, errors: Sequence[int]) -> None:
        self.errors = list(errors)

    def create_topics(self, topics: list[Any], **_: Any) -> dict[str, Future[None]]:
        future: Future[None] = Future()
        if self.errors:
            future.set_exception(KafkaException(KafkaError(self.errors.pop(0))))
        else:
            future.set_result(None)
        return {topics[0].topic: future}


def create(monkeypatch: pytest.MonkeyPatch, errors: Sequence[int]) -> list[str]:
    monkeypatch.setattr(admin, "AdminClient", lambda _: FakeAdmin(errors))
    monkeypatch.setattr("time.sleep", lambda _: None)
    return admin.create_topics({}, [TopicSpec("a", partitions=1)], 1)


def test_a_lost_connection_is_tried_again(monkeypatch: pytest.MonkeyPatch) -> None:
    assert create(monkeypatch, [LOST, LOST]) == ["a"]


@pytest.mark.parametrize("errors", [[LOST] * 5, [DENIED]])
def test_lasting_errors_are_raised(monkeypatch: pytest.MonkeyPatch, errors: list[int]) -> None:
    with pytest.raises(KafkaException):
        create(monkeypatch, errors)
