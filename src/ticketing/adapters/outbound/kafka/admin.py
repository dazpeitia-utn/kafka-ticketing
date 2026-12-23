import time
from collections.abc import Callable, Sequence

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

from ticketing.adapters.topics import TopicSpec

_ATTEMPTS = 5
# The client drops its first connection once it learns the real broker addresses. A request sent at
# that moment fails, although the cluster is healthy.
_CONNECTION_ERRORS = (
    KafkaError._DESTROY_BROKER,
    KafkaError._TRANSPORT,
)


class TopicMismatchError(Exception):
    """A topic exists with a different number of partitions."""


def create_topics(
    client_config: dict[str, str], specs: Sequence[TopicSpec], replication_factor: int
) -> list[str]:
    """Create the missing topics and return their names. Existing ones are left alone."""
    admin = AdminClient({**client_config})
    # With three replicas, a write survives the loss of any single broker.
    min_in_sync = "2" if replication_factor >= 3 else "1"
    created, existing = [], []
    for spec in specs:
        topic = NewTopic(
            spec.name,
            num_partitions=spec.partitions,
            replication_factor=replication_factor,
            config=spec.config | {"min.insync.replicas": min_in_sync},
        )
        if _create(admin, topic):
            created.append(spec.name)
        else:
            existing.append(spec)
    _check_partitions(admin, existing)
    return created


def call_with_retries[T](request: Callable[[], T]) -> T:
    """Send an admin request again if its connection was replaced meanwhile."""
    for attempt in range(1, _ATTEMPTS):
        try:
            return request()
        except KafkaException as error:
            if error.args[0].code() not in _CONNECTION_ERRORS:
                raise
            time.sleep(0.2 * attempt)
    return request()


def _create(admin: AdminClient, topic: NewTopic) -> bool:
    """Return whether the topic is new."""
    try:
        call_with_retries(
            lambda: admin.create_topics([topic], operation_timeout=30)[topic.topic].result()
        )
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
        return False
    return True


def _check_partitions(admin: AdminClient, specs: Sequence[TopicSpec]) -> None:
    if not specs:
        return
    topics = admin.list_topics(timeout=10).topics
    for spec in specs:
        actual = len(topics[spec.name].partitions)
        if actual != spec.partitions:
            raise TopicMismatchError(
                f"{spec.name} has {actual} partitions, expected {spec.partitions}"
            )
