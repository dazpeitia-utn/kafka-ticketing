from collections.abc import Sequence

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from confluent_kafka.cimpl import NewTopic

from ticketing.adapters.topics import TopicSpec


class TopicMismatchError(Exception):
    """A topic exists with a different number of partitions."""


def create_topics(
    client_config: dict[str, str], specs: Sequence[TopicSpec], replication_factor: int
) -> list[str]:
    """Create the missing topics and return their names. Existing ones are left alone."""
    admin = AdminClient({**client_config})
    # With three replicas, a write survives the loss of any single broker.
    min_in_sync = "2" if replication_factor >= 3 else "1"
    futures = admin.create_topics(
        [
            NewTopic(
                spec.name,
                num_partitions=spec.partitions,
                replication_factor=replication_factor,
                config=spec.config | {"min.insync.replicas": min_in_sync},
            )
            for spec in specs
        ],
        operation_timeout=30,
    )
    created, existing = [], []
    for spec in specs:
        try:
            futures[spec.name].result()
            created.append(spec.name)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
            existing.append(spec)
    _check_partitions(admin, existing)
    return created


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
