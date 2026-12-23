"""Every Kafka topic, with its partitions and settings.

Do not change the partition count of a live topic: keys would move to other partitions and
lose their order.
"""

from dataclasses import dataclass, field

RESERVATION_REQUESTED = "ticket.reservation.requested"
PAYMENT_REQUESTED = "ticket.payment.requested"
ORDER_EVENTS = "ticket.order.events"
SEAT_STATE = "event.seat.state"
RETRY_5S = "ticket.retry.5s"
RETRY_30S = "ticket.retry.30s"
DLQ = "ticket.dlq"

_HOUR_MS = 60 * 60 * 1000
_DAY_MS = 24 * _HOUR_MS


@dataclass(frozen=True, slots=True)
class TopicSpec:
    name: str
    partitions: int
    config: dict[str, str] = field(default_factory=dict)


def _expiring(name: str, partitions: int, days: int) -> TopicSpec:
    return TopicSpec(
        name, partitions, {"cleanup.policy": "delete", "retention.ms": str(days * _DAY_MS)}
    )


TOPICS = (
    _expiring(RESERVATION_REQUESTED, partitions=6, days=1),
    _expiring(PAYMENT_REQUESTED, partitions=6, days=3),
    _expiring(ORDER_EVENTS, partitions=6, days=7),
    # Kafka keeps the latest state of each seat forever. It never compacts the segment being
    # written, so segments close every hour.
    TopicSpec(
        SEAT_STATE,
        partitions=6,
        config={"cleanup.policy": "compact", "segment.ms": str(_HOUR_MS)},
    ),
    _expiring(RETRY_5S, partitions=3, days=1),
    _expiring(RETRY_30S, partitions=3, days=1),
    _expiring(DLQ, partitions=3, days=14),
)
