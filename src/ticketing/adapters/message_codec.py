"""Wire format, topic and key of each message.

Payloads are a public contract. Renaming a field in the domain changes them, so the tests
compare them with literal examples.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from pydantic import TypeAdapter

from ticketing.adapters import topics
from ticketing.domain.commands import RequestPayment, RequestReservation
from ticketing.domain.events import Message, OrderStatusChanged, SeatStateChanged

SCHEMA_VERSION = 1


@dataclass(frozen=True, slots=True)
class EncodedMessage:
    type: str
    topic: str
    key: str
    payload: dict[str, Any]


def to_bytes(payload: dict[str, Any]) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()


class _Route[M: Message]:
    def __init__(self, cls: type[M], name: str, topic: str, key: Callable[[M], object]) -> None:
        self.cls = cls
        self._name = name
        self._topic = topic
        self._key = key
        self._adapter = TypeAdapter(cls)

    def encode(self, message: M) -> EncodedMessage:
        data = self._adapter.dump_python(message, mode="json")
        if "idempotency_key" in data:  # Send the plain text, not the value object.
            data["idempotency_key"] = data["idempotency_key"]["value"]
        payload = {
            "message_id": data.pop("message_id"),
            "type": self._name,
            "schema_version": SCHEMA_VERSION,
            "occurred_at": data.pop("occurred_at"),
            "data": data,
        }
        return EncodedMessage(self._name, self._topic, str(self._key(message)), payload)


_ROUTES: dict[type[Message], _Route[Any]] = {
    route.cls: route
    for route in (
        _Route(
            RequestReservation,
            "reservation.requested",
            topics.RESERVATION_REQUESTED,
            lambda m: m.seat_id,
        ),
        _Route(
            OrderStatusChanged,
            "order.status_changed",
            topics.ORDER_EVENTS,
            lambda m: m.order_id,
        ),
        _Route(SeatStateChanged, "seat.state_changed", topics.SEAT_STATE, lambda m: m.seat_id),
        _Route(RequestPayment, "payment.requested", topics.PAYMENT_REQUESTED, lambda m: m.user_id),
    )
}


def encode(message: Message) -> EncodedMessage:
    route = _ROUTES.get(type(message))
    if route is None:
        raise TypeError(f"no route for {type(message).__name__}")
    return route.encode(message)
