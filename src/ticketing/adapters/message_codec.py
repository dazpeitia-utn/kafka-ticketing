"""Wire format, topic and key of each message.

Payloads are a public contract. Renaming a field in the domain changes them, so the tests
compare them with literal examples.
"""

import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, TypeAdapter, ValidationError

from ticketing.adapters import topics
from ticketing.application.errors import PermanentError
from ticketing.domain.commands import RequestPayment, RequestReservation
from ticketing.domain.events import Message, OrderStatusChanged, SeatStateChanged

SCHEMA_VERSION = 1


class MalformedMessageError(PermanentError):
    """The message cannot be read, so no retry will help."""


class _Envelope(BaseModel):
    message_id: UUID
    type: str
    schema_version: int
    occurred_at: AwareDatetime
    data: dict[str, Any]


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
        self.name = name
        self._topic = topic
        self._key = key
        self._adapter = TypeAdapter(cls)

    def encode(self, message: M) -> EncodedMessage:
        data = self._adapter.dump_python(message, mode="json")
        if "idempotency_key" in data:  # Send the plain text, not the value object.
            data["idempotency_key"] = data["idempotency_key"]["value"]
        if data.get("scenario", "") is None:  # Only demo payments carry it.
            del data["scenario"]
        payload = {
            "message_id": data.pop("message_id"),
            "type": self.name,
            "schema_version": SCHEMA_VERSION,
            "occurred_at": data.pop("occurred_at"),
            "data": data,
        }
        return EncodedMessage(self.name, self._topic, str(self._key(message)), payload)

    def decode(self, envelope: _Envelope) -> M:
        data = {
            **envelope.data,
            "message_id": envelope.message_id,
            "occurred_at": envelope.occurred_at,
        }
        if "idempotency_key" in data:
            data["idempotency_key"] = {"value": data["idempotency_key"]}
        return self._adapter.validate_python(data)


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

_ROUTES_BY_NAME = {route.name: route for route in _ROUTES.values()}


def encode(message: Message) -> EncodedMessage:
    route = _ROUTES.get(type(message))
    if route is None:
        raise TypeError(f"no route for {type(message).__name__}")
    return route.encode(message)


def decode(value: bytes | None) -> Message:
    try:
        envelope = _Envelope.model_validate_json(value or b"")
        route = _ROUTES_BY_NAME.get(envelope.type)
        if route is None or envelope.schema_version != SCHEMA_VERSION:
            raise MalformedMessageError(
                f"unsupported message: {envelope.type} v{envelope.schema_version}"
            )
        message: Message = route.decode(envelope)
    except ValidationError as error:
        problems = [f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in error.errors()]
        raise MalformedMessageError("; ".join(problems)) from error
    return message
