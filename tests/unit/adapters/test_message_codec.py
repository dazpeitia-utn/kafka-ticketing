"""These payloads are a contract with other services. Change them only on purpose."""

import json
from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID

import pytest

from ticketing.adapters.message_codec import (
    EncodedMessage,
    MalformedMessageError,
    decode,
    encode,
    to_bytes,
)
from ticketing.domain.commands import PaymentScenario, RequestPayment, RequestReservation
from ticketing.domain.events import Message, OrderStatusChanged, SeatStateChanged
from ticketing.domain.state_machine import OrderStatus, SeatStatus
from ticketing.domain.value_objects import EventId, IdempotencyKey, OrderId, SeatId, UserId

NOW = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
ORDER, USER, EVENT, SEAT, MESSAGE = (UUID(int=n) for n in range(1, 6))


def envelope(type_: str, data: dict[str, object]) -> dict[str, object]:
    return {
        "message_id": str(MESSAGE),
        "type": type_,
        "schema_version": 1,
        "occurred_at": "2026-01-01T12:00:00Z",
        "data": data,
    }


def test_order_status_changed() -> None:
    message = OrderStatusChanged(
        message_id=MESSAGE,
        occurred_at=NOW,
        order_id=OrderId(ORDER),
        user_id=UserId(USER),
        event_id=EventId(EVENT),
        seat_id=SeatId(SEAT),
        previous_status=OrderStatus.QUEUED,
        status=OrderStatus.PENDING_PAYMENT,
        reason=None,
        expires_at=NOW,
        version=1,
    )

    assert encode(message) == EncodedMessage(
        type="order.status_changed",
        topic="ticket.order.events",
        key=str(ORDER),
        payload=envelope(
            "order.status_changed",
            {
                "order_id": str(ORDER),
                "user_id": str(USER),
                "event_id": str(EVENT),
                "seat_id": str(SEAT),
                "previous_status": "QUEUED",
                "status": "PENDING_PAYMENT",
                "reason": None,
                "expires_at": "2026-01-01T12:00:00Z",
                "version": 1,
            },
        ),
    )


def test_seat_state_changed() -> None:
    message = SeatStateChanged(
        message_id=MESSAGE,
        occurred_at=NOW,
        seat_id=SeatId(SEAT),
        event_id=EventId(EVENT),
        label="A-1",
        price_cents=5_000,
        status=SeatStatus.HELD,
        version=3,
    )

    assert encode(message) == EncodedMessage(
        type="seat.state_changed",
        topic="event.seat.state",
        key=str(SEAT),
        payload=envelope(
            "seat.state_changed",
            {
                "seat_id": str(SEAT),
                "event_id": str(EVENT),
                "label": "A-1",
                "price_cents": 5_000,
                "status": "HELD",
                "version": 3,
            },
        ),
    )


def test_payment_requested_is_keyed_by_user() -> None:
    message = RequestPayment(
        message_id=MESSAGE, occurred_at=NOW, order_id=OrderId(ORDER), user_id=UserId(USER)
    )

    assert encode(message) == EncodedMessage(
        type="payment.requested",
        topic="ticket.payment.requested",
        key=str(USER),
        payload=envelope("payment.requested", {"order_id": str(ORDER), "user_id": str(USER)}),
    )


def test_unknown_messages_fail_loudly() -> None:
    with pytest.raises(TypeError):
        encode(Message(occurred_at=NOW))


def test_reservation_requested_is_keyed_by_seat() -> None:
    message = RequestReservation(
        message_id=MESSAGE,
        occurred_at=NOW,
        order_id=OrderId(ORDER),
        user_id=UserId(USER),
        event_id=EventId(EVENT),
        seat_id=SeatId(SEAT),
        idempotency_key=IdempotencyKey("key-1"),
    )

    assert encode(message) == EncodedMessage(
        type="reservation.requested",
        topic="ticket.reservation.requested",
        key=str(SEAT),
        payload=envelope(
            "reservation.requested",
            {
                "order_id": str(ORDER),
                "user_id": str(USER),
                "event_id": str(EVENT),
                "seat_id": str(SEAT),
                "idempotency_key": "key-1",
            },
        ),
    )


def reservation() -> RequestReservation:
    return RequestReservation(
        message_id=MESSAGE,
        occurred_at=NOW,
        order_id=OrderId(ORDER),
        user_id=UserId(USER),
        event_id=EventId(EVENT),
        seat_id=SeatId(SEAT),
        idempotency_key=IdempotencyKey("ñandú"),
    )


@pytest.mark.parametrize(
    "message",
    [
        reservation(),
        RequestPayment(occurred_at=NOW, order_id=OrderId(ORDER), user_id=UserId(USER)),
        SeatStateChanged(
            occurred_at=NOW,
            seat_id=SeatId(SEAT),
            event_id=EventId(EVENT),
            label="A-1",
            price_cents=1,
            status=SeatStatus.SOLD,
            version=2,
        ),
    ],
)
def test_decoding_returns_the_original_message(message: Message) -> None:
    assert decode(to_bytes(encode(message).payload)) == message


def test_new_optional_fields_do_not_break_old_consumers() -> None:
    payload = encode(reservation()).payload
    payload["data"]["added_later"] = 1

    assert decode(to_bytes(payload)) == reservation()


@pytest.mark.parametrize(
    "change",
    [
        {"type": "unknown"},
        {"schema_version": 2},
        {"message_id": "not-a-uuid"},
        {"occurred_at": "2026-01-01T12:00:00"},
        {"data": {}},
        {"data": {**encode(reservation()).payload["data"], "idempotency_key": " "}},
    ],
)
def test_invalid_messages_are_malformed(change: dict[str, object]) -> None:
    payload = encode(reservation()).payload | change
    with pytest.raises(MalformedMessageError):
        decode(json.dumps(payload).encode())


@pytest.mark.parametrize("value", [None, b"", b"not json", b"\xff\xfe", b"[]", b"null"])
def test_garbage_is_malformed(value: bytes | None) -> None:
    with pytest.raises(MalformedMessageError):
        decode(value)


def test_only_demo_payments_carry_a_scenario() -> None:
    plain = RequestPayment(occurred_at=NOW, order_id=OrderId(ORDER), user_id=UserId(USER))
    demo = replace(plain, scenario=PaymentScenario.TIMEOUT)
    assert "scenario" not in encode(plain).payload["data"]
    assert encode(demo).payload["data"]["scenario"] == "TIMEOUT"
    for message in (plain, demo):
        assert decode(to_bytes(encode(message).payload)) == message
