from datetime import datetime, timedelta
from uuid import uuid4

from ticketing.application.ports.persistence import UnitOfWork
from ticketing.domain.entities import Order, Seat
from ticketing.domain.value_objects import IdempotencyKey, SeatId, UserId

HOLD = timedelta(seconds=120)


def new_user() -> UserId:
    return UserId(uuid4())


def reserve(seat: Seat, now: datetime, user_id: UserId | None = None, key: str = "key-1") -> Order:
    return Order.reserve(
        user_id=user_id or new_user(),
        seat=seat,
        idempotency_key=IdempotencyKey(key),
        now=now,
        hold_for=HOLD,
    )


async def load_seat(uow: UnitOfWork, seat_id: SeatId) -> Seat:
    seat = await uow.seats.get(seat_id)
    assert seat is not None
    return seat
