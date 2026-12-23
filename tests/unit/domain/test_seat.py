from datetime import datetime

import pytest

from ticketing.domain.entities import Seat
from ticketing.domain.exceptions import InvalidStateTransitionError, InvalidValueError
from ticketing.domain.state_machine import SeatStatus


def test_a_held_seat_cannot_be_held_again(seat: Seat, now: datetime) -> None:
    seat.hold(now)

    with pytest.raises(InvalidStateTransitionError):
        seat.hold(now)

    assert seat.status is SeatStatus.HELD
    assert seat.version == 1
    assert len(seat.pull_events()) == 1


def test_a_released_seat_can_be_held_again(seat: Seat, now: datetime) -> None:
    seat.hold(now)
    seat.release(now)
    assert seat.is_available

    seat.hold(now)
    assert not seat.is_available


def test_a_sold_seat_cannot_be_released(seat: Seat, now: datetime) -> None:
    seat.hold(now)
    seat.sell(now)

    with pytest.raises(InvalidStateTransitionError):
        seat.release(now)


def test_events_carry_the_full_state_in_version_order(seat: Seat, now: datetime) -> None:
    seat.hold(now)
    seat.sell(now)

    events = seat.pull_events()

    assert [(e.status, e.version) for e in events] == [(SeatStatus.HELD, 1), (SeatStatus.SOLD, 2)]
    last = events[-1]
    assert (last.seat_id, last.event_id, last.label, last.price_cents, last.occurred_at) == (
        seat.id,
        seat.event_id,
        "A-1",
        5_000,
        now,
    )
    assert events[0].message_id != events[1].message_id
    assert seat.pull_events() == []


def test_a_naive_datetime_changes_nothing(seat: Seat, now: datetime) -> None:
    with pytest.raises(InvalidValueError):
        seat.hold(now.replace(tzinfo=None))

    assert seat.is_available
    assert seat.version == 0
