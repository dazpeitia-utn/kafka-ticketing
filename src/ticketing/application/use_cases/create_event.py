from collections.abc import Sequence
from datetime import datetime
from string import ascii_uppercase
from uuid import uuid4

from ticketing.application.ports.clock import Clock
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.use_cases._events import store_events
from ticketing.domain.entities import Seat, TicketedEvent
from ticketing.domain.exceptions import InvalidValueError
from ticketing.domain.value_objects import EventId, Money, SeatId


class CreateEvent:
    """Put an event on sale. Its seats share one price."""

    def __init__(self, new_uow: UnitOfWorkFactory, clock: Clock) -> None:
        self._new_uow = new_uow
        self._clock = clock

    async def __call__(
        self, name: str, starts_at: datetime, seat_labels: Sequence[str], price: Money
    ) -> TicketedEvent:
        if not seat_labels or len(set(seat_labels)) != len(seat_labels):
            raise InvalidValueError("an event needs seats with unique labels")
        event = TicketedEvent(id=EventId(uuid4()), name=name, starts_at=starts_at)
        seats = [
            Seat(id=SeatId(uuid4()), event_id=event.id, label=label, price=price)
            for label in seat_labels
        ]
        now = self._clock.now()
        for seat in seats:
            seat.announce(now)
        async with self._new_uow() as uow:
            await uow.events.add(event)
            await uow.seats.add_all(seats)
            await store_events(uow, *seats)
            await uow.commit()
        return event


def seat_labels(rows: int, seats_per_row: int) -> list[str]:
    """Return labels such as ``A-01``, with one letter per row."""
    if not 1 <= rows <= len(ascii_uppercase):
        raise InvalidValueError(f"rows must be between 1 and {len(ascii_uppercase)}")
    return [
        f"{row}-{number:02}"
        for row in ascii_uppercase[:rows]
        for number in range(1, seats_per_row + 1)
    ]
