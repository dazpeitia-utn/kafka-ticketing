from ticketing.application.ports.persistence import UnitOfWork
from ticketing.domain.entities import Order, Seat


async def store_events(uow: UnitOfWork, *entities: Order | Seat) -> None:
    """Move the pending events of each entity to the outbox."""
    for entity in entities:
        for event in entity.pull_events():
            await uow.outbox.add(event)
