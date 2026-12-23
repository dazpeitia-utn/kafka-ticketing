from datetime import datetime, timedelta

from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.outbound.db.tables import outbox, processed_events
from ticketing.adapters.outbound.db.unit_of_work import translate_errors

OUTBOX_RETENTION = timedelta(days=7)
# Longer than any topic keeps its messages, so a duplicate always finds its entry.
INBOX_RETENTION = timedelta(days=30)


async def purge_history(engine: AsyncEngine, now: datetime, batch_size: int = 5_000) -> int:
    """Delete old published messages and inbox entries, and return how many."""
    old_messages = (
        select(outbox.c.id).where(outbox.c.published_at < now - OUTBOX_RETENTION).limit(batch_size)
    )
    old_entries = (
        select(processed_events.c.consumer_group, processed_events.c.message_id)
        .where(processed_events.c.processed_at < now - INBOX_RETENTION)
        .limit(batch_size)
        .subquery()
    )
    statements = (
        delete(outbox).where(outbox.c.id.in_(old_messages)),
        delete(processed_events).where(
            processed_events.c.consumer_group == old_entries.c.consumer_group,
            processed_events.c.message_id == old_entries.c.message_id,
        ),
    )
    total = 0
    for statement in statements:
        while True:
            with translate_errors():
                async with engine.begin() as connection:
                    deleted = (await connection.execute(statement)).rowcount
            total += deleted
            if deleted < batch_size:
                break
    return total
