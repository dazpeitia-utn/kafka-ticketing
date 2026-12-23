from datetime import datetime, timedelta
from uuid import uuid4

from sqlalchemy import insert, select
from sqlalchemy.ext.asyncio import AsyncEngine

from ticketing.adapters.outbound.db.maintenance import purge_history
from ticketing.adapters.outbound.db.tables import outbox, processed_events


async def test_only_old_history_is_deleted(engine: AsyncEngine, now: datetime) -> None:
    def message(topic: str, published_at: datetime | None) -> dict[str, object]:
        return {
            "message_id": uuid4(),
            "topic": topic,
            "partition_key": "k",
            "message_type": "t",
            "payload": {},
            "created_at": now - timedelta(days=90),
            "published_at": published_at,
        }

    old, recent = now - timedelta(days=31), now - timedelta(days=6)
    kept_entry = uuid4()
    async with engine.begin() as connection:
        await connection.execute(
            insert(outbox),
            [message("old", old) for _ in range(5)]
            + [message("recent", recent), message("pending", None)],
        )
        await connection.execute(
            insert(processed_events),
            [{"consumer_group": "g", "message_id": uuid4(), "processed_at": old} for _ in range(5)]
            + [{"consumer_group": "g", "message_id": kept_entry, "processed_at": recent}],
        )

    assert await purge_history(engine, now, batch_size=2) == 10

    async with engine.connect() as connection:
        topics = (await connection.scalars(select(outbox.c.topic).order_by(outbox.c.id))).all()
        entries = (await connection.scalars(select(processed_events.c.message_id))).all()
    assert topics == ["recent", "pending"]
    assert entries == [kept_entry]
