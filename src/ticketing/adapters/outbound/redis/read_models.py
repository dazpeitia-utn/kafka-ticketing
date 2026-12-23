from collections.abc import AsyncGenerator, Sequence
from datetime import timedelta

from pydantic import TypeAdapter
from redis.asyncio import Redis

from ticketing.adapters.outbound.redis.client import translate_errors
from ticketing.adapters.outbound.redis.updates import SharedSubscription, next_message
from ticketing.application.models import OrderView, SeatView
from ticketing.domain.value_objects import EventId, OrderId, SeatId

_ORDER = TypeAdapter(OrderView)
_SEAT = TypeAdapter(SeatView)

# Older orders are read from PostgreSQL.
_ORDER_TTL = timedelta(days=1)

_PUT_ORDER = """
local current = redis.call('GET', KEYS[1])
if current and cjson.decode(current).version >= tonumber(ARGV[2]) then return 0 end
redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[3])
redis.call('PUBLISH', KEYS[1], ARGV[1])
return 1
"""

_DISCARD_QUEUED = """
local current = redis.call('GET', KEYS[1])
if current and cjson.decode(current).version == 0 then return redis.call('DEL', KEYS[1]) end
return 0
"""

_PUT_SEAT = """
local current = redis.call('HGET', KEYS[1], ARGV[1])
if current and cjson.decode(current).version >= tonumber(ARGV[3]) then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[2])
return 1
"""


class RedisOrderStatusStore:
    """One JSON value per order. Its key is also the channel that announces changes."""

    def __init__(self, redis: Redis, namespace: str = "") -> None:
        self._redis = redis
        self._namespace = namespace
        self._updates = SharedSubscription(redis, f"{namespace}order:*")

    async def create_queued(self, view: OrderView) -> OrderView | None:
        with translate_errors():
            existing = await self._redis.set(
                self._key(view.order_id),
                _ORDER.dump_json(view).decode(),
                nx=True,
                get=True,
                ex=_ORDER_TTL,
            )
        return None if existing is None else _ORDER.validate_json(str(existing))

    async def discard_queued(self, order_id: OrderId) -> None:
        with translate_errors():
            await self._redis.eval(_DISCARD_QUEUED, 1, self._key(order_id))

    async def get(self, order_id: OrderId) -> OrderView | None:
        with translate_errors():
            value = await self._redis.get(self._key(order_id))
        return None if value is None else _ORDER.validate_json(value)

    async def put(self, view: OrderView) -> None:
        with translate_errors():
            await self._redis.eval(
                _PUT_ORDER,
                1,
                self._key(view.order_id),
                _ORDER.dump_json(view).decode(),
                view.version,
                int(_ORDER_TTL.total_seconds()),
            )

    async def subscribe(self, order_id: OrderId) -> AsyncGenerator[OrderView]:
        # Listen before reading, so no change is missed in between.
        async with self._updates.listen(self._key(order_id)) as messages:
            last = await self.get(order_id)
            if last is not None:
                yield last
            while True:
                view = _ORDER.validate_json(await next_message(messages))
                if last is None or view.version > last.version:
                    last = view
                    yield view

    def _key(self, order_id: OrderId) -> str:
        return f"{self._namespace}order:{order_id}"


class RedisSeatMapStore:
    """One hash per event, with a JSON value per seat."""

    def __init__(self, redis: Redis, namespace: str = "") -> None:
        self._redis = redis
        self._namespace = namespace

    async def get(self, event_id: EventId, seat_id: SeatId) -> SeatView | None:
        with translate_errors():
            value = await self._redis.hget(self._key(event_id), str(seat_id))
        return None if value is None else _SEAT.validate_json(value)

    async def list_by_event(self, event_id: EventId) -> Sequence[SeatView]:
        with translate_errors():
            values = await self._redis.hvals(self._key(event_id))
        return [_SEAT.validate_json(value) for value in values]

    async def put(self, view: SeatView) -> None:
        with translate_errors():
            await self._redis.eval(
                _PUT_SEAT,
                1,
                self._key(view.event_id),
                str(view.seat_id),
                _SEAT.dump_json(view).decode(),
                view.version,
            )

    def _key(self, event_id: EventId) -> str:
        return f"{self._namespace}seats:{event_id}"
