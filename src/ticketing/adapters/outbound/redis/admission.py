from datetime import datetime, timedelta

from redis.asyncio import Redis

from ticketing.adapters.outbound.redis.client import translate_errors
from ticketing.domain.value_objects import EventId, OrderId, SeatId, UserId

_ACQUIRE_LOCK = """
if redis.call('SET', KEYS[1], ARGV[1], 'NX', 'PX', ARGV[2]) then return 1 end
if redis.call('GET', KEYS[1]) == ARGV[1] then return 1 end
return 0
"""

_RELEASE_LOCK = """
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0
"""

# One script, so a crash cannot leave a counter that never expires.
_COUNT_REQUEST = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then redis.call('EXPIRE', KEYS[1], ARGV[2]) end
if count <= tonumber(ARGV[1]) then return 0 end
return math.max(redis.call('TTL', KEYS[1]), 1)
"""

# Orders that never leave, for example because they ended in the DLQ, stop counting after this.
_MAX_WAIT = timedelta(hours=1)


class RedisLockService:
    def __init__(self, redis: Redis, namespace: str = "") -> None:
        self._redis = redis
        self._namespace = namespace

    async def acquire_seat(self, seat_id: SeatId, owner: OrderId, ttl: timedelta) -> bool:
        with translate_errors():
            acquired = await self._redis.eval(
                _ACQUIRE_LOCK, 1, self._key(seat_id), str(owner), int(ttl.total_seconds() * 1000)
            )
        return bool(acquired)

    async def release_seat(self, seat_id: SeatId, owner: OrderId) -> None:
        with translate_errors():
            await self._redis.eval(_RELEASE_LOCK, 1, self._key(seat_id), str(owner))

    def _key(self, seat_id: SeatId) -> str:
        return f"{self._namespace}lock:seat:{seat_id}"


class RedisRateLimiter:
    """Allows ``limit`` requests per user in each window of time."""

    def __init__(self, redis: Redis, limit: int, window_seconds: int, namespace: str = "") -> None:
        self._redis = redis
        self._limit = limit
        self._window_seconds = window_seconds
        self._namespace = namespace

    async def acquire(self, user_id: UserId) -> int | None:
        with translate_errors():
            wait = await self._redis.eval(
                _COUNT_REQUEST,
                1,
                f"{self._namespace}rate:{user_id}",
                self._limit,
                self._window_seconds,
            )
        return int(wait) or None


class RedisWaitingRoom:
    """Orders waiting for the reservation worker, sorted by arrival."""

    def __init__(self, redis: Redis, namespace: str = "") -> None:
        self._redis = redis
        self._namespace = namespace

    async def enter(self, event_id: EventId, order_id: OrderId, now: datetime) -> None:
        key = self._key(event_id)
        with translate_errors():
            async with self._redis.pipeline() as pipe:
                pipe.zremrangebyscore(key, "-inf", (now - _MAX_WAIT).timestamp())
                pipe.zadd(key, {str(order_id): now.timestamp()}, nx=True)
                pipe.expire(key, _MAX_WAIT)
                await pipe.execute()

    async def position(self, event_id: EventId, order_id: OrderId) -> int | None:
        with translate_errors():
            rank = await self._redis.zrank(self._key(event_id), str(order_id))
        return rank + 1 if isinstance(rank, int) else None

    async def leave(self, event_id: EventId, order_id: OrderId) -> None:
        with translate_errors():
            await self._redis.zrem(self._key(event_id), str(order_id))

    def _key(self, event_id: EventId) -> str:
        return f"{self._namespace}waiting:{event_id}"
