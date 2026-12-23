import asyncio
from collections import defaultdict
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

from redis.asyncio import Redis
from redis.exceptions import RedisError

from ticketing.application.errors import StorageUnavailableError


class SharedSubscription:
    """One Redis connection that feeds every live stream of this process.

    A connection per stream would run out of them during a popular sale. The connection opens
    with the first listener and closes with the last one.
    """

    def __init__(self, redis: Redis, pattern: str) -> None:
        self._redis = redis
        self._pattern = pattern
        self._queues: dict[str, set[asyncio.Queue[str | None]]] = defaultdict(set)
        self._reader: asyncio.Task[None] | None = None
        self._ready = asyncio.Event()

    @asynccontextmanager
    async def listen(self, channel: str) -> AsyncIterator[asyncio.Queue[str | None]]:
        """Yield a queue with the messages of the channel. ``None`` means the connection broke."""
        queue: asyncio.Queue[str | None] = asyncio.Queue()
        self._queues[channel].add(queue)
        try:
            if self._reader is None:
                self._ready = asyncio.Event()
                self._reader = asyncio.create_task(self._read(self._ready))
            ready = self._ready
            await ready.wait()
            yield queue
        finally:
            self._queues[channel].discard(queue)
            if not self._queues[channel]:
                del self._queues[channel]
            if not self._queues and self._reader is not None:
                reader, self._reader = self._reader, None
                reader.cancel()
                with suppress(asyncio.CancelledError):
                    await reader

    async def _read(self, ready: asyncio.Event) -> None:
        try:
            async with self._redis.pubsub() as pubsub:
                await pubsub.psubscribe(self._pattern)
                while True:
                    message = await pubsub.get_message(timeout=1.0)
                    if message is None:
                        continue
                    if message["type"] == "psubscribe":  # From here on, nothing is missed.
                        ready.set()
                    elif message["type"] == "pmessage":
                        for queue in self._queues.get(message["channel"], ()):
                            queue.put_nowait(message["data"])
        except RedisError:
            if self._reader is asyncio.current_task():
                self._reader = None  # The next listener connects again.
            for queues in self._queues.values():
                for queue in queues:
                    queue.put_nowait(None)
            ready.set()


async def next_message(queue: asyncio.Queue[str | None]) -> str:
    message = await queue.get()
    if message is None:
        raise StorageUnavailableError("redis: the subscription was interrupted")
    return message
