import asyncio
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.connection import AbstractConnection
from redis.exceptions import ConnectionError, RedisError

from ticketing.application.errors import StorageUnavailableError


class FairConnectionPool(ConnectionPool):
    """Limit the connections, and give them out in order of arrival.

    ``BlockingConnectionPool`` lets new commands go ahead of those already waiting. During a
    traffic spike, some of them waited until they failed.
    """

    def __init__(self, *, max_connections: int, wait_seconds: float, **options: Any) -> None:
        super().__init__(max_connections=max_connections, **options)
        self._slots = asyncio.Semaphore(max_connections)
        self._wait_seconds = wait_seconds

    async def get_connection(self, *args: Any, **options: Any) -> AbstractConnection:
        try:
            await asyncio.wait_for(self._slots.acquire(), self._wait_seconds)
        except TimeoutError as error:
            raise ConnectionError("no connection was free in time") from error
        try:
            connection: AbstractConnection = await super().get_connection(*args, **options)  # type: ignore[no-untyped-call]
            return connection
        except BaseException:
            self._slots.release()
            raise

    async def release(self, connection: AbstractConnection) -> None:
        try:
            await super().release(connection)
        finally:
            self._slots.release()


def create_redis(url: str, max_connections: int = 50) -> Redis:
    """During a traffic spike, commands wait up to 5 s for a connection instead of failing."""
    pool = FairConnectionPool.from_url(
        url,
        max_connections=max_connections,
        wait_seconds=5,
        decode_responses=True,
        socket_timeout=2,
        socket_connect_timeout=2,
    )
    return Redis.from_pool(pool)


@contextmanager
def translate_errors() -> Iterator[None]:
    """Turn every Redis failure into ``StorageUnavailableError``."""
    try:
        yield
    except RedisError as error:
        raise StorageUnavailableError(f"redis: {error}") from error
