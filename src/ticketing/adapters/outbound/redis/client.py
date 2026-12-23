from collections.abc import Iterator
from contextlib import contextmanager

from redis.asyncio import BlockingConnectionPool, Redis
from redis.exceptions import RedisError

from ticketing.application.errors import StorageUnavailableError


def create_redis(url: str, max_connections: int = 50) -> Redis:
    """During a traffic spike, commands wait up to 5 s for a connection instead of failing."""
    pool = BlockingConnectionPool.from_url(
        url,
        max_connections=max_connections,
        timeout=5,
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
