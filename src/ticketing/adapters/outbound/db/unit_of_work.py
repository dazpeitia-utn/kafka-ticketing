from collections.abc import Iterator
from contextlib import contextmanager
from types import TracebackType
from typing import Self

from sqlalchemy.exc import InterfaceError, OperationalError
from sqlalchemy.exc import TimeoutError as PoolTimeoutError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from ticketing.adapters.outbound.db.repositories import (
    PostgresDeadLetterRepository,
    PostgresEventRepository,
    PostgresInbox,
    PostgresOrderRepository,
    PostgresOutbox,
    PostgresPaymentRepository,
    PostgresSeatRepository,
    PostgresUserRepository,
)
from ticketing.application.errors import StorageUnavailableError

# OperationalError also covers deadlocks and serialization failures. PoolTimeoutError means that
# every connection of this process stayed busy for too long.
_TRANSIENT_ERRORS = (OperationalError, InterfaceError, PoolTimeoutError)


def create_engine(url: str, pool_size: int) -> AsyncEngine:
    """Cap connections at ``pool_size``, so extra work waits instead of hitting PostgreSQL."""
    return create_async_engine(
        url, pool_size=pool_size, max_overflow=0, pool_timeout=10, pool_pre_ping=True
    )


@contextmanager
def translate_errors() -> Iterator[None]:
    """Turn connection problems and deadlocks into ``StorageUnavailableError``."""
    try:
        yield
    except _TRANSIENT_ERRORS as error:
        raise StorageUnavailableError(str(error)) from error


class PostgresUnitOfWork:
    """One transaction on one connection. Use each instance once."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._connection = engine.connect()

    async def __aenter__(self) -> Self:
        with translate_errors():
            await self._connection.start()
        self.events = PostgresEventRepository(self._connection)
        self.seats = PostgresSeatRepository(self._connection)
        self.orders = PostgresOrderRepository(self._connection)
        self.payments = PostgresPaymentRepository(self._connection)
        self.users = PostgresUserRepository(self._connection)
        self.inbox = PostgresInbox(self._connection)
        self.outbox = PostgresOutbox(self._connection)
        self.dead_letters = PostgresDeadLetterRepository(self._connection)
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await self._connection.close()  # Rolls back whatever was not committed.
        if isinstance(exc, _TRANSIENT_ERRORS):
            raise StorageUnavailableError(str(exc)) from exc

    async def commit(self) -> None:
        with translate_errors():
            await self._connection.commit()


class PostgresUnitOfWorkFactory:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    def __call__(self) -> PostgresUnitOfWork:
        return PostgresUnitOfWork(self._engine)
