import asyncio

from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError

# Each hash uses 19 MiB, so a burst of logins could exhaust the memory of a small server.
_MAX_AT_ONCE = 2


class Argon2PasswordHasher:
    """Argon2id with the minimum cost that OWASP recommends."""

    def __init__(self) -> None:
        self._hasher = PasswordHasher(time_cost=2, memory_cost=19_456, parallelism=1)
        self._unknown_account = self._hasher.hash("no account has this password")
        self._slots = asyncio.Semaphore(_MAX_AT_ONCE)

    async def hash(self, password: str) -> str:
        async with self._slots:
            return await asyncio.to_thread(self._hasher.hash, password)

    async def verify(self, password: str, password_hash: str | None) -> bool:
        async with self._slots:
            matches = await asyncio.to_thread(
                self._matches, password, password_hash or self._unknown_account
            )
        return matches and password_hash is not None

    def _matches(self, password: str, password_hash: str) -> bool:
        try:
            return self._hasher.verify(password_hash, password)
        except VerifyMismatchError:
            return False
