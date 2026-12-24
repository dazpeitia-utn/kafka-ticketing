from datetime import datetime
from typing import Protocol

from ticketing.application.models import Identity


class PasswordHasher(Protocol):
    async def hash(self, password: str) -> str: ...

    async def verify(self, password: str, password_hash: str | None) -> bool:
        """Check the password. ``None`` is always wrong, but takes as long as a real hash.

        Otherwise the response time would reveal which emails have an account.
        """
        ...


class TokenIssuer(Protocol):
    def issue(self, identity: Identity, expires_at: datetime) -> str: ...

    def read(self, token: str, now: datetime) -> Identity:
        """Raise ``InvalidTokenError`` if the token is forged, damaged or expired."""
        ...
