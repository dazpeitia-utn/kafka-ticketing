from datetime import datetime
from uuid import UUID

import jwt

from ticketing.application.errors import InvalidTokenError
from ticketing.application.models import Identity
from ticketing.domain.entities import UserRole
from ticketing.domain.value_objects import UserId

_ALGORITHM = "HS256"
_ISSUER = "ticketing"


class JwtTokenIssuer:
    """Signed tokens. Anyone can read their content, but only this key can create them."""

    def __init__(self, secret: str) -> None:
        self._secret = secret

    def issue(self, identity: Identity, expires_at: datetime) -> str:
        claims = {
            "iss": _ISSUER,
            "sub": str(identity.user_id),
            "role": identity.role,
            "ver": identity.version,
            "exp": int(expires_at.timestamp()),
        }
        return jwt.encode(claims, self._secret, _ALGORITHM)

    def read(self, token: str, now: datetime) -> Identity:
        try:
            claims = jwt.decode(
                token,
                self._secret,
                algorithms=[_ALGORITHM],
                issuer=_ISSUER,
                # The expiration is checked below, with the clock of the application.
                options={"require": ["exp", "iss", "sub"], "verify_exp": False},
            )
            if int(claims["exp"]) <= now.timestamp():
                raise InvalidTokenError("the token expired")
            return Identity(
                user_id=UserId(UUID(claims["sub"])),
                role=UserRole(claims["role"]),
                version=int(claims["ver"]),
            )
        except (jwt.InvalidTokenError, KeyError, TypeError, ValueError) as error:
            raise InvalidTokenError("the token is not valid") from error
