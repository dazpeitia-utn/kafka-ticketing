from datetime import UTC, datetime, timedelta
from uuid import uuid4

import jwt
import pytest

from ticketing.adapters.outbound.security.passwords import Argon2PasswordHasher
from ticketing.adapters.outbound.security.tokens import JwtTokenIssuer
from ticketing.application.errors import InvalidTokenError
from ticketing.application.models import Identity
from ticketing.domain.entities import UserRole
from ticketing.domain.value_objects import UserId

SECRET = "a secret that only the tests know"
NOW = datetime(2026, 1, 1, tzinfo=UTC)
LATER = NOW + timedelta(minutes=1)
OPERATOR = Identity(user_id=UserId(uuid4()), role=UserRole.OPERATOR, version=3)


def test_a_token_describes_its_user_until_it_expires() -> None:
    tokens = JwtTokenIssuer(SECRET)
    token = tokens.issue(OPERATOR, LATER)
    assert tokens.read(token, NOW) == OPERATOR
    with pytest.raises(InvalidTokenError):
        tokens.read(token, LATER)


def test_forged_tokens_are_rejected() -> None:
    tokens = JwtTokenIssuer(SECRET)
    header, claims, signature = tokens.issue(OPERATOR, LATER).split(".")
    payload = jwt.decode(f"{header}.{claims}.{signature}", options={"verify_signature": False})
    forged = [
        "",
        "a.b.c",
        f"{header}.{claims}.",
        jwt.encode(payload, None, "none"),
        jwt.encode(payload, "x" * 32, "HS256"),
        jwt.encode(payload | {"iss": "other"}, SECRET, "HS256"),
        jwt.encode(payload | {"role": "ROOT"}, SECRET, "HS256"),
        jwt.encode({"iss": "ticketing", "sub": payload["sub"]}, SECRET, "HS256"),
    ]
    for token in forged:
        with pytest.raises(InvalidTokenError):
            tokens.read(token, NOW)


async def test_passwords_are_hashed_with_their_own_salt() -> None:
    passwords = Argon2PasswordHasher()
    first, second = await passwords.hash("four words"), await passwords.hash("four words")
    assert first != second
    assert "four words" not in first
    assert await passwords.verify("four words", first)
    assert not await passwords.verify("four word", first)
    assert not await passwords.verify("no account has this password", None)
