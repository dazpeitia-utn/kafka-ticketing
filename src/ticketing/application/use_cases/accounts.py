from datetime import timedelta
from uuid import uuid4

from ticketing.application.errors import (
    DemoModeDisabledError,
    ForbiddenError,
    InvalidCredentialsError,
    InvalidTokenError,
    RateLimitedError,
)
from ticketing.application.models import Account, Identity, Session
from ticketing.application.ports.admission import RateLimiter
from ticketing.application.ports.clock import Clock
from ticketing.application.ports.persistence import UnitOfWorkFactory
from ticketing.application.ports.security import PasswordHasher, TokenIssuer
from ticketing.domain.entities import User, UserRole
from ticketing.domain.value_objects import Email, UserId, check_password


class Sessions:
    """Creates sessions, and recognizes the user behind a token."""

    def __init__(self, tokens: TokenIssuer, clock: Clock, lifetime: timedelta) -> None:
        self._tokens = tokens
        self._clock = clock
        self._lifetime = lifetime

    def start(self, identity: Identity, email: Email | None) -> Session:
        expires_at = (self._clock.now() + self._lifetime).replace(microsecond=0)
        account = Account(user_id=identity.user_id, email=email, role=identity.role)
        return Session(
            token=self._tokens.issue(identity, expires_at), expires_at=expires_at, account=account
        )

    def authenticate(self, token: str) -> Identity:
        return self._tokens.read(token, self._clock.now())


class SignUp:
    """Create a buyer. Only ``SaveAccount`` can give other roles."""

    def __init__(
        self, new_uow: UnitOfWorkFactory, passwords: PasswordHasher, sessions: Sessions
    ) -> None:
        self._new_uow = new_uow
        self._passwords = passwords
        self._sessions = sessions

    async def __call__(self, email: Email, password: str) -> Session:
        check_password(password)
        user = User(
            id=UserId(uuid4()),
            email=email,
            password_hash=await self._passwords.hash(password),
            role=UserRole.BUYER,
        )
        async with self._new_uow() as uow:
            await uow.users.add(user)
            await uow.commit()
        return self._sessions.start(_identity(user), user.email)


class LogIn:
    def __init__(
        self,
        new_uow: UnitOfWorkFactory,
        passwords: PasswordHasher,
        sessions: Sessions,
        attempts: RateLimiter,
    ) -> None:
        self._new_uow = new_uow
        self._passwords = passwords
        self._sessions = sessions
        self._attempts = attempts

    async def __call__(self, email: Email, password: str, source: str) -> Session:
        """``source`` is where the request comes from.

        Attempts are counted per account and source, so nobody can lock out somebody else.
        """
        retry_after = await self._attempts.acquire(f"login:{source}:{email}")
        if retry_after is not None:
            raise RateLimitedError(retry_after)
        async with self._new_uow() as uow:
            user = await uow.users.get_by_email(email)
        matches = await self._passwords.verify(password, user.password_hash if user else None)
        if user is None or not matches:
            raise InvalidCredentialsError("the email or the password is wrong")
        return self._sessions.start(_identity(user), user.email)


class StartGuestSession:
    """Let a visitor of the demo buy without an account. Guests are not stored."""

    def __init__(self, sessions: Sessions, demo_mode: bool) -> None:
        self._sessions = sessions
        self._demo_mode = demo_mode

    def __call__(self) -> Session:
        if not self._demo_mode:
            raise DemoModeDisabledError("guests can only enter in demo mode")
        guest = Identity(user_id=UserId(uuid4()), role=UserRole.BUYER, version=0)
        return self._sessions.start(guest, None)


class GetAccount:
    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(self, identity: Identity) -> Account:
        if identity.is_guest:
            return Account(user_id=identity.user_id, email=None, role=identity.role)
        async with self._new_uow() as uow:
            user = await uow.users.get(identity.user_id)
        if user is None:
            raise InvalidTokenError("the account does not exist")
        return Account(user_id=user.id, email=user.email, role=user.role)


class RequireRole:
    """Check the stored role, so taking it away works at once and not when the token expires."""

    def __init__(self, new_uow: UnitOfWorkFactory) -> None:
        self._new_uow = new_uow

    async def __call__(self, identity: Identity, allowed: frozenset[UserRole]) -> None:
        if identity.role not in allowed:  # Saves a query, because tokens cannot be forged.
            raise ForbiddenError("your role cannot do this")
        async with self._new_uow() as uow:
            user = await uow.users.get(identity.user_id)
        if user is None or user.version != identity.version:
            raise InvalidTokenError("the account changed, log in again")


class SaveAccount:
    """Create an account with any role, or replace the role and password of an existing one."""

    def __init__(self, new_uow: UnitOfWorkFactory, passwords: PasswordHasher) -> None:
        self._new_uow = new_uow
        self._passwords = passwords

    async def __call__(self, email: Email, password: str, role: UserRole) -> User:
        check_password(password)
        async with self._new_uow() as uow:
            user = await uow.users.get_by_email(email)
            if user is None:
                password_hash = await self._passwords.hash(password)
                user = User(id=UserId(uuid4()), email=email, password_hash=password_hash, role=role)
                await uow.users.add(user)
            elif user.role is not role or not await self._passwords.verify(
                password, user.password_hash
            ):
                # Whoever signed up with this email may not own it, so the old password must go.
                user.replace_access(await self._passwords.hash(password), role)
                await uow.users.save(user)
            await uow.commit()
        return user


def _identity(user: User) -> Identity:
    return Identity(user_id=user.id, role=user.role, version=user.version)
