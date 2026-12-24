"""Who is calling, and what their role allows."""

from collections.abc import Awaitable, Callable
from typing import Annotated

from fastapi import Depends, Request, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from ticketing.adapters.inbound.api.services import Services
from ticketing.application.errors import InvalidTokenError, RateLimitedError
from ticketing.application.models import Identity
from ticketing.domain.entities import UserRole

_bearer = HTTPBearer(
    auto_error=False,
    description="The `access_token` that **Log in**, **Sign up** or **Enter as a guest** returns",
)


async def _authenticate(
    services: Services,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Security(_bearer)],
) -> Identity:
    if credentials is None:
        raise InvalidTokenError("log in to continue")
    return services.sessions.authenticate(credentials.credentials)


CurrentUser = Annotated[Identity, Depends(_authenticate)]


def _require(*roles: UserRole) -> Callable[..., Awaitable[Identity]]:
    async def check(user: CurrentUser, services: Services) -> Identity:
        await services.require_role(user, frozenset(roles))
        return user

    return check


Organizer = Annotated[Identity, Depends(_require(UserRole.ORGANIZER, UserRole.OPERATOR))]
Operator = Annotated[Identity, Depends(_require(UserRole.OPERATOR))]


def client_address(request: Request) -> str:
    """Behind a proxy, it is right only if ``FORWARDED_ALLOW_IPS`` trusts that proxy."""
    return request.client.host if request.client else "unknown"


async def limit_by_address(request: Request, services: Services) -> None:
    retry_after = await services.address_limiter.acquire(f"address:{client_address(request)}")
    if retry_after is not None:
        raise RateLimitedError(retry_after)
