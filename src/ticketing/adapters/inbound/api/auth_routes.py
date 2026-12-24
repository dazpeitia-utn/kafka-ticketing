from fastapi import APIRouter, Depends, Request

from ticketing.adapters.inbound.api.authentication import (
    CurrentUser,
    client_address,
    limit_by_address,
)
from ticketing.adapters.inbound.api.errors import error_responses
from ticketing.adapters.inbound.api.schemas import (
    AccountResponse,
    LogInRequest,
    SessionResponse,
    SignUpRequest,
)
from ticketing.adapters.inbound.api.services import Services
from ticketing.domain.value_objects import Email

router = APIRouter(prefix="/v1/auth", tags=["Accounts"])
_limited = [Depends(limit_by_address)]


@router.post(
    "/signup",
    summary="Sign up",
    status_code=201,
    response_model=SessionResponse,
    responses=error_responses(409, 422, 429),
    dependencies=_limited,
)
async def sign_up(request: SignUpRequest, services: Services) -> SessionResponse:
    """Create a buyer account and log in. The email is not verified yet."""
    session = await services.sign_up(Email(request.email), request.password.get_secret_value())
    return SessionResponse.of(session)


@router.post(
    "/login",
    summary="Log in",
    response_model=SessionResponse,
    responses=error_responses(401, 422, 429),
    dependencies=_limited,
)
async def log_in(body: LogInRequest, request: Request, services: Services) -> SessionResponse:
    """Return a token. Send it in the `Authorization: Bearer` header until `expires_at`.

    To log out, forget the token. A wrong email and a wrong password give the same answer.
    """
    session = await services.log_in(
        Email(body.email), body.password.get_secret_value(), client_address(request)
    )
    return SessionResponse.of(session)


@router.post(
    "/guest",
    summary="Enter as a guest",
    status_code=201,
    response_model=SessionResponse,
    responses=error_responses(403, 429),
    dependencies=_limited,
)
async def enter_as_guest(services: Services) -> SessionResponse:
    """Return the token of a new buyer without an account. Only in demo mode.

    A guest cannot log in again, so their orders are lost when the token expires.
    """
    return SessionResponse.of(services.start_guest_session())


@router.get(
    "/me",
    summary="Get my account",
    response_model=AccountResponse,
    responses=error_responses(401),
)
async def get_me(user: CurrentUser, services: Services) -> AccountResponse:
    """Return the account of the token. Use it to check a stored token when the app opens."""
    return AccountResponse.of(await services.get_account(user))
