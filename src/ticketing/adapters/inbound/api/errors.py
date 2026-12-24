"""Turns the errors of the core into HTTP responses with one shared body."""

from collections.abc import Awaitable, Callable
from typing import Any

import structlog
from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException

from ticketing.adapters.inbound.api.schemas import ErrorDetail, ErrorResponse
from ticketing.application.errors import (
    DeadLetterAlreadyHandledError,
    DeadLetterNotFoundError,
    DemoModeDisabledError,
    EmailTakenError,
    EventNotFoundError,
    ForbiddenError,
    GatewayReferenceUsedError,
    IdempotencyKeyReusedError,
    InvalidCredentialsError,
    InvalidTokenError,
    MessagePublishError,
    OrderNotFoundError,
    RateLimitedError,
    SeatNotFoundError,
    SeatUnavailableError,
    TransientError,
)
from ticketing.domain.exceptions import (
    InvalidStateTransitionError,
    InvalidValueError,
    ReservationExpiredError,
)

log = structlog.get_logger(__name__)

_ERRORS: dict[type[Exception], tuple[int, str]] = {
    InvalidTokenError: (401, "unauthorized"),
    InvalidCredentialsError: (401, "invalid_credentials"),
    ForbiddenError: (403, "forbidden"),
    DemoModeDisabledError: (403, "demo_mode_disabled"),
    EventNotFoundError: (404, "event_not_found"),
    SeatNotFoundError: (404, "seat_not_found"),
    OrderNotFoundError: (404, "order_not_found"),
    DeadLetterNotFoundError: (404, "dead_letter_not_found"),
    EmailTakenError: (409, "email_taken"),
    SeatUnavailableError: (409, "seat_unavailable"),
    IdempotencyKeyReusedError: (409, "idempotency_key_reused"),
    GatewayReferenceUsedError: (409, "gateway_ref_used"),
    InvalidStateTransitionError: (409, "invalid_state"),
    ReservationExpiredError: (409, "reservation_expired"),
    DeadLetterAlreadyHandledError: (409, "dead_letter_already_handled"),
    InvalidValueError: (422, "invalid_request"),
    RateLimitedError: (429, "rate_limited"),
}

_DESCRIPTIONS = {
    401: ("The token or the credentials are not valid", "unauthorized", "log in to continue"),
    403: (
        "The role of the user does not allow it, or it needs the demo mode",
        "forbidden",
        "your role cannot do this",
    ),
    404: ("It does not exist, or belongs to another user", "order_not_found", "order not found"),
    409: ("It conflicts with the current state", "seat_unavailable", "seat A-01 is taken"),
    422: ("The request is invalid", "invalid_request", "the request is invalid"),
    429: ("Too many requests. Wait for `Retry-After` seconds", "rate_limited", "too many requests"),
    503: ("A service is down. Try again", "service_unavailable", "try again in a moment"),
}


def error_responses(*statuses: int) -> dict[int | str, dict[str, Any]]:
    """Document the errors of an endpoint. Every endpoint can also return 503."""
    responses: dict[int | str, dict[str, Any]] = {}
    for status in sorted({*statuses, 503}):
        description, code, message = _DESCRIPTIONS[status]
        example = {"code": code, "message": message, "details": []}
        responses[status] = {
            "model": ErrorResponse,
            "description": description,
            "content": {"application/json": {"example": example}},
        }
    return responses


def add_error_handlers(app: FastAPI) -> None:
    for error_type, (status, code) in _ERRORS.items():
        app.add_exception_handler(error_type, _known_error(status, code))
    app.add_exception_handler(TransientError, _service_unavailable)
    app.add_exception_handler(MessagePublishError, _service_unavailable)
    app.add_exception_handler(RequestValidationError, _invalid_request)
    app.add_exception_handler(HTTPException, _http_error)
    app.add_exception_handler(Exception, _unexpected_error)


def _known_error(status: int, code: str) -> Callable[[Request, Exception], Awaitable[JSONResponse]]:
    async def handle(_: Request, error: Exception) -> JSONResponse:
        headers = None
        if isinstance(error, RateLimitedError):
            headers = {"Retry-After": str(error.retry_after_seconds)}
        elif isinstance(error, InvalidTokenError):
            headers = {"WWW-Authenticate": "Bearer"}
        return _respond(status, code, str(error), headers=headers)

    return handle


async def _service_unavailable(request: Request, error: Exception) -> JSONResponse:
    # The details may contain host names, so they only go to the log.
    log.warning("service_unavailable", path=request.url.path, error=str(error))
    return _respond(503, "service_unavailable", "try again in a moment")


async def _invalid_request(_: Request, error: Exception) -> JSONResponse:
    details = []
    if isinstance(error, RequestValidationError):
        details = [
            ErrorDetail(field=".".join(map(str, problem["loc"])), message=problem["msg"])
            for problem in error.errors()
        ]
    return _respond(422, "invalid_request", "the request is invalid", details)


async def _http_error(_: Request, error: Exception) -> JSONResponse:
    if not isinstance(error, HTTPException):
        raise error
    codes = {404: "not_found", 405: "method_not_allowed"}
    code = codes.get(error.status_code, "http_error")
    return _respond(error.status_code, code, error.detail, headers=error.headers)


async def _unexpected_error(request: Request, error: Exception) -> JSONResponse:
    log.error("unexpected_error", path=request.url.path, exc_info=error)
    return _respond(500, "internal_error", "unexpected error")


def _respond(
    status: int,
    code: str,
    message: str,
    details: list[ErrorDetail] | None = None,
    headers: Any = None,
) -> JSONResponse:
    body = ErrorResponse(code=code, message=message, details=details or [])
    return JSONResponse(body.model_dump(), status_code=status, headers=headers)
