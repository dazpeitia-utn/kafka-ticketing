import time
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from importlib.metadata import version

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from ticketing.adapters import metrics
from ticketing.adapters.inbound.api import admin_routes, auth_routes, routes, system_routes
from ticketing.adapters.inbound.api.errors import add_error_handlers
from ticketing.adapters.inbound.api.services import ApiServices

_DESCRIPTION = """
Sells each seat exactly once, even when many users want it at the same time.

1. **Log in**, or enter as a guest in demo mode, and send the token in every request.
2. **Book a seat.** The booking goes to a queue and you get an order.
3. **Follow the order**, live or on demand, until the seat is held or the booking is rejected.
4. **Pay** before `expires_at`, and keep following the order until it is final.

Errors always have the same body, with a stable `code`.
"""

_TAGS = [
    {"name": "Accounts", "description": "Sign up and log in."},
    {"name": "Events", "description": "Events on sale and their seats."},
    {"name": "Bookings", "description": "Entry to the booking queue."},
    {"name": "Orders", "description": "Status and payment of a booking."},
    {"name": "Admin", "description": "Create events, failed messages and reviews. Needs a role."},
    {"name": "System", "description": "Health checks and metrics."},
]


def create_app(
    open_services: Callable[[], AbstractAsyncContextManager[ApiServices]],
    cors_origins: Sequence[str] = (),
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with open_services() as services:
            app.state.services = services
            yield

    app = FastAPI(
        title="Kafka Ticketing API",
        version=version("ticketing"),
        summary="Event-driven ticket booking",
        description=_DESCRIPTION,
        openapi_tags=_TAGS,
        lifespan=lifespan,
    )
    app.include_router(auth_routes.router)
    app.include_router(routes.router)
    app.include_router(admin_routes.router)
    app.include_router(system_routes.router)
    add_error_handlers(app)
    app.add_middleware(_MetricsMiddleware)
    app.add_middleware(
        CORSMiddleware,
        allow_origins=list(cors_origins),
        allow_methods=["GET", "POST"],
        allow_headers=["Authorization", "Content-Type", "Idempotency-Key"],
        expose_headers=["Location", "Retry-After"],
    )
    return app


class _MetricsMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self._app(scope, receive, send)
            return
        started = time.perf_counter()

        async def send_and_measure(message: Message) -> None:
            if message["type"] == "http.response.start":
                # The route template, not the path, or each order would create a new series.
                route = getattr(scope.get("route"), "path", "unknown")
                method = scope["method"]
                metrics.HTTP_REQUESTS.labels(method, route, str(message["status"])).inc()
                metrics.HTTP_SECONDS.labels(method, route).observe(time.perf_counter() - started)
            await send(message)

        await self._app(scope, receive, send_and_measure)
