import asyncio
from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing, suppress
from typing import Annotated
from uuid import UUID

import structlog
from fastapi import APIRouter, Header, Path, Query, Response
from fastapi.responses import StreamingResponse

from ticketing.adapters.inbound.api.errors import error_responses
from ticketing.adapters.inbound.api.schemas import (
    BookingRequest,
    EventResponse,
    OrderResponse,
    OrderSummaryResponse,
    PaymentRequest,
    SeatResponse,
)
from ticketing.adapters.inbound.api.services import Services
from ticketing.application.errors import TransientError
from ticketing.application.models import OrderView
from ticketing.domain.exceptions import InvalidStateTransitionError
from ticketing.domain.state_machine import OrderStatus
from ticketing.domain.value_objects import EventId, IdempotencyKey, OrderId, SeatId, UserId

log = structlog.get_logger(__name__)

_KEEP_ALIVE_SECONDS = 15.0

UserIdHeader = Annotated[
    UUID,
    Header(
        alias="X-User-Id",
        description="User making the request. The demo trusts it, it is not real authentication",
        examples=["3b0e8f0e-61c9-4f0e-8d0a-6f1f4c7f2c02"],
    ),
]
OrderIdPath = Annotated[
    UUID,
    Path(description="Order", examples=["e3a1b7c4-92d5-5f60-a8e2-4c6b1d9f7053"]),
]
EventIdPath = Annotated[
    UUID,
    Path(description="Event", examples=["0d7f4c1e-8a53-4b36-9f0e-2f1c7d5b8a10"]),
]

router = APIRouter(prefix="/v1")


@router.get(
    "/events",
    tags=["Events"],
    summary="List events",
    response_model=list[EventResponse],
    responses=error_responses(422),
)
async def list_events(
    services: Services,
    limit: Annotated[int, Query(ge=1, le=100, description="Most events to return")] = 20,
) -> list[EventResponse]:
    """Return the events on sale, those that start first at the top."""
    return [EventResponse.of(event) for event in await services.list_events(limit)]


@router.get(
    "/events/{event_id}",
    tags=["Events"],
    summary="Get an event",
    response_model=EventResponse,
    responses=error_responses(404, 422),
)
async def get_event(event_id: EventIdPath, services: Services) -> EventResponse:
    """Return the name and date of one event. Its seats have their own endpoint."""
    return EventResponse.of(await services.get_event(EventId(event_id)))


@router.get(
    "/events/{event_id}/seats",
    tags=["Events"],
    summary="Get the seat map",
    response_model=list[SeatResponse],
    responses=error_responses(404, 422),
)
async def get_seat_map(event_id: EventIdPath, services: Services) -> list[SeatResponse]:
    """Return every seat of the event with its status, sorted by label.

    The map can be a moment behind, so a seat shown as `AVAILABLE` may already be taken.
    """
    return [SeatResponse.of(seat) for seat in await services.get_seat_map(EventId(event_id))]


@router.post(
    "/bookings",
    tags=["Bookings"],
    summary="Book a seat",
    status_code=202,
    response_model=OrderResponse,
    response_description="The booking is in the queue",
    responses=error_responses(404, 409, 422, 429),
)
async def book_seat(
    booking: BookingRequest,
    user_id: UserIdHeader,
    idempotency_key: Annotated[
        str,
        Header(
            alias="Idempotency-Key",
            min_length=1,
            max_length=IdempotencyKey.MAX_LENGTH,
            description=(
                "Unique text for this purchase. Repeat it to retry safely: "
                "the same key always returns the same order"
            ),
            examples=["b7d2f0c8-purchase-1"],
        ),
    ],
    services: Services,
    response: Response,
) -> OrderResponse:
    """Put a booking in the queue and return its order.

    A `202` does not mean that the seat is yours. Follow the order until it leaves `QUEUED`:
    `PENDING_PAYMENT` means that the seat is held, and `REJECTED` explains why it is not.
    """
    order = await services.submit_booking(
        UserId(user_id),
        EventId(booking.event_id),
        SeatId(booking.seat_id),
        IdempotencyKey(idempotency_key),
    )
    response.headers["Location"] = f"/v1/orders/{order.order_id}"
    return OrderResponse.of(order)


@router.get(
    "/orders",
    tags=["Orders"],
    summary="List my orders",
    response_model=list[OrderSummaryResponse],
    responses=error_responses(422),
)
async def list_orders(
    user_id: UserIdHeader,
    services: Services,
    limit: Annotated[int, Query(ge=1, le=100, description="Most orders to return")] = 50,
) -> list[OrderSummaryResponse]:
    """Return the orders of the user, newest first, with their event and seat.

    An order appears once it leaves `QUEUED`. Until then, use **Get an order**.
    """
    summaries = await services.list_orders(UserId(user_id), limit)
    return [OrderSummaryResponse.of(summary) for summary in summaries]


@router.get(
    "/orders/{order_id}",
    tags=["Orders"],
    summary="Get an order",
    response_model=OrderResponse,
    responses=error_responses(404, 422),
)
async def get_order(
    order_id: OrderIdPath, user_id: UserIdHeader, services: Services
) -> OrderResponse:
    """Return the current status of the order and, while it waits, its place in the queue."""
    progress = await services.get_order(OrderId(order_id), UserId(user_id))
    return OrderResponse.of(progress.order, progress.queue_position)


@router.get(
    "/orders/{order_id}/stream",
    tags=["Orders"],
    summary="Follow an order live",
    response_class=StreamingResponse,
    response_description="Server-sent events, one per change of status",
    responses={
        200: {
            "content": {
                "text/event-stream": {
                    "schema": {"type": "string"},
                    "example": 'id: 1\nevent: order\ndata: {"status": "PENDING_PAYMENT"}\n\n',
                }
            }
        },
        **error_responses(404, 422),
    },
)
async def stream_order(
    order_id: OrderIdPath, user_id: UserIdHeader, services: Services
) -> StreamingResponse:
    """Send the order now and after every change, as server-sent events.

    Each `order` event carries the same JSON as **Get an order**, without the queue position. The
    stream ends when the status is final. If it ends earlier, connect again.

    The browser `EventSource` cannot send headers. Read this endpoint with `fetch`.
    """
    await services.get_order(OrderId(order_id), UserId(user_id))  # Checks that it is theirs.
    return StreamingResponse(
        _to_events(services.watch_order(OrderId(order_id))),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


@router.post(
    "/orders/{order_id}/payment",
    tags=["Orders"],
    summary="Pay an order",
    status_code=202,
    response_model=OrderResponse,
    response_description="The payment was requested",
    responses=error_responses(403, 404, 409, 422),
)
async def pay_order(
    order_id: OrderIdPath,
    user_id: UserIdHeader,
    services: Services,
    payment: PaymentRequest | None = None,
) -> OrderResponse:
    """Request the payment of an order in `PENDING_PAYMENT`.

    From this moment the order cannot expire. The charge is simulated, so no card is needed.
    Paying twice returns `409`.

    The body is optional. In demo mode, its `scenario` chooses the result of the charge.
    """
    progress = await services.get_order(OrderId(order_id), UserId(user_id))
    if progress.order.status is OrderStatus.QUEUED:
        raise InvalidStateTransitionError(
            "order", OrderStatus.QUEUED, OrderStatus.PAYMENT_PROCESSING
        )
    scenario = payment.scenario if payment else None
    return OrderResponse.of(
        await services.request_payment(OrderId(order_id), UserId(user_id), scenario)
    )


async def _to_events(views: AsyncGenerator[OrderView]) -> AsyncIterator[str]:
    async with aclosing(views):
        upcoming = asyncio.ensure_future(anext(views))
        try:
            while True:
                done, _ = await asyncio.wait({upcoming}, timeout=_KEEP_ALIVE_SECONDS)
                if not done:  # Proxies close connections that stay silent.
                    yield ": keep-alive\n\n"
                    continue
                view = upcoming.result()
                body = OrderResponse.of(view).model_dump_json()
                yield f"id: {view.version}\nevent: order\ndata: {body}\n\n"
                upcoming = asyncio.ensure_future(anext(views))
        except StopAsyncIteration:
            return
        except TransientError as error:
            log.warning("stream_interrupted", error=str(error))
        finally:
            upcoming.cancel()
            with suppress(asyncio.CancelledError, StopAsyncIteration, TransientError):
                await upcoming
