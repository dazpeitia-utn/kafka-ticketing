from typing import Annotated
from uuid import UUID

import structlog
from fastapi import APIRouter, Path, Query

from ticketing.adapters.inbound.api.authentication import Operator, Organizer
from ticketing.adapters.inbound.api.errors import error_responses
from ticketing.adapters.inbound.api.schemas import (
    ConfirmReviewRequest,
    CreateEventRequest,
    DeadLetterResponse,
    EventResponse,
    OrderResponse,
    PaymentReviewResponse,
)
from ticketing.adapters.inbound.api.services import Services
from ticketing.application.models import DeadLetterStatus
from ticketing.application.use_cases.create_event import seat_labels
from ticketing.domain.value_objects import Money, OrderId

log = structlog.get_logger(__name__)

DeadLetterIdPath = Annotated[
    UUID,
    Path(description="Failed message", examples=["91c4e6d2-7b08-4a5f-b3d1-6e2f8a0c5d74"]),
]
OrderIdPath = Annotated[
    UUID, Path(description="Order", examples=["e3a1b7c4-92d5-5f60-a8e2-4c6b1d9f7053"])
]

router = APIRouter(prefix="/v1/admin", tags=["Admin"])


@router.post(
    "/events",
    summary="Create an event",
    status_code=201,
    response_model=EventResponse,
    responses=error_responses(401, 403, 422),
)
async def create_event(
    request: CreateEventRequest, user: Organizer, services: Services
) -> EventResponse:
    """Put an event on sale with `rows` x `seats_per_row` seats, all at the same price.

    It needs the role `ORGANIZER` or `OPERATOR`. The rest of this section needs `OPERATOR`.
    """
    event = await services.create_event(
        request.name,
        request.starts_at,
        seat_labels(request.rows, request.seats_per_row),
        Money(request.price_cents),
    )
    log.info("event_created", event_id=str(event.id), user_id=str(user.user_id))
    return EventResponse.of(event)


@router.get(
    "/dead-letters",
    summary="List failed messages",
    response_model=list[DeadLetterResponse],
    responses=error_responses(401, 403, 422),
)
async def list_dead_letters(
    _: Operator,
    services: Services,
    status: Annotated[
        DeadLetterStatus, Query(description="Only messages with this status")
    ] = DeadLetterStatus.PENDING,
    limit: Annotated[int, Query(ge=1, le=500, description="Most messages to return")] = 50,
) -> list[DeadLetterResponse]:
    """Return the messages that reached the dead letter queue, oldest first."""
    letters = await services.list_dead_letters(status, limit)
    return [DeadLetterResponse.of(letter) for letter in letters]


@router.post(
    "/dead-letters/{dead_letter_id}/replay",
    summary="Replay a failed message",
    status_code=204,
    response_model=None,
    response_description="The message is back in its topic",
    responses=error_responses(401, 403, 404, 409, 422),
)
async def replay_dead_letter(
    dead_letter_id: DeadLetterIdPath, user: Operator, services: Services
) -> None:
    """Send the message back to its original topic, with all its retries available again.

    Use it once the cause of the failure is fixed. A payment is never charged twice.
    """
    await services.replay_dead_letter(dead_letter_id)
    log.info("dead_letter_replayed", id=str(dead_letter_id), user_id=str(user.user_id))


@router.post(
    "/dead-letters/{dead_letter_id}/discard",
    summary="Discard a failed message",
    status_code=204,
    response_model=None,
    response_description="The message is marked as discarded",
    responses=error_responses(401, 403, 404, 409, 422),
)
async def discard_dead_letter(
    dead_letter_id: DeadLetterIdPath, user: Operator, services: Services
) -> None:
    """Mark the message as not worth replaying. It stays stored, but leaves the pending list."""
    await services.discard_dead_letter(dead_letter_id)
    log.info("dead_letter_discarded", id=str(dead_letter_id), user_id=str(user.user_id))


@router.get(
    "/payment-reviews",
    summary="List payments in review",
    response_model=list[PaymentReviewResponse],
    responses=error_responses(401, 403, 422),
)
async def list_payment_reviews(
    _: Operator,
    services: Services,
    limit: Annotated[int, Query(ge=1, le=500, description="Most orders to return")] = 50,
) -> list[PaymentReviewResponse]:
    """Return the orders in `PAYMENT_REVIEW`, those that wait the longest first.

    Nobody knows whether these users were charged, so their seats stay held. Replay the failed
    message to charge again safely, or check the gateway and resolve the order by hand.
    """
    return [PaymentReviewResponse.of(item) for item in await services.list_payment_reviews(limit)]


@router.post(
    "/payment-reviews/{order_id}/confirm",
    summary="Confirm an order in review",
    response_model=OrderResponse,
    responses=error_responses(401, 403, 404, 409, 422),
)
async def confirm_payment_review(
    order_id: OrderIdPath, request: ConfirmReviewRequest, user: Operator, services: Services
) -> OrderResponse:
    """Sell the seat, because the charge is in the gateway. It cannot be undone.

    Returns `409` if the order is not in review, for example while a replay is charging it.
    """
    order = await services.confirm_reviewed_order(OrderId(order_id), request.gateway_ref)
    log.info(
        "payment_review_confirmed",
        order_id=str(order_id),
        gateway_ref=request.gateway_ref,
        user_id=str(user.user_id),
    )
    return OrderResponse.of(order)


@router.post(
    "/payment-reviews/{order_id}/cancel",
    summary="Cancel an order in review",
    response_model=OrderResponse,
    responses=error_responses(401, 403, 404, 409, 422),
)
async def cancel_payment_review(
    order_id: OrderIdPath, user: Operator, services: Services
) -> OrderResponse:
    """Release the seat. It cannot be undone.

    Do it only after checking in the gateway that the user was not charged, or after refunding
    them. The order ends in `PAYMENT_FAILED`, with the reason `CANCELLED_BY_OPERATOR`. Returns
    `409` if the order is not in review, for example while a replay is charging it.
    """
    order = await services.cancel_reviewed_order(OrderId(order_id))
    log.info("payment_review_cancelled", order_id=str(order_id), user_id=str(user.user_id))
    return OrderResponse.of(order)
