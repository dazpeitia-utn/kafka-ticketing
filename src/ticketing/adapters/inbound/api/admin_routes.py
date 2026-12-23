from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Path, Query

from ticketing.adapters.inbound.api.errors import error_responses
from ticketing.adapters.inbound.api.schemas import (
    CreateEventRequest,
    DeadLetterResponse,
    EventResponse,
)
from ticketing.adapters.inbound.api.services import Services
from ticketing.application.models import DeadLetterStatus
from ticketing.application.use_cases.create_event import seat_labels
from ticketing.domain.value_objects import Money

DeadLetterIdPath = Annotated[
    UUID,
    Path(description="Failed message", examples=["91c4e6d2-7b08-4a5f-b3d1-6e2f8a0c5d74"]),
]

router = APIRouter(prefix="/v1/admin", tags=["Admin"])


@router.post(
    "/events",
    summary="Create an event",
    status_code=201,
    response_model=EventResponse,
    responses=error_responses(401, 422),
)
async def create_event(request: CreateEventRequest, services: Services) -> EventResponse:
    """Put an event on sale with `rows` x `seats_per_row` seats, all at the same price."""
    event = await services.create_event(
        request.name,
        request.starts_at,
        seat_labels(request.rows, request.seats_per_row),
        Money(request.price_cents),
    )
    return EventResponse.of(event)


@router.get(
    "/dead-letters",
    summary="List failed messages",
    response_model=list[DeadLetterResponse],
    responses=error_responses(401, 422),
)
async def list_dead_letters(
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
    responses=error_responses(401, 404, 409, 422),
)
async def replay_dead_letter(dead_letter_id: DeadLetterIdPath, services: Services) -> None:
    """Send the message back to its original topic, with all its retries available again.

    Use it once the cause of the failure is fixed. A payment is never charged twice.
    """
    await services.replay_dead_letter(dead_letter_id)


@router.post(
    "/dead-letters/{dead_letter_id}/discard",
    summary="Discard a failed message",
    status_code=204,
    response_model=None,
    response_description="The message is marked as discarded",
    responses=error_responses(401, 404, 409, 422),
)
async def discard_dead_letter(dead_letter_id: DeadLetterIdPath, services: Services) -> None:
    """Mark the message as not worth replaying. It stays stored, but leaves the pending list."""
    await services.discard_dead_letter(dead_letter_id)
