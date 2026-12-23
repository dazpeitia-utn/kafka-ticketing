import asyncio
from collections.abc import Awaitable, Callable

import structlog
from fastapi import APIRouter, Response
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from ticketing.adapters.inbound.api.schemas import HealthResponse, ReadinessResponse
from ticketing.adapters.inbound.api.services import Services
from ticketing.application.errors import TransientError

log = structlog.get_logger(__name__)

router = APIRouter(tags=["System"])


@router.get("/health", summary="Check that the API runs", response_model=HealthResponse)
async def health() -> HealthResponse:
    """Answer without checking other services. Restart the process if this fails."""
    return HealthResponse(status="ok")


@router.get(
    "/ready",
    summary="Check that the API can work",
    response_model=ReadinessResponse,
    responses={503: {"model": ReadinessResponse, "description": "A service does not answer"}},
)
async def ready(services: Services, response: Response) -> ReadinessResponse:
    """Check PostgreSQL, Redis and Kafka. Stop sending traffic while this returns `503`."""
    checks = services.readiness_checks
    results = await asyncio.gather(*(_answers(name, check) for name, check in checks.items()))
    if not all(results):
        response.status_code = 503
    return ReadinessResponse(ready=all(results), services=dict(zip(checks, results, strict=True)))


@router.get(
    "/metrics",
    summary="Get Prometheus metrics",
    response_class=Response,
    responses={
        200: {
            "description": "Metrics in the Prometheus text format",
            "content": {"text/plain": {"schema": {"type": "string"}}},
        }
    },
)
async def metrics() -> Response:
    """Return the metrics of this API process. Workers expose their own."""
    return Response(generate_latest(), headers={"Content-Type": CONTENT_TYPE_LATEST})


async def _answers(name: str, check: Callable[[], Awaitable[None]]) -> bool:
    try:
        async with asyncio.timeout(3):
            await check()
    except (TransientError, TimeoutError) as error:
        log.warning("service_not_ready", service=name, error=str(error))
        return False
    return True
