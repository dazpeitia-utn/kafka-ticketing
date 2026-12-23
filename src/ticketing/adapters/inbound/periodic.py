import asyncio
from collections.abc import Awaitable, Callable

import structlog

from ticketing.adapters.stopping import sleep_unless_stopped
from ticketing.application.errors import TransientError

log = structlog.get_logger(__name__)


async def run_periodically(
    task: Callable[[], Awaitable[bool]], interval_seconds: float, stop: asyncio.Event
) -> None:
    """Run ``task`` until ``stop`` is set. If it returns ``True``, repeat without waiting."""
    while not stop.is_set():
        try:
            has_more = await task()
        except TransientError as error:
            log.warning("periodic_task_failed", error=str(error))
            has_more = False
        if not has_more:
            await sleep_unless_stopped(stop, interval_seconds)
