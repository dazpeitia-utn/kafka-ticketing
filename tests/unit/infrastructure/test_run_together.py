import asyncio

import pytest

from ticketing.infrastructure.workers import run_together


async def test_all_workers_stop_together() -> None:
    stop, finished = asyncio.Event(), []

    async def worker(stop: asyncio.Event) -> None:
        await stop.wait()
        finished.append(1)

    running = asyncio.create_task(run_together({"a": worker, "b": worker}, stop))
    await asyncio.sleep(0)
    stop.set()
    await asyncio.wait_for(running, 1)
    assert len(finished) == 2


async def test_a_failure_ends_the_process() -> None:
    async def healthy(stop: asyncio.Event) -> None:
        await stop.wait()

    async def broken(_: asyncio.Event) -> None:
        raise RuntimeError("lost")

    with pytest.raises(ExceptionGroup, match="unhandled errors"):
        await asyncio.wait_for(run_together({"a": healthy, "b": broken}, asyncio.Event()), 1)
