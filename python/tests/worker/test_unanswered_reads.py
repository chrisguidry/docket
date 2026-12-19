"""A worker stops even when Redis never answers its last read.

A data connection has no read timeout, so a read on a connection that a
network partition silently cut can wait for hours.  The worker waits for that
read only so long, then gives it up.
"""

import asyncio
from datetime import timedelta
from typing import Any

import pytest

from docket import Docket, Worker


@pytest.fixture
async def reading(docket: Docket, monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Make every delivery read wait forever, and set the event once one has
    started."""
    started = asyncio.Event()
    async with docket.redis() as redis:
        client = type(redis)

    async def never_answer(self: Any, *args: Any, **kwargs: Any) -> Any:
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(client, "xreadgroup", never_answer)
    return started


@pytest.fixture
async def stopping(docket: Docket) -> Any:
    async with Worker(
        docket,
        name="stopping",
        minimum_check_interval=timedelta(milliseconds=50),
        reconnection_delay=timedelta(milliseconds=100),
    ) as worker:
        yield worker


async def test_a_worker_whose_read_never_returns_stops_on_one_signal(
    stopping: Worker, reading: asyncio.Event, caplog: pytest.LogCaptureFixture
):
    run = asyncio.create_task(stopping.run_forever())
    await asyncio.wait_for(reading.wait(), timeout=5)
    run.cancel()
    await asyncio.wait([run], timeout=5)

    assert run.cancelled()
    assert "did not answer the worker's last read" in caplog.text


async def test_a_timeout_around_a_worker_whose_read_never_returns_expires(
    stopping: Worker, reading: asyncio.Event
):
    async def run_with_a_deadline() -> None:
        async with asyncio.timeout(0.2):
            await stopping.run_forever()

    run = asyncio.create_task(run_with_a_deadline())
    await asyncio.wait([run], timeout=5)

    assert run.done()
    with pytest.raises(TimeoutError):
        await run
