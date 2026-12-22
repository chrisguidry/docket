"""A task whose arguments raise AttributeError while they unpickle, other than
in the lookup of a module's class or function, fails the same way on every
worker, so its run fails, and ``Retry`` handles it.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta
from typing import Any

import pytest

from docket import Docket, Retry, Worker
from docket.execution import ExecutionState


class Fragile:
    """An argument whose ``__setstate__`` reads its state the wrong way."""

    def __init__(self, n: int) -> None:
        self.n = n

    def __getstate__(self) -> dict[str, Any]:
        return {"n": self.n}

    def __setstate__(self, state: Any) -> None:
        self.n = state.n


async def receive(fragile: Fragile, retry: Retry = Retry(attempts=3)) -> None:
    pass  # pragma: no cover


async def run_worker(docket: Docket) -> None:
    async with Worker(
        docket,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
        # The default redelivery timeout is long enough that a slow runner
        # cannot let the sweep reclaim the message and run the task again.
    ) as worker:
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)


async def pending_count(docket: Docket) -> int:
    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    return pending["pending"]


def failures(caplog: pytest.LogCaptureFixture) -> int:
    """How many logged failures carry the error from ``__setstate__``."""
    return sum(
        1
        for record in caplog.records
        if record.exc_info and type(record.exc_info[1]) is AttributeError
    )


async def test_the_run_fails_after_its_retries(
    docket: Docket, caplog: pytest.LogCaptureFixture
):
    docket.register(receive)
    execution = await docket.add(receive, key="fragile")(Fragile(1))

    with caplog.at_level(logging.ERROR):
        await run_worker(docket)

    await execution.sync()
    assert execution.state == ExecutionState.FAILED
    assert execution.error == "AttributeError: 'dict' object has no attribute 'n'"
    assert await pending_count(docket) == 0
    assert failures(caplog) == 3
