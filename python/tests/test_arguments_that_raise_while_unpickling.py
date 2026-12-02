"""A task whose arguments name classes this worker imports, but raise while
they unpickle, fails the same way on every worker, so its run fails.

An ImportError or AttributeError raised this way, as by a ``__setstate__``,
names no module or class the worker is missing, so the message is not left
pending for another worker.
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
    """An argument whose ``__setstate__`` raises the error it was made with."""

    def __init__(self, error: type[Exception]) -> None:
        self.error = error

    def __getstate__(self) -> dict[str, Any]:
        return {"error": self.error}

    def __setstate__(self, state: dict[str, Any]) -> None:
        raise state["error"]("raised while unpickling")


async def receive(fragile: Fragile, retry: Retry = Retry(attempts=3)) -> None:
    pass  # pragma: no cover


@pytest.fixture(params=[AttributeError, ImportError, ModuleNotFoundError])
def error(request: pytest.FixtureRequest) -> type[Exception]:
    return request.param


async def run_worker(docket: Docket) -> None:
    async with Worker(
        docket,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
        redelivery_timeout=timedelta(milliseconds=100),
    ) as worker:
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)


async def pending_count(docket: Docket) -> int:
    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    return pending["pending"]


def failures(caplog: pytest.LogCaptureFixture, error: type[Exception]) -> int:
    """How many logged failures carry the error from ``__setstate__``."""
    return sum(
        1
        for record in caplog.records
        if record.exc_info and type(record.exc_info[1]) is error
    )


async def test_the_run_fails_after_its_retries(
    docket: Docket, error: type[Exception], caplog: pytest.LogCaptureFixture
):
    docket.register(receive)
    execution = await docket.add(receive, key="fragile")(Fragile(error))

    with caplog.at_level(logging.ERROR):
        await run_worker(docket)

    await execution.sync()
    assert execution.state == ExecutionState.FAILED
    assert execution.error == f"{error.__name__}: raised while unpickling"
    assert await pending_count(docket) == 0
    assert failures(caplog, error) == 3
