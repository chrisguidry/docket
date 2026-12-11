"""A task that raises an exception whose ``__str__`` raises fails like any
other task.  The worker reads the exception's text only after the task has
failed, so an error from ``__str__`` must not stop the worker.
"""

from __future__ import annotations

import asyncio
import logging
from datetime import timedelta

import cloudpickle
import pytest

from docket import Docket, Retry, Worker
from docket.execution import ExecutionState, UnpicklableException, pickle_exception


class Unprintable(Exception):
    """An exception whose ``__str__`` raises."""

    def __str__(self) -> str:
        raise AttributeError("number")


class UnprintableAndUnpicklable(Unprintable):
    def __reduce__(self) -> str:
        raise TypeError("cannot pickle")


async def export() -> None:
    raise Unprintable()


attempts: list[int] = []


async def export_and_count(retry: Retry = Retry(attempts=2)) -> None:
    attempts.append(retry.attempt)
    raise Unprintable()


async def run_worker(docket: Docket) -> None:
    async with Worker(
        docket,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
    ) as worker:
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)


async def pending_count(docket: Docket) -> int:
    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    return pending["pending"]


async def test_the_run_fails_and_the_worker_runs_the_next_task(docket: Docket):
    ran: list[str] = []

    async def the_next_task() -> None:
        ran.append("next")

    docket.register(export)
    execution = await docket.add(export, key="unprintable")()
    await docket.add(the_next_task)()

    await run_worker(docket)

    await execution.sync()
    assert execution.state == ExecutionState.FAILED
    assert execution.error == "Unprintable: <exception str() failed>"
    assert ran == ["next"]
    assert await pending_count(docket) == 0


async def test_the_caller_gets_the_exception_the_task_raised(docket: Docket):
    docket.register(export)
    execution = await docket.add(export)()

    await run_worker(docket)

    with pytest.raises(Unprintable):
        await execution.get_result(timeout=timedelta(seconds=1))


async def test_retry_runs_the_task_a_second_time(docket: Docket):
    attempts.clear()
    docket.register(export_and_count)
    execution = await docket.add(export_and_count)()

    await run_worker(docket)

    await execution.sync()
    assert attempts == [1, 2]
    assert execution.state == ExecutionState.FAILED
    assert execution.error == "Unprintable: <exception str() failed>"
    assert await pending_count(docket) == 0


def test_an_exception_that_also_cannot_be_pickled_is_stored_as_text():
    stored = cloudpickle.loads(pickle_exception(UnprintableAndUnpicklable()))

    assert isinstance(stored, UnpicklableException)
    assert stored.exception_type == "UnprintableAndUnpicklable"
    assert stored.message == "<exception str() failed>"


async def export_a_surrogate() -> None:
    raise ValueError("bad byte \udcff from the filesystem")


async def test_a_message_with_a_lone_surrogate_fails_the_run(
    docket: Docket, caplog: pytest.LogCaptureFixture
):
    """os.fsdecode and surrogateescape put lone surrogates in ordinary text,
    and UTF-8 cannot encode them for Redis."""
    # pytest-xdist sends a test's captured log to the controller as UTF-8, so
    # the worker's traceback of this failure must stay out of it.
    caplog.set_level(logging.CRITICAL, logger="docket")
    ran: list[str] = []

    async def the_next_task() -> None:
        ran.append("next")

    docket.register(export_a_surrogate)
    execution = await docket.add(export_a_surrogate)()
    await docket.add(the_next_task)()

    await run_worker(docket)

    await execution.sync()
    assert execution.state == ExecutionState.FAILED
    assert execution.error == "ValueError: bad byte \\udcff from the filesystem"
    assert ran == ["next"]
    assert await pending_count(docket) == 0
