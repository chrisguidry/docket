"""A worker that receives a stream message it cannot decode keeps running.

A message written by another producer, or damaged in Redis, must not stop the
worker: the redelivery would stop every worker that receives it after.
"""

from __future__ import annotations

import asyncio
import logging
import pickle
from datetime import timedelta

import pytest

from docket import Docket, Perpetual, Retry, Worker
from docket.execution import Execution, ExecutionState


async def greet(name: str = "world") -> None:
    pass


async def replace_in_stream(docket: Docket, field: bytes, value: bytes) -> None:
    """Rewrite one field of the only message in the stream."""
    async with docket.redis() as redis:
        [(message_id, message)] = await redis.xrange(docket.stream_key)
        await redis.xdel(docket.stream_key, message_id)
        await redis.xadd(docket.stream_key, {**message, field: value})


@pytest.fixture
async def scheduled(docket: Docket) -> Execution:
    docket.register(greet)
    return await docket.add(greet, key="greeting")("you")


async def run_worker(docket: Docket) -> None:
    async with Worker(
        docket,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
    ) as worker:
        await worker.run_until_finished()


async def pending_count(docket: Docket) -> int:
    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    return pending["pending"]


async def stream_length(docket: Docket) -> int:
    async with docket.redis() as redis:
        return await redis.xlen(docket.stream_key)


@pytest.mark.parametrize("field", [b"args", b"kwargs"])
async def test_a_task_whose_arguments_cannot_be_unpickled_fails(
    docket: Docket, scheduled: Execution, field: bytes
):
    await replace_in_stream(docket, field, b'["a"]')

    await run_worker(docket)

    await scheduled.sync()
    assert scheduled.state == ExecutionState.FAILED
    assert scheduled.error == "UnpicklingError: invalid load key, '['."
    assert await pending_count(docket) == 0
    assert await stream_length(docket) == 0


async def test_a_task_whose_arguments_cannot_be_unpickled_is_logged(
    docket: Docket, scheduled: Execution, caplog: pytest.LogCaptureFixture
):
    await replace_in_stream(docket, b"args", b'["a"]')

    with caplog.at_level(logging.ERROR):
        await run_worker(docket)

    assert "greet(){greeting}" in caplog.text
    assert "UnpicklingError: invalid load key, '['." in caplog.text


def unpickling_failures(caplog: pytest.LogCaptureFixture) -> int:
    """How many logged failures carry an unpickling error."""
    return sum(
        1
        for record in caplog.records
        if record.exc_info and isinstance(record.exc_info[1], pickle.UnpicklingError)
    )


async def retried(name: str, retry: Retry = Retry(attempts=3)) -> None:
    pass  # pragma: no cover


async def test_a_task_whose_arguments_cannot_be_unpickled_is_retried(
    docket: Docket, caplog: pytest.LogCaptureFixture
):
    docket.register(retried)
    execution = await docket.add(retried, key="retried")("you")
    await replace_in_stream(docket, b"args", b'["a"]')

    with caplog.at_level(logging.ERROR):
        await run_worker(docket)

    await execution.sync()
    assert execution.state == ExecutionState.FAILED
    assert unpickling_failures(caplog) == 3


async def perpetual(
    name: str, perpetual: Perpetual = Perpetual(every=timedelta(milliseconds=10))
) -> None:
    pass  # pragma: no cover


async def test_a_perpetual_task_whose_arguments_cannot_be_unpickled_runs_again(
    docket: Docket, worker: Worker, caplog: pytest.LogCaptureFixture
):
    docket.register(perpetual)
    await docket.add(perpetual, key="perpetual")("you")
    await replace_in_stream(docket, b"args", b'["a"]')

    with caplog.at_level(logging.ERROR):
        await asyncio.wait_for(worker.run_at_most({"perpetual": 3}), timeout=10)

    assert unpickling_failures(caplog) == 3


async def test_a_trace_context_that_is_not_text_is_ignored(
    docket: Docket, scheduled: Execution
):
    await replace_in_stream(docket, b"traceparent", b"\xff")

    await run_worker(docket)

    await scheduled.sync()
    assert scheduled.state == ExecutionState.COMPLETED


async def test_a_function_name_that_is_not_text_goes_to_the_fallback(
    docket: Docket, scheduled: Execution, caplog: pytest.LogCaptureFixture
):
    await replace_in_stream(docket, b"function", b"gr\xffet")

    with caplog.at_level(logging.WARNING):
        await run_worker(docket)

    await scheduled.sync()
    assert scheduled.state == ExecutionState.COMPLETED
    assert "Unknown task 'gr�et' received - dropping" in caplog.text


@pytest.mark.parametrize(
    "field, value",
    [
        (b"key", b"\xff"),
        (b"when", b"yesterday"),
        (b"attempt", b"first"),
        (b"generation", b"latest"),
    ],
)
async def test_a_message_whose_run_cannot_be_read_is_dropped(
    docket: Docket,
    scheduled: Execution,
    caplog: pytest.LogCaptureFixture,
    field: bytes,
    value: bytes,
):
    await replace_in_stream(docket, field, value)

    with caplog.at_level(logging.ERROR):
        await run_worker(docket)

    assert "which the worker cannot read" in caplog.text
    assert await pending_count(docket) == 0
    assert await stream_length(docket) == 0
