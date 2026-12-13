"""A cancel reaches a key's newer run after the run before it exits.

A worker can hold two runs of one key at once: a replacement starts while the
run it replaced is still finishing.  The older run's exit must leave the newer
run's cancellation handle in place.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import AsyncExitStack
from datetime import datetime, timedelta

import pytest

from docket import Docket, Execution, Perpetual, Worker
from docket.dependencies import TaskOutcome


@pytest.fixture
async def two_slot_worker(docket: Docket) -> AsyncGenerator[Worker, None]:
    """With both slots held by the two runs, a third task can start only
    after the worker has processed the older run's exit."""
    async with Worker(
        docket,
        concurrency=2,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
    ) as worker:
        yield worker


@pytest.fixture
def the_test_is_over() -> asyncio.Event:
    """Closing a worker waits for its running tasks, so a run that the cancel
    never reaches waits on this, and a failing test ends instead of hanging."""
    return asyncio.Event()


@pytest.fixture
async def running(
    two_slot_worker: Worker, the_test_is_over: asyncio.Event
) -> AsyncGenerator[None, None]:
    run = asyncio.create_task(two_slot_worker.run_forever())
    yield
    the_test_is_over.set()
    run.cancel()
    await asyncio.gather(run, return_exceptions=True)


async def test_a_cancel_reaches_a_replacement_after_the_replaced_run_exits(
    docket: Docket,
    running: None,
    the_test_is_over: asyncio.Event,
    now: Callable[[], datetime],
):
    first_started = asyncio.Event()
    first_may_finish = asyncio.Event()
    second_started = asyncio.Event()
    second_cancelled = asyncio.Event()
    third_started = asyncio.Event()

    async def first() -> None:
        first_started.set()
        await first_may_finish.wait()

    async def second() -> None:
        second_started.set()
        try:
            await the_test_is_over.wait()
        except asyncio.CancelledError:
            second_cancelled.set()
            raise

    async def third() -> None:
        third_started.set()

    await docket.add(first, key="the-key")()
    await asyncio.wait_for(first_started.wait(), timeout=5)
    await docket.replace(second, now(), key="the-key")()
    await asyncio.wait_for(second_started.wait(), timeout=5)

    await docket.add(third)()
    first_may_finish.set()
    await asyncio.wait_for(third_started.wait(), timeout=5)

    await docket.cancel("the-key")
    await asyncio.wait_for(second_cancelled.wait(), timeout=5)


async def test_a_cancel_reaches_a_perpetual_run_after_the_run_before_it_exits(
    docket: Docket,
    running: None,
    the_test_is_over: asyncio.Event,
    monkeypatch: pytest.MonkeyPatch,
):
    second_started = asyncio.Event()
    second_cancelled = asyncio.Event()
    third_started = asyncio.Event()

    async def first_run() -> None:
        pass

    async def second_run() -> None:
        second_started.set()
        try:
            await the_test_is_over.wait()
        except asyncio.CancelledError:
            second_cancelled.set()
            raise

    runs = iter([first_run, second_run])

    async def periodic(perpetual: Perpetual = Perpetual()) -> None:
        await next(runs)()

    async def third() -> None:
        third_started.set()

    schedule_the_next_run = Perpetual.on_complete

    async def stay_running_until_the_next_run_starts(
        perpetual: Perpetual, execution: Execution, outcome: TaskOutcome
    ) -> bool:
        handled = await schedule_the_next_run(perpetual, execution, outcome)
        await asyncio.wait_for(second_started.wait(), timeout=5)
        return handled

    # A perpetual run schedules the next one before it exits, so the next run
    # can start while this one is still in its slot.  Holding the first run
    # there until the second starts makes that overlap certain.
    monkeypatch.setattr(
        Perpetual, "on_complete", stay_running_until_the_next_run_starts
    )

    await docket.add(periodic, key="the-key")()
    await asyncio.wait_for(second_started.wait(), timeout=5)

    await docket.add(third)()
    await asyncio.wait_for(third_started.wait(), timeout=5)

    await docket.cancel("the-key")
    await asyncio.wait_for(second_cancelled.wait(), timeout=5)


@pytest.fixture(params=[(2,), (1, 1)], ids=["same-worker", "different-workers"])
async def workers(
    docket: Docket, request: pytest.FixtureRequest, the_test_is_over: asyncio.Event
) -> AsyncGenerator[None, None]:
    async with AsyncExitStack() as stack:
        runs: list[asyncio.Task[None]] = []
        for index, slots in enumerate(request.param):
            worker = await stack.enter_async_context(
                Worker(docket, name=f"worker-{index}", concurrency=slots)
            )
            runs.append(asyncio.create_task(worker.run_forever()))
        yield
        the_test_is_over.set()
        for run in runs:
            run.cancel()
        await asyncio.gather(*runs, return_exceptions=True)


async def test_a_cancel_reaches_both_running_copies_of_a_key(
    docket: Docket,
    workers: None,
    the_test_is_over: asyncio.Event,
    now: Callable[[], datetime],
):
    started = [asyncio.Event(), asyncio.Event()]
    stopped = [asyncio.Event(), asyncio.Event()]

    async def hold(run: int) -> None:
        started[run].set()
        try:
            await the_test_is_over.wait()
        except asyncio.CancelledError:
            stopped[run].set()
            raise

    await docket.add(hold, key="both")(0)
    await asyncio.wait_for(started[0].wait(), timeout=5)
    await docket.replace(hold, now(), key="both")(1)
    await asyncio.wait_for(started[1].wait(), timeout=5)
    await docket.cancel("both")

    await asyncio.wait_for(stopped[1].wait(), timeout=5)
    await asyncio.wait_for(stopped[0].wait(), timeout=5)
