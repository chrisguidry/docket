"""Tests for Debounce dependency (true debounce: settle then fire)."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from typing import Annotated

import pytest

from docket import ConcurrencyLimit, Docket, Worker
from docket.dependencies import Debounce
from docket.dependencies._debounce import _debounce, _ttl_ms
from tests.conftest import wait_until


async def test_single_submission_fires_after_settle(docket: Docket, worker: Worker):
    """A single submission fires after the settle window, not immediately."""
    results: list[str] = []

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=50)),
    ):
        results.append("executed")

    await docket.add(debounced_task)()

    # The winner gets rescheduled; run_until_finished processes it
    await worker.run_until_finished()
    assert results == ["executed"]


async def test_rapid_submissions_only_one_execution(docket: Docket, worker: Worker):
    """Rapid submissions result in only one execution after settling."""
    results: list[str] = []

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=100)),
    ):
        results.append("executed")

    await docket.add(debounced_task)()
    await docket.add(debounced_task)()
    await docket.add(debounced_task)()

    await worker.run_until_finished()
    assert results == ["executed"]


async def test_per_parameter_debounce_independent_windows(
    docket: Docket, worker: Worker
):
    """Per-parameter debounce has independent settle windows per value."""
    results: list[int] = []

    async def debounced_task(
        customer_id: Annotated[int, Debounce(timedelta(milliseconds=50))],
    ):
        results.append(customer_id)

    await docket.add(debounced_task)(customer_id=1)
    await docket.add(debounced_task)(customer_id=2)
    await docket.add(debounced_task)(customer_id=1)

    await worker.run_until_finished()

    assert sorted(results) == [1, 2]
    assert results.count(1) == 1


async def test_per_parameter_debounce_allows_different_positional_values(
    docket: Docket, worker: Worker
):
    """Per-parameter debounce reads the value of a positional argument."""
    results: list[int] = []

    async def debounced_task(
        customer_id: Annotated[int, Debounce(timedelta(milliseconds=50))],
    ):
        results.append(customer_id)

    await docket.add(debounced_task)(1)
    await docket.add(debounced_task)(2)

    await worker.run_until_finished()

    assert sorted(results) == [1, 2]


async def test_per_parameter_debounce_reads_default_value(
    docket: Docket, worker: Worker
):
    """Per-parameter debounce reads the default value of an omitted argument."""
    results: list[int] = []

    async def debounced_task(
        customer_id: Annotated[int, Debounce(timedelta(milliseconds=50))] = 1,
    ):
        results.append(customer_id)

    await docket.add(debounced_task)(1)
    await docket.add(debounced_task)()

    await worker.run_until_finished()

    assert results == [1]


async def test_multiple_debounces_rejected(docket: Docket):
    """Only one Debounce is allowed per task."""
    with pytest.raises(ValueError, match="Only one Debounce"):

        async def task(
            a: Annotated[int, Debounce(timedelta(seconds=1))],
            b: Annotated[str, Debounce(timedelta(seconds=2))],
        ): ...  # pragma: no cover

        await docket.add(task)(a=1, b="x")


async def test_debounce_coexists_with_concurrency_limit(docket: Docket, worker: Worker):
    """Debounce + ConcurrencyLimit can coexist on the same task."""
    results: list[str] = []

    async def task(
        customer_id: Annotated[int, ConcurrencyLimit(1)],
        debounce: Debounce = Debounce(timedelta(milliseconds=50)),
    ):
        results.append(f"executed_{customer_id}")

    await docket.add(task)(customer_id=1)
    await worker.run_until_finished()
    assert results == ["executed_1"]


async def test_debounce_keys_cleaned_up_after_execution(docket: Docket, worker: Worker):
    """Winner and last_seen keys are cleaned up after the task proceeds."""

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=50)),
    ):
        pass

    await docket.add(debounced_task)()
    await worker.run_until_finished()

    # Wait for any residual TTLs
    await asyncio.sleep(0.1)

    async with docket.redis() as redis:
        debounce_keys: list[bytes] = [
            key async for key in redis.scan_iter(match=f"{docket.name}:debounce:*")
        ]
        assert debounce_keys == []


async def test_a_short_settle_fires_on_a_worker_with_default_intervals(
    docket: Docket,
):
    """The worker moves due tasks every 250 ms by default, so a winner that
    waits 25 ms comes back up to 250 ms later, after ten settles have passed.
    Its keys have to last until it does."""
    results: list[str] = []

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=25)),
    ):
        results.append("executed")

    await docket.add(debounced_task)()

    async with Worker(docket) as worker:
        await asyncio.wait_for(worker.run_until_finished(), timeout=6)

    assert results == ["executed"]


async def test_a_burst_runs_once_as_its_first_call(docket: Docket):
    """The first call becomes the winner, and the calls after it are dropped.

    The worker runs one task at a time, so it admits the calls in the order
    they were added.  With more, the three admissions race, and whichever
    reaches Redis first wins.
    """
    ran: list[int] = []

    async def debounced_task(
        n: int, debounce: Debounce = Debounce(timedelta(milliseconds=50))
    ):
        ran.append(n)

    for n in (1, 2, 3):
        await docket.add(debounced_task)(n)

    async with Worker(
        docket,
        concurrency=1,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
    ) as worker:
        await worker.run_until_finished()

    assert ran == [1]


async def rescheduled(docket: Docket, key: str) -> None:
    """Waits until the debounce has put the call under ``key`` back on the
    queue to wait out its settle."""

    async def on_the_queue() -> bool:
        async with docket.redis() as redis:
            return await redis.zscore(docket.queue_key, key) is not None

    await wait_until(on_the_queue, description=f"{key} to be rescheduled")


async def test_a_call_after_a_cancelled_winner_and_a_quiet_spell_runs(
    docket: Docket, worker: Worker
):
    """A cancelled winner never comes back.  After ten settles with no call,
    the next call takes the scope over and runs after its own settle."""
    results: list[str] = []

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=200)),
    ):
        results.append("executed")

    await docket.add(debounced_task, key="cancelled-winner")()
    running = asyncio.create_task(worker.run_until_finished())
    await rescheduled(docket, "cancelled-winner")
    await docket.cancel("cancelled-winner")
    await running

    await asyncio.sleep(3)
    await docket.add(debounced_task, key="later-call")()
    await worker.run_until_finished()

    assert results == ["executed"]


async def test_a_burst_after_a_cancelled_winner_reuses_its_key_and_runs_once(
    docket: Docket, worker: Worker
):
    """Once a cancelled winner's keys expire, a call under its key is a new
    call: it waits out a settle, and the call after it in the same burst is
    dropped."""
    results: list[str] = []

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=200)),
    ):
        results.append("executed")

    await docket.add(debounced_task, key="customer-1")()
    running = asyncio.create_task(worker.run_until_finished())
    await rescheduled(docket, "customer-1")
    await docket.cancel("customer-1")
    await running

    await asyncio.sleep(3)
    await docket.add(debounced_task, key="customer-1")()
    await docket.add(debounced_task, key="customer-1-again")()
    await worker.run_until_finished()

    assert results == ["executed"]


async def test_a_lone_call_after_a_winner_cancelled_twice_runs(
    docket: Docket, worker: Worker
):
    """customer-1 is cancelled, added again after a quiet spell, and cancelled
    again.  A lone call ten settles later runs, as after any cancelled winner."""
    results: list[str] = []

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=200)),
    ):
        results.append("executed")

    for _ in range(2):
        await docket.add(debounced_task, key="customer-1")()
        running = asyncio.create_task(worker.run_until_finished())
        await rescheduled(docket, "customer-1")
        await docket.cancel("customer-1")
        await running
        await asyncio.sleep(3)

    await docket.add(debounced_task, key="later-call")()
    await worker.run_until_finished()

    assert results == ["executed"]


async def test_a_lone_call_after_a_cancelled_winner_runs_on_a_slow_scheduler(
    docket: Docket,
):
    """With 1 s scheduler passes, ten 200 ms settles still cover the winner's
    trip, so the keys last 2 s and a lone call 3 s after the cancel runs."""
    results: list[str] = []

    async def debounced_task(
        debounce: Debounce = Debounce(timedelta(milliseconds=200)),
    ):
        results.append("executed")

    async with Worker(docket, scheduling_resolution=timedelta(seconds=1)) as worker:
        await docket.add(debounced_task, key="cancelled")()
        running = asyncio.create_task(worker.run_until_finished())
        await rescheduled(docket, "cancelled")
        await docket.cancel("cancelled")
        await running

        await asyncio.sleep(3)
        await docket.add(debounced_task, key="lone-call")()
        await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert results == ["executed"]


async def test_a_call_reusing_a_winners_key_after_its_keys_expire_waits_its_settle(
    docket: Docket,
):
    """Once the keys expire, the scope remembers nothing, so a call under the
    old winner's key is a new call and waits out its settle."""
    async with docket.redis() as redis:

        async def call() -> list[int]:
            return await _debounce(
                redis,
                winner_key=f"{docket.name}:debounce:reused:{{reused}}:winner",
                seen_key=f"{docket.name}:debounce:reused:{{reused}}:last_seen",
                execution_key="customer-1",
                settle_ms=10,
                now_ms=int(time.time() * 1000),
                ttl_ms=100,
            )

        await call()
        await asyncio.sleep(0.3)
        reused = await call()

    assert reused == [2, 10]


@pytest.mark.parametrize(
    "settle_ms, resolution, ttl_ms",
    [
        (25, timedelta(milliseconds=250), 1025),
        (27, timedelta(milliseconds=250), 1027),
        (28, timedelta(milliseconds=250), 280),
        (200, timedelta(milliseconds=250), 2000),
        (5000, timedelta(milliseconds=250), 50000),
        (111, timedelta(seconds=1), 4111),
        (112, timedelta(seconds=1), 1120),
        (200, timedelta(seconds=1), 2000),
    ],
)
def test_the_keys_last_ten_settles_unless_that_is_shorter_than_a_pass(
    settle_ms: int, resolution: timedelta, ttl_ms: int
):
    """Nine settles reach a 250 ms pass from 28 ms up, and a 1 s pass from
    112 ms up."""
    assert _ttl_ms(settle_ms, resolution) == ttl_ms
