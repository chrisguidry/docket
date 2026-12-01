"""Tests for RateLimit admission control dependency."""

from __future__ import annotations

import asyncio
import time
from datetime import timedelta
from types import SimpleNamespace
from typing import Annotated, Self

import pytest
from docket import ConcurrencyLimit, Docket, Perpetual, Worker
from docket.dependencies import (
    AdmissionBlocked,
    Dependency,
    RateLimit,
    current_execution,
)
from docket.dependencies import _ratelimit as ratelimit_module  # pyright: ignore[reportPrivateUsage]


async def test_task_level_rate_limit_drops_excess(docket: Docket, worker: Worker):
    """Task-level rate limit drops excess executions within the window."""
    results: list[str] = []

    async def rated_task(
        rate: RateLimit = RateLimit(2, per=timedelta(seconds=5), drop=True),
    ):
        results.append("executed")

    await docket.add(rated_task)()
    await docket.add(rated_task)()
    await docket.add(rated_task)()

    await worker.run_until_finished()

    assert len(results) == 2


async def test_task_level_rate_limit_allows_after_window(
    docket: Docket, worker: Worker
):
    """Task-level rate limit allows execution after the window expires."""
    results: list[str] = []

    async def rated_task(
        rate: RateLimit = RateLimit(1, per=timedelta(milliseconds=50), drop=True),
    ):
        results.append("executed")

    await docket.add(rated_task)()
    await worker.run_until_finished()
    assert results == ["executed"]

    await asyncio.sleep(0.06)

    await docket.add(rated_task)()
    await worker.run_until_finished()
    assert results == ["executed", "executed"]


async def test_per_parameter_rate_limit_independent_scopes(
    docket: Docket, worker: Worker
):
    """Per-parameter rate limit scopes independently per value."""
    results: list[int] = []

    async def rated_task(
        customer_id: Annotated[int, RateLimit(1, per=timedelta(seconds=5), drop=True)],
    ):
        results.append(customer_id)

    await docket.add(rated_task)(customer_id=1)
    await docket.add(rated_task)(customer_id=1)
    await docket.add(rated_task)(customer_id=2)

    worker.concurrency = 10
    await worker.run_until_finished()

    assert sorted(results) == [1, 2]
    assert results.count(1) == 1


async def test_per_parameter_rate_limit_allows_different_positional_values(
    docket: Docket, worker: Worker
):
    """Per-parameter rate limit reads the value of a positional argument."""
    results: list[int] = []

    async def rated_task(
        customer_id: Annotated[int, RateLimit(1, per=timedelta(seconds=5), drop=True)],
    ):
        results.append(customer_id)

    await docket.add(rated_task)(1)
    await docket.add(rated_task)(2)

    await worker.run_until_finished()

    assert sorted(results) == [1, 2]


async def test_per_parameter_rate_limit_reads_default_value(
    docket: Docket, worker: Worker
):
    """Per-parameter rate limit reads the default value of an omitted argument."""
    results: list[int] = []

    async def rated_task(
        customer_id: Annotated[
            int, RateLimit(1, per=timedelta(seconds=5), drop=True)
        ] = 1,
    ):
        results.append(customer_id)

    await docket.add(rated_task)(1)
    await docket.add(rated_task)()

    await worker.run_until_finished()

    assert results == [1]


async def test_drop_true_drops_excess(docket: Docket, worker: Worker):
    """With drop=True, excess tasks are quietly dropped instead of rescheduled."""
    results: list[str] = []

    async def rated_task(
        rate: RateLimit = RateLimit(1, per=timedelta(seconds=5), drop=True),
    ):
        results.append("executed")

    await docket.add(rated_task)()
    await docket.add(rated_task)()
    await docket.add(rated_task)()

    await worker.run_until_finished()

    assert results == ["executed"]


async def test_drop_false_excess_eventually_executes(docket: Docket, worker: Worker):
    """With drop=False (default), excess tasks reschedule and eventually execute."""
    started: list[float] = []

    # The window must outlast the gap between the two claims on a slow runner,
    # or the second task is never blocked and this tests nothing.
    async def rated_task(
        rate: RateLimit = RateLimit(1, per=timedelta(seconds=1)),
    ):
        started.append(time.monotonic())

    await docket.add(rated_task)()
    await docket.add(rated_task)()

    await worker.run_until_finished()

    assert len(started) == 2
    assert started[1] - started[0] >= 0.5


async def test_multiple_rate_limits_on_different_parameters(
    docket: Docket, worker: Worker
):
    """Multiple RateLimit annotations on different parameters are independent."""
    results: list[tuple[int, str]] = []

    async def task(
        customer_id: Annotated[int, RateLimit(1, per=timedelta(seconds=5), drop=True)],
        region: Annotated[str, RateLimit(1, per=timedelta(seconds=5), drop=True)],
    ):
        results.append((customer_id, region))

    await docket.add(task)(customer_id=1, region="us")
    await worker.run_until_finished()

    await docket.add(task)(customer_id=1, region="eu")  # blocked by customer_id=1
    await docket.add(task)(customer_id=2, region="us")  # blocked by region="us"

    await worker.run_until_finished()

    assert results == [(1, "us")]


async def test_rate_limit_coexists_with_concurrency_limit(
    docket: Docket, worker: Worker
):
    """RateLimit + ConcurrencyLimit can coexist on the same task."""
    results: list[str] = []

    async def task(
        customer_id: Annotated[int, ConcurrencyLimit(1)],
        rate: RateLimit = RateLimit(10, per=timedelta(seconds=5)),
    ):
        results.append(f"executed_{customer_id}")

    await docket.add(task)(customer_id=1)
    await worker.run_until_finished()
    assert results == ["executed_1"]


async def test_rate_limit_key_cleaned_up_after_ttl(docket: Docket, worker: Worker):
    """Redis key is cleaned up after TTL expires."""

    async def rated_task(
        rate: RateLimit = RateLimit(10, per=timedelta(milliseconds=50)),
    ):
        pass

    await docket.add(rated_task)()
    await worker.run_until_finished()

    # Wait for TTL to expire (key TTL = window * 2)
    await asyncio.sleep(0.15)

    async with docket.redis() as redis:
        ratelimit_keys: list[str] = [
            key
            async for key in redis.scan_iter(  # type: ignore[union-attr]
                match=f"{docket.name}:ratelimit:*"
            )
        ]
        assert ratelimit_keys == []


async def test_rate_limit_slot_kept_on_task_failure(docket: Docket, worker: Worker):
    """A failed task still counts against the rate limit."""
    results: list[str] = []

    async def failing_task(
        rate: RateLimit = RateLimit(2, per=timedelta(seconds=5), drop=True),
    ):
        results.append("attempted")
        if len(results) == 1:
            raise RuntimeError("boom")

    await docket.add(failing_task)()
    await docket.add(failing_task)()
    await docket.add(failing_task)()

    await worker.run_until_finished()

    assert len(results) == 2


async def test_perpetual_task_counts_each_execution(docket: Docket, worker: Worker):
    """Perpetual re-executions each count against the rate limit."""
    results: list[str] = []

    async def perpetual_rated(
        perpetual: Perpetual = Perpetual(every=timedelta(milliseconds=10)),
        rate: RateLimit = RateLimit(2, per=timedelta(seconds=5), drop=True),
    ):
        results.append("executed")

    execution = await docket.add(perpetual_rated)()
    await worker.run_at_most({execution.key: 4})

    assert len(results) == 2


async def test_rate_limit_slot_freed_when_another_dep_blocks(
    docket: Docket, worker: Worker
):
    """RateLimit slot is freed if a later dependency blocks the task.

    RateLimit (default-param, resolved first) proceeds and records a slot,
    then ConcurrencyLimit (annotation, resolved second) blocks. Without
    __aexit__ cleanup the phantom slot stays in the sorted set.
    """
    results: list[str] = []

    async def blocker(
        customer_id: Annotated[int, ConcurrencyLimit(1)],
        rate: RateLimit = RateLimit(2, per=timedelta(seconds=5), drop=True),
    ):
        results.append(f"executed_{customer_id}")
        if len(results) == 1:
            await asyncio.sleep(0.3)

    # Task 1 grabs both the rate-limit slot and the concurrency slot.
    # Task 2 passes rate-limit (2/2) but is concurrency-blocked, then
    # rescheduled.  Without cleanup, the phantom slot means task 2's
    # retry hits 2/2 and gets dropped.
    await docket.add(blocker)(customer_id=1)
    await docket.add(blocker)(customer_id=1)

    worker.concurrency = 2
    await worker.run_until_finished()

    assert len(results) == 2


async def test_concurrent_rate_limit_refund_does_not_clobber_sibling(
    docket: Docket, worker: Worker
):
    """Concurrent executions sharing a default RateLimit refund their own slots."""
    both_entered = asyncio.Event()
    entered = 0

    class BlockingGate(Dependency["BlockingGate"]):
        async def __aenter__(self) -> Self:
            nonlocal entered
            entered += 1
            if entered == 2:
                both_entered.set()
            await both_entered.wait()
            raise AdmissionBlocked(
                current_execution.get(), reason="blocked", reschedule=False
            )

    async def gated_task(
        rate: RateLimit = RateLimit(2, per=timedelta(seconds=5), drop=True),
        gate: BlockingGate = BlockingGate(),
    ):
        pass  # pragma: no cover

    await docket.add(gated_task)()
    await docket.add(gated_task)()

    worker.concurrency = 2
    await worker.run_until_finished()

    async with docket.redis() as redis:
        members = await redis.zrange(f"{docket.name}:ratelimit:gated_task", 0, -1)
        assert members == []


async def test_two_admissions_of_one_key_in_one_millisecond_count_twice(
    docket: Docket, worker: Worker, monkeypatch: pytest.MonkeyPatch
):
    """Two runs of one key admitted in the same millisecond are two entries
    in the window, not one admission sent twice."""
    frozen = time.time()
    monkeypatch.setattr(ratelimit_module, "time", SimpleNamespace(time=lambda: frozen))
    runs: list[str] = []

    async def limited(
        rate: RateLimit = RateLimit(1, per=timedelta(seconds=60), drop=True),
    ):
        runs.append("ran")

    await docket.add(limited, key="k")()
    await worker.run_until_finished()
    await docket.add(limited, key="k")()
    await worker.run_until_finished()

    assert runs == ["ran"]
