"""Admission checks that Redis runs twice.

A client sends a command again after its connection drops before the reply,
even when Redis already ran it.  Each test sends one admission command twice
with identical arguments and returns the second reply, as such a client does.
"""

from __future__ import annotations

import asyncio
import importlib
import time
from datetime import timedelta
from typing import Any, Awaitable, Callable

import pytest

from docket import ConcurrencyLimit, Docket, Worker
from docket.dependencies import Cooldown, RateLimit


def twice(
    send: Callable[..., Awaitable[Any]],
) -> Callable[..., Awaitable[Any]]:
    async def send_twice(*args: Any, **kwargs: Any) -> Any:
        await send(*args, **kwargs)
        return await send(*args, **kwargs)

    return send_twice


def repeat(monkeypatch: pytest.MonkeyPatch, script: str) -> None:
    """Sends each run of the script at the dotted path `script` twice."""
    module_name, name = script.rsplit(".", 1)
    module = importlib.import_module(module_name)
    monkeypatch.setattr(module, name, twice(getattr(module, name)))


async def test_a_repeated_cooldown_admits_the_task_and_still_drops_the_next(
    docket: Docket, worker: Worker, monkeypatch: pytest.MonkeyPatch
):
    repeat(monkeypatch, "docket.dependencies._cooldown._cooldown")
    runs: list[str] = []

    async def cooled(cooldown: Cooldown = Cooldown(timedelta(seconds=60))):
        runs.append("ran")

    await docket.add(cooled)()
    await worker.run_until_finished()
    await docket.add(cooled)()
    await worker.run_until_finished()

    assert runs == ["ran"]


async def test_a_repeated_rate_limit_admits_the_task_and_still_holds(
    docket: Docket, worker: Worker, monkeypatch: pytest.MonkeyPatch
):
    repeat(monkeypatch, "docket.dependencies._ratelimit._ratelimit")
    runs: list[str] = []

    async def limited(
        rate: RateLimit = RateLimit(1, per=timedelta(seconds=60), drop=True),
    ):
        runs.append("ran")

    await docket.add(limited)()
    await worker.run_until_finished()
    await docket.add(limited)()
    await worker.run_until_finished()

    assert runs == ["ran"]


async def held_slots(docket: Docket, function: str) -> int:
    async with docket.redis() as redis:
        return await redis.zcard(f"{docket.prefix}:concurrency:{function}")


async def waiting(docket: Docket, function: str) -> int:
    async with docket.redis() as redis:
        return await redis.xlen(f"{docket.prefix}:concurrency:{function}:waiters")


async def test_a_repeated_concurrency_check_runs_the_task_at_once(
    docket: Docket, worker: Worker, monkeypatch: pytest.MonkeyPatch
):
    """The repeat finds the slot its first run took, and admits the task
    instead of parking it until that slot goes stale."""
    repeat(monkeypatch, "docket.dependencies._concurrency._acquire_or_park")
    runs: list[str] = []

    async def limited(limit: ConcurrencyLimit = ConcurrencyLimit(1)):
        runs.append("ran")

    await docket.add(limited)()
    await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert runs == ["ran"]
    assert await held_slots(docket, "limited") == 0


@pytest.fixture
async def freed_between_sends(docket: Docket, monkeypatch: pytest.MonkeyPatch):
    """Another task holds the limit's only slot.  The first send of the
    first admission script parks the task, the holder then releases its slot,
    which wakes the parked task, and the same script runs again."""
    concurrency = importlib.import_module("docket.dependencies._concurrency")
    acquire_or_park = getattr(concurrency, "_acquire_or_park")
    release_and_wake = getattr(concurrency, "_release_and_wake")
    slots = f"{docket.prefix}:concurrency:limited"
    async with docket.redis() as redis:
        await redis.zadd(slots, {"holder": time.time()})

    async def send_twice(redis: Any, **kwargs: Any) -> Any:
        monkeypatch.setattr(concurrency, "_acquire_or_park", acquire_or_park)
        await acquire_or_park(redis, **kwargs)
        await release_and_wake(
            redis,
            slots_key=slots,
            waiters_stream=kwargs["waiters_stream"],
            stream_key=docket.stream_key,
            queue_key=docket.queue_key,
            waiter_index=docket.waiter_index_key,
            parked_total=docket.parked_total_key,
            task_key="holder",
            max_concurrent=1,
            stale_threshold=0,
            runs_prefix=f"{docket.prefix}:runs:",
            state_prefix=f"{docket.prefix}:state:",
            parked_prefix=f"{docket.prefix}:",
        )
        return await acquire_or_park(redis, **kwargs)

    monkeypatch.setattr(concurrency, "_acquire_or_park", send_twice)


async def test_a_repeated_park_runs_the_task_once_after_its_wake(
    docket: Docket, worker: Worker, freed_between_sends: None
):
    """The first send parked the task, so the repeat must not take the slot
    that freed: the woken task runs instead, once."""
    runs: list[str] = []

    async def limited(limit: ConcurrencyLimit = ConcurrencyLimit(1)):
        runs.append("ran")

    await docket.add(limited)()
    await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert runs == ["ran"]
    assert await held_slots(docket, "limited") == 0
    assert await waiting(docket, "limited") == 0
