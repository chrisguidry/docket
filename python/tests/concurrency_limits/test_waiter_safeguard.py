"""Tests for the safeguard task that a parked concurrency-limit waiter schedules."""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta
from typing import Annotated
from unittest.mock import Mock, call

import cloudpickle
import pytest
from opentelemetry.metrics import Counter

from docket import ConcurrencyLimit, Docket, Worker
from docket.dependencies._concurrency import _safeguard_wake
from tests.conftest import wait_until

SAFEGUARD_PREFIX = "__safeguard__:"


@asynccontextmanager
async def running_until_finished(
    worker: Worker, slot_holder_may_finish: asyncio.Event
) -> AsyncGenerator[None, None]:
    """Run the worker, and let the slot holder finish when the block ends.  A
    block that fails releases it too, because closing a worker waits for its
    running tasks, and the test would time out instead of showing its error."""
    run = asyncio.create_task(worker.run_until_finished())
    try:
        yield
    finally:
        slot_holder_may_finish.set()
        await asyncio.wait_for(run, timeout=10)


async def test_a_waiter_woken_by_a_release_takes_its_safeguard_out_of_the_queue(
    docket: Docket,
):
    """The park schedules the safeguard in the same script, so a release
    that wakes the waiter always finds the safeguard and removes it.  Left in
    the queue, the safeguard would keep run_until_finished from returning
    until the redelivery timeout passed."""
    slot_holder_may_finish = asyncio.Event()
    finished: list[str] = []

    async def the_task(
        name: str, customer_id: Annotated[int, ConcurrencyLimit(1)]
    ) -> None:
        await slot_holder_may_finish.wait()
        finished.append(name)

    async def a_safeguard_is_scheduled() -> bool:
        async with docket.redis() as redis:
            queued = await redis.zrange(docket.queue_key, 0, -1)
        return any(key.startswith(SAFEGUARD_PREFIX.encode()) for key in queued)

    await docket.add(the_task, key="first")("first", customer_id=1)
    await docket.add(the_task, key="second")("second", customer_id=1)

    async with (
        Worker(
            docket, concurrency=2, redelivery_timeout=timedelta(seconds=30)
        ) as worker,
        running_until_finished(worker, slot_holder_may_finish),
    ):
        await wait_until(a_safeguard_is_scheduled, description="the waiter's park")

    assert sorted(finished) == ["first", "second"]
    async with docket.redis() as redis:
        assert await redis.zrange(docket.queue_key, 0, -1) == []
    for key in ("first", "second"):
        assert await docket.get_execution(SAFEGUARD_PREFIX + key) is None


async def test_a_park_counts_its_safeguard_as_added_and_scheduled(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
):
    """The park script schedules the safeguard, and the caller counts it as
    an add of the safeguard always counted."""
    added = Mock(spec=Counter.add)
    scheduled = Mock(spec=Counter.add)
    monkeypatch.setattr("docket.instrumentation.TASKS_ADDED.add", added)
    monkeypatch.setattr("docket.instrumentation.TASKS_SCHEDULED.add", scheduled)
    slot_holder_may_finish = asyncio.Event()

    async def the_task(customer_id: Annotated[int, ConcurrencyLimit(1)]) -> None:
        await slot_holder_may_finish.wait()

    async def a_safeguard_is_counted() -> bool:
        return added.call_count == 3

    await docket.add(the_task, key="first")(customer_id=1)
    await docket.add(the_task, key="second")(customer_id=1)

    async with Worker(docket, concurrency=2) as worker:
        async with running_until_finished(worker, slot_holder_may_finish):
            await wait_until(a_safeguard_is_counted, description="the waiter's park")

    labels = {"docket.name": docket.name, "docket.task": "_safeguard_wake"}
    assert added.call_args_list[2] == call(1, labels)
    assert scheduled.call_args_list[2] == call(1, labels)


async def test_the_safeguard_a_park_writes_matches_an_add_of_it(docket: Docket):
    """A worker on an earlier release runs, replaces, and removes the
    safeguard that a park writes, so the park writes the same parked hash and
    record that an add of the safeguard writes."""
    slot_is_held = asyncio.Event()
    slot_holder_may_finish = asyncio.Event()

    async def the_task(customer_id: Annotated[int, ConcurrencyLimit(1)]) -> None:
        slot_is_held.set()
        await slot_holder_may_finish.wait()

    async def a_safeguard_is_scheduled() -> bool:
        async with docket.redis() as redis:
            return await redis.zcard(docket.queue_key) == 1

    async def safeguard_hashes() -> tuple[dict[bytes, bytes], dict[bytes, bytes]]:
        async with docket.redis() as redis:
            parked = await redis.hgetall(docket.parked_task_key(SAFEGUARD_PREFIX + "b"))
            record = await redis.hgetall(docket.runs_key(SAFEGUARD_PREFIX + "b"))
            await redis.delete(
                docket.parked_task_key(SAFEGUARD_PREFIX + "b"),
                docket.runs_key(SAFEGUARD_PREFIX + "b"),
            )
            await redis.zrem(docket.queue_key, SAFEGUARD_PREFIX + "b")
        return parked, record

    await docket.add(the_task, key="a")(customer_id=1)

    async with (
        Worker(
            docket, concurrency=2, redelivery_timeout=timedelta(seconds=30)
        ) as worker,
        running_until_finished(worker, slot_holder_may_finish),
    ):
        # A worker starts tasks concurrently, so "b" is sure to park only
        # when it is added after "a" has the slot.
        await asyncio.wait_for(slot_is_held.wait(), timeout=10)
        await docket.add(the_task, key="b")(customer_id=1)
        await wait_until(a_safeguard_is_scheduled, description="the waiter's park")
        parked, record = await safeguard_hashes()
        await docket.add(
            _safeguard_wake,
            when=datetime.fromisoformat(parked[b"when"].decode()),
            key=SAFEGUARD_PREFIX + "b",
        )(**cloudpickle.loads(parked[b"kwargs"]))
        added_parked, added_record = await safeguard_hashes()

    # The trace context is whichever span is current when each one is
    # written: the parked task's run for the park, and none for this add.
    for message in (parked, added_parked):
        message.pop(b"traceparent", None)
        message.pop(b"tracestate", None)
    assert parked == added_parked
    assert record == added_record
