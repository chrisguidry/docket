"""Tests for the safeguard task that a parked concurrency-limit waiter schedules."""

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Awaitable, Callable

import pytest

from docket import ConcurrencyLimit, Docket, Execution, ExecutionState, Worker
from tests.conftest import wait_until

SAFEGUARD_PREFIX = "__safeguard__:"


async def test_waiter_woken_before_its_safeguard_exists_cancels_the_safeguard(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
):
    """A waiter that is woken before it schedules its safeguard cancels it.

    Parking a task and scheduling its safeguard are two round trips.  When the
    slot holder releases between them, the wake finds no safeguard to remove,
    so the parked task cancels the safeguard itself.  Without that, the
    safeguard would wait in the queue for the whole redelivery timeout, and
    run_until_finished would not return until it ran.

    Either task can take the slot first, so the test holds open the gap for
    whichever one parks.
    """
    slot_holder_may_finish = asyncio.Event()
    parked: list[str] = []
    finished: list[str] = []

    async def the_task(
        name: str, customer_id: Annotated[int, ConcurrencyLimit(1)]
    ) -> None:
        await slot_holder_may_finish.wait()
        finished.append(name)

    async def is_woken(task_key: str) -> bool:
        # A parked waiter's state is "scheduled", and the wake sets "queued".
        # The worker can claim and finish the woken task before this probe
        # runs, so any state past "scheduled" means the wake happened.
        async with docket.redis() as redis:
            state = await redis.hget(docket.runs_key(task_key), "state")
        return state is not None and state != b"scheduled"

    add = docket.add

    def add_after_the_wake(
        function: Callable[..., Awaitable[Any]],
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[..., Awaitable[Execution]]:
        schedule = add(function, when, key)

        async def scheduler(*args: Any, **kwargs: Any) -> Execution:
            if key is not None and key.startswith(SAFEGUARD_PREFIX):
                parked_key = key.removeprefix(SAFEGUARD_PREFIX)
                parked.append(parked_key)
                slot_holder_may_finish.set()
                await wait_until(
                    lambda: is_woken(parked_key), description="the waiter's wake"
                )
            return await schedule(*args, **kwargs)

        return scheduler

    monkeypatch.setattr(docket, "add", add_after_the_wake)

    await docket.add(the_task, key="first")("first", customer_id=1)
    await docket.add(the_task, key="second")("second", customer_id=1)

    async with Worker(docket, concurrency=2) as worker:
        await worker.run_until_finished()

    assert sorted(finished) == ["first", "second"]
    assert len(parked) == 1
    safeguard = await docket.get_execution(SAFEGUARD_PREFIX + parked[0])
    assert safeguard is not None
    assert safeguard.state == ExecutionState.CANCELLED


async def test_a_replacement_parked_behind_the_same_limit_keeps_its_safeguard(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
):
    """A replace can supersede a parked delivery before that delivery
    schedules its safeguard.  When the replacement comes due and parks behind
    the same limit, its safeguard add is refused as a duplicate of the
    superseded delivery's, so the superseded delivery keeps that safeguard,
    which runs after the redelivery timeout.

    The test replaces the key just before the superseded delivery's
    safeguard add, and holds any cancel of that safeguard until the
    replacement has parked and tried its own add.
    """
    safeguard_key = SAFEGUARD_PREFIX + "k"
    holder_may_finish = asyncio.Event()
    finished: list[str] = []
    safeguard_adds: list[str] = []

    async def the_task(
        name: str, customer_id: Annotated[int, ConcurrencyLimit(1)]
    ) -> None:
        await holder_may_finish.wait()
        finished.append(name)

    add = docket.add

    def add_after_a_replace(
        function: Callable[..., Awaitable[Any]],
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[..., Awaitable[Execution]]:
        schedule = add(function, when, key)

        async def scheduler(*args: Any, **kwargs: Any) -> Execution:
            if key == safeguard_key and not safeguard_adds:
                soon = datetime.now(timezone.utc) + timedelta(milliseconds=300)
                await docket.replace(the_task, soon, "k")("replacement", customer_id=1)
            execution = await schedule(*args, **kwargs)
            if key == safeguard_key:
                safeguard_adds.append(key)
            return execution

        return scheduler

    async def replacement_parked() -> bool:
        async with docket.redis() as redis:
            entry = await redis.hget(docket.runs_key("k"), "waiter_entry_id")
        return entry is not None and len(safeguard_adds) == 2

    cancel = docket.cancel

    # A cancel of the safeguard that ran after the replacement parked would
    # leave the replacement with none.  The worker keeps the safeguard of a
    # ``scheduled`` record, so this never runs; it holds any such cancel in
    # that order.
    async def cancel_after_the_replacement_parks(key: str) -> None:  # pragma: no cover
        if key == safeguard_key:
            await wait_until(replacement_parked, description="the replacement's park")
        await cancel(key)

    async def safeguard_ended() -> bool:
        safeguard = await docket.get_execution(safeguard_key)
        ended = (ExecutionState.CANCELLED, ExecutionState.COMPLETED)
        return safeguard is not None and safeguard.state in ended

    monkeypatch.setattr(docket, "add", add_after_a_replace)
    monkeypatch.setattr(docket, "cancel", cancel_after_the_replacement_parks)

    await docket.add(the_task, key="holder")("holder", customer_id=1)
    await docket.add(the_task, key="k")("original", customer_id=1)

    async with Worker(
        docket, concurrency=4, redelivery_timeout=timedelta(seconds=1)
    ) as worker:
        run = asyncio.create_task(worker.run_until_finished())
        await wait_until(replacement_parked, description="the replacement's park")
        await wait_until(safeguard_ended, description="the safeguard's end")
        safeguard = await docket.get_execution(safeguard_key)
        holder_may_finish.set()
        await asyncio.wait_for(run, timeout=10)

    assert safeguard is not None
    assert safeguard.state == ExecutionState.COMPLETED
    assert finished == ["holder", "replacement"]
