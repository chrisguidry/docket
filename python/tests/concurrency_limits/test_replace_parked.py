"""Replacing a task that is parked on a concurrency limit runs the
replacement's arguments, not the arguments of the run it replaced."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone

import pytest

from docket import ConcurrencyLimit, Docket, Worker

from tests.concurrency_limits.waiters import wait_for_xlen

LimitedTask = Callable[..., Awaitable[None]]


@pytest.fixture
def ran() -> list[str]:
    return []


@pytest.fixture
def hold() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture
def started() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture
def limited(ran: list[str], hold: asyncio.Event, started: asyncio.Event) -> LimitedTask:
    async def limited(
        customer_id: int,
        value: str,
        concurrency: ConcurrencyLimit = ConcurrencyLimit(
            "customer_id", max_concurrent=1
        ),
    ):
        ran.append(value)
        if value == "holder":
            started.set()
            await hold.wait()

    return limited


@pytest.fixture
async def parked(
    docket: Docket, worker: Worker, limited: LimitedTask, started: asyncio.Event
) -> asyncio.Task[None]:
    """The holder runs and holds the only slot, and the key `parked` waits on
    the limit's waiter stream with the value "old".  Returns the worker's
    task."""
    await docket.add(limited)(customer_id=1, value="holder")
    worker_task = asyncio.create_task(worker.run_until_finished())
    await started.wait()
    await docket.add(limited, key="parked")(customer_id=1, value="old")
    await wait_for_xlen(docket, f"{docket.prefix}:concurrency:customer_id:1:waiters", 1)
    return worker_task


@pytest.mark.xfail(strict=True, reason="#654")
async def test_replacing_a_parked_task_with_a_later_time_runs_the_new_arguments(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    ran: list[str],
):
    soon = datetime.now(timezone.utc) + timedelta(milliseconds=500)
    await docket.replace(limited, soon, "parked")(customer_id=1, value="new")

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert ran == ["holder", "new"]


async def wait_for_second_park(
    docket: Docket, key: str, first_entry: bytes | None
) -> None:
    """Waits until the runs hash of `key` names a waiter entry other than
    `first_entry`, which happens when the replacement parks."""

    async def poll() -> None:
        while True:
            await asyncio.sleep(0.01)
            async with docket.redis() as redis:
                entry = await redis.hget(docket.runs_key(key), "waiter_entry_id")
            if entry not in (None, first_entry):  # pragma: no branch
                return

    await asyncio.wait_for(poll(), timeout=2.0)


@pytest.mark.xfail(strict=True, reason="#654")
async def test_replacing_a_parked_task_to_run_now_runs_the_new_arguments(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    ran: list[str],
):
    async with docket.redis() as redis:
        first_entry = await redis.hget(docket.runs_key("parked"), "waiter_entry_id")

    now = datetime.now(timezone.utc)
    await docket.replace(limited, now, "parked")(customer_id=1, value="new")
    await wait_for_second_park(docket, "parked", first_entry)

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert ran == ["holder", "new"]
