"""A second add() of a key the docket already holds is ignored, whether the
first run is queued, scheduled for later, parked behind a concurrency limit,
or running: it returns ALREADY_SCHEDULED, and the first run's arguments run."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone

import pytest

from docket import ConcurrencyLimit, Disposition, Docket, Worker

from tests.concurrency_limits.waiters import wait_for_xlen

LimitedTask = Callable[..., Awaitable[None]]


@pytest.fixture
def ran() -> list[str]:
    return []


@pytest.fixture
def started() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture
def hold() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture
def limited(ran: list[str], started: asyncio.Event, hold: asyncio.Event) -> LimitedTask:
    """A task limited to one run per customer.  A run with the value "holder"
    holds its slot until `hold` is set."""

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


async def test_an_add_of_a_queued_key_is_ignored(
    docket: Docket, worker: Worker, limited: LimitedTask, ran: list[str]
):
    await docket.add(limited, key="k")(customer_id=1, value="first")

    second = await docket.add(limited, key="k")(customer_id=1, value="second")
    await worker.run_until_finished()

    assert second.disposition is Disposition.ALREADY_SCHEDULED
    assert ran == ["first"]


async def test_an_add_of_a_key_scheduled_for_later_is_ignored(
    docket: Docket, worker: Worker, limited: LimitedTask, ran: list[str]
):
    soon = datetime.now(timezone.utc) + timedelta(milliseconds=100)
    await docket.add(limited, soon, key="k")(customer_id=1, value="first")

    second = await docket.add(limited, key="k")(customer_id=1, value="second")
    await worker.run_until_finished()

    assert second.disposition is Disposition.ALREADY_SCHEDULED
    assert ran == ["first"]


async def test_an_add_of_a_parked_key_is_ignored(
    docket: Docket,
    worker: Worker,
    limited: LimitedTask,
    ran: list[str],
    started: asyncio.Event,
    hold: asyncio.Event,
):
    await docket.add(limited, key="holder")(customer_id=1, value="holder")
    running = asyncio.create_task(worker.run_until_finished())
    await started.wait()
    await docket.add(limited, key="k")(customer_id=1, value="first")
    await wait_for_xlen(docket, f"{docket.prefix}:concurrency:customer_id:1:waiters", 1)

    second = await docket.add(limited, key="k")(customer_id=1, value="second")
    hold.set()
    await asyncio.wait_for(running, timeout=10)

    assert second.disposition is Disposition.ALREADY_SCHEDULED
    assert ran == ["holder", "first"]


async def test_an_add_of_a_running_key_is_ignored(
    docket: Docket,
    worker: Worker,
    limited: LimitedTask,
    ran: list[str],
    started: asyncio.Event,
    hold: asyncio.Event,
):
    await docket.add(limited, key="k")(customer_id=1, value="holder")
    running = asyncio.create_task(worker.run_until_finished())
    await started.wait()

    second = await docket.add(limited, key="k")(customer_id=1, value="second")
    hold.set()
    await asyncio.wait_for(running, timeout=10)

    assert second.disposition is Disposition.ALREADY_SCHEDULED
    assert ran == ["holder"]


async def test_an_add_of_a_key_parked_by_an_earlier_worker_is_ignored(
    docket: Docket,
    worker: Worker,
    limited: LimitedTask,
    ran: list[str],
    started: asyncio.Event,
    hold: asyncio.Event,
):
    """A worker from before parks wrote `known` back leaves a parked record
    without it."""
    await docket.add(limited, key="holder")(customer_id=1, value="holder")
    running = asyncio.create_task(worker.run_until_finished())
    await started.wait()
    await docket.add(limited, key="k")(customer_id=1, value="first")
    await wait_for_xlen(docket, f"{docket.prefix}:concurrency:customer_id:1:waiters", 1)
    async with docket.redis() as redis:
        await redis.hdel(docket.runs_key("k"), "known")

    second = await docket.add(limited, key="k")(customer_id=1, value="second")
    hold.set()
    await asyncio.wait_for(running, timeout=10)

    assert second.disposition is Disposition.ALREADY_SCHEDULED
    assert ran == ["holder", "first"]
