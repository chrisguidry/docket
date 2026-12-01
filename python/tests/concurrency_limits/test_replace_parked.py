"""Replacing a task that is parked on a concurrency limit runs the
replacement's arguments, not the arguments of the run it replaced, and a
waiter entry that no longer belongs to its key's current run never runs."""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone

import pytest

from docket import ConcurrencyLimit, Docket, Worker

from tests._key_leak_checker import KeyCountChecker
from tests.concurrency_limits.waiters import wait_for_xlen

LimitedTask = Callable[..., Awaitable[None]]


@pytest.fixture
def ran() -> list[str]:
    return []


@pytest.fixture
def gates() -> dict[str, asyncio.Event]:
    """The values whose runs hold their slot until their event is set."""
    return {"holder": asyncio.Event(), "other": asyncio.Event()}


@pytest.fixture
def hold(gates: dict[str, asyncio.Event]) -> asyncio.Event:
    return gates["holder"]


@pytest.fixture
def started() -> asyncio.Event:
    return asyncio.Event()


@pytest.fixture
def limited(
    ran: list[str], gates: dict[str, asyncio.Event], started: asyncio.Event
) -> LimitedTask:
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
        if value in gates:
            await gates[value].wait()

    return limited


@pytest.fixture
def waiters(docket: Docket) -> str:
    return f"{docket.prefix}:concurrency:customer_id:1:waiters"


@pytest.fixture
async def parked(
    docket: Docket,
    worker: Worker,
    limited: LimitedTask,
    started: asyncio.Event,
    waiters: str,
) -> asyncio.Task[None]:
    """The holder runs and holds the only slot, and the key `parked` waits on
    the limit's waiter stream with the value "old".  Returns the worker's
    task."""
    await docket.add(limited, key="holder")(customer_id=1, value="holder")
    worker_task = asyncio.create_task(worker.run_until_finished())
    await started.wait()
    await docket.add(limited, key="parked")(customer_id=1, value="old")
    await wait_for_xlen(docket, waiters, 1)
    return worker_task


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


async def progress_exists(docket: Docket, key: str) -> bool:
    async with docket.redis() as redis:
        return bool(await redis.exists(f"{docket.prefix}:progress:{key}"))


async def test_replacing_a_parked_task_removes_its_progress(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
):
    soon = datetime.now(timezone.utc) + timedelta(milliseconds=500)
    await docket.replace(limited, soon, "parked")(customer_id=1, value="new")
    exists = await progress_exists(docket, "parked")

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert not exists


async def leave_the_record_alone(docket: Docket, key: str) -> None:
    pass


async def name_an_old_waiter_entry(docket: Docket, key: str) -> None:
    """Leaves `key`'s record naming a waiter entry the way a producer that
    does not remove waiter entries does when it replaces a parked run."""
    async with docket.redis() as redis:
        await redis.hset(
            docket.runs_key(key),
            mapping={
                "waiter_stream": f"{docket.prefix}:concurrency:customer_id:1:waiters",
                "waiter_entry_id": "0-1",
            },
        )


@pytest.mark.parametrize("record", [leave_the_record_alone, name_an_old_waiter_entry])
async def test_replacing_a_running_task_keeps_its_progress(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    record: Callable[[Docket, str], Awaitable[None]],
):
    await record(docket, "holder")
    soon = datetime.now(timezone.utc) + timedelta(milliseconds=500)
    await docket.replace(limited, soon, "holder")(customer_id=1, value="later")
    exists = await progress_exists(docket, "holder")

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert exists


async def waiter_entry(docket: Docket, key: str) -> bytes | None:
    async with docket.redis() as redis:
        return await redis.hget(docket.runs_key(key), "waiter_entry_id")


async def wait_for_second_park(
    docket: Docket, key: str, first_entry: bytes | None
) -> None:
    """Waits until the runs hash of `key` names a waiter entry other than
    `first_entry`, which happens when the replacement parks."""

    async def poll() -> None:
        while True:
            await asyncio.sleep(0.01)
            entry = await waiter_entry(docket, key)
            if entry not in (None, first_entry):  # pragma: no branch
                return

    await asyncio.wait_for(poll(), timeout=2.0)


async def test_replacing_a_parked_task_to_run_now_runs_the_new_arguments(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    ran: list[str],
):
    first_entry = await waiter_entry(docket, "parked")

    now = datetime.now(timezone.utc)
    await docket.replace(limited, now, "parked")(customer_id=1, value="new")
    await wait_for_second_park(docket, "parked", first_entry)

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert ran == ["holder", "new"]


async def test_replacing_a_parked_task_onto_another_limit_runs_the_new_arguments(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    ran: list[str],
):
    soon = datetime.now(timezone.utc) + timedelta(milliseconds=500)
    await docket.replace(limited, soon, "parked")(customer_id=2, value="new")

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert ran == ["holder", "new"]


async def test_replacing_a_parked_task_takes_it_off_the_parked_counts(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    waiters: str,
):
    soon = datetime.now(timezone.utc) + timedelta(milliseconds=500)
    await docket.replace(limited, soon, "parked")(customer_id=1, value="new")

    async with docket.redis() as redis:
        counts = (
            await redis.xlen(waiters),
            await redis.zscore(docket.waiter_index_key, waiters),
            await redis.get(docket.parked_total_key),
        )

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert counts == (0, None, None)


async def cancel_without_its_publish(docket: Docket, key: str) -> None:
    """Marks `key` cancelled the way cancel_task.lua does, without the publish
    that the cancel subscriber would act on, so its waiter entry stays."""
    async with docket.redis() as redis:
        await redis.hset(docket.runs_key(key), "state", "cancelled")


async def supersede_without_removing_the_entry(docket: Docket, key: str) -> None:
    """Moves `key` to a newer run the way a producer that does not remove
    waiter entries would, leaving the old run's entry on its stream."""
    async with docket.redis() as redis:
        await redis.hincrby(docket.runs_key(key), "generation", 1)


@pytest.mark.parametrize(
    "make_stale", [cancel_without_its_publish, supersede_without_removing_the_entry]
)
async def test_one_release_wakes_the_waiter_behind_a_stale_entry(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    gates: dict[str, asyncio.Event],
    ran: list[str],
    waiters: str,
    make_stale: Callable[[Docket, str], Awaitable[None]],
    key_leak_checker: KeyCountChecker,
):
    # Nothing finishes the stale run of `parked`, so its record and the
    # progress hash its claim made stay behind.
    key_leak_checker.add_exemption(docket.runs_key("parked"))
    key_leak_checker.add_exemption(f"{docket.prefix}:progress:parked")

    gates["other"].set()
    await docket.add(limited, key="other")(customer_id=1, value="other")
    await wait_for_xlen(docket, waiters, 2)
    await make_stale(docket, "parked")

    gates["holder"].set()
    await asyncio.wait_for(parked, timeout=5)

    assert ran == ["holder", "other"]


async def test_a_late_cancel_cleanup_leaves_the_replacement_parked(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    ran: list[str],
):
    """The cancel subscriber handles the cancel of `parked` only after its
    replacement has parked, so the record names the replacement's entry."""
    first_entry = await waiter_entry(docket, "parked")
    await cancel_without_its_publish(docket, "parked")
    await docket.replace(limited, datetime.now(timezone.utc), "parked")(
        customer_id=1, value="new"
    )
    await wait_for_second_park(docket, "parked", first_entry)

    await ConcurrencyLimit._cleanup_cancelled_waiter(docket, "parked")

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert ran == ["holder", "new"]


async def delete_the_record_without_its_publish(docket: Docket, key: str) -> None:
    """Removes `key`'s record the way a cancel with no execution TTL does,
    without the publish that the cancel subscriber would act on."""
    async with docket.redis() as redis:
        await redis.delete(docket.runs_key(key))


@pytest.mark.parametrize(
    "cancel", [cancel_without_its_publish, delete_the_record_without_its_publish]
)
async def test_replacing_a_cancelled_parked_task_runs_the_new_arguments(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    hold: asyncio.Event,
    ran: list[str],
    cancel: Callable[[Docket, str], Awaitable[None]],
):
    first_entry = await waiter_entry(docket, "parked")
    await cancel(docket, "parked")

    now = datetime.now(timezone.utc)
    await docket.replace(limited, now, "parked")(customer_id=1, value="new")
    await wait_for_second_park(docket, "parked", first_entry)

    hold.set()
    await asyncio.wait_for(parked, timeout=5)

    assert ran == ["holder", "new"]


async def test_dropping_a_stale_entry_keeps_the_live_waiters_safeguard(
    docket: Docket,
    limited: LimitedTask,
    parked: asyncio.Task[None],
    gates: dict[str, asyncio.Event],
    ran: list[str],
    waiters: str,
):
    """The stream holds the stale entry of `parked`, then `other`, then the
    entry of the replacement of `parked`.  The holder's release drops the
    stale entry and wakes `other`, and the replacement keeps waiting with
    its safeguard, which has the same name as the stale entry's."""
    first_entry = await waiter_entry(docket, "parked")
    await docket.add(limited, key="other")(customer_id=1, value="other")
    await wait_for_xlen(docket, waiters, 2)
    await delete_the_record_without_its_publish(docket, "parked")
    await docket.replace(limited, datetime.now(timezone.utc), "parked")(
        customer_id=1, value="new"
    )
    await wait_for_second_park(docket, "parked", first_entry)
    await wait_for_xlen(docket, waiters, 3)

    gates["holder"].set()
    await wait_for_xlen(docket, waiters, 1)
    async with docket.redis() as redis:
        safeguard = await redis.zscore(docket.queue_key, "__safeguard__:parked")

    gates["other"].set()
    await asyncio.wait_for(parked, timeout=5)

    assert safeguard is not None
    assert ran == ["holder", "other", "new"]
