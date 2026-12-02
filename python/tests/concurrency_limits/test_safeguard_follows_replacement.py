"""A replace that supersedes a parked delivery leaves the replacement, once
it parks, with a safeguard for the limit it waits behind.

These reproduce chrisguidry/docket#664: the replace lands right after the
superseded delivery's park, which is where a safeguard scheduled after the
park script could be refused, cancelled, or left naming the wrong stream.
"""

from datetime import datetime, timedelta, timezone
from typing import Annotated, Any, Callable

import asyncio
import importlib

import cloudpickle
import pytest

from docket import ConcurrencyLimit, Docket, Worker
from tests.conftest import wait_until

concurrency = importlib.import_module("docket.dependencies._concurrency")
acquire_or_park = concurrency._acquire_or_park

SAFEGUARD = "__safeguard__:k"


def waiters(docket: Docket, customer: int) -> str:
    return f"{docket.prefix}:concurrency:customer_id:{customer}:waiters"


ReplaceAfterPark = Callable[[Callable[..., Any], int], None]


@pytest.fixture
def replace_after_the_first_park(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
) -> ReplaceAfterPark:
    """Replaces ``k`` with a run for another customer, due in 300ms, as soon
    as the first admission of ``k`` returns."""

    def install(task: Callable[..., Any], customer: int) -> None:
        async def replaced_after(redis: Any, **kwargs: Any) -> int:
            monkeypatch.setattr(concurrency, "_acquire_or_park", acquire_or_park)
            reply = await acquire_or_park(redis, **kwargs)
            soon = datetime.now(timezone.utc) + timedelta(milliseconds=300)
            await docket.replace(task, soon, "k")("replacement", customer_id=customer)
            return reply

        monkeypatch.setattr(concurrency, "_acquire_or_park", replaced_after)

    return install


async def safeguard_stream(docket: Docket) -> str | None:
    async with docket.redis() as redis:
        kwargs = await redis.hget(docket.parked_task_key(SAFEGUARD), "kwargs")
    return None if kwargs is None else cloudpickle.loads(kwargs)["waiter_stream"]


async def test_a_replacement_parked_behind_another_limit_is_woken_when_its_holder_dies(
    docket: Docket, replace_after_the_first_park: ReplaceAfterPark
):
    """Delivery A of ``k`` parks behind customer 1's limit, and ``k`` is then
    replaced by a run for customer 2.  The replacement B parks behind
    customer 2's limit, whose only holder never renews its slot, as a holder
    on a dead worker would not.  B's safeguard names customer 2's stream, so
    once that slot goes stale, the safeguard frees it and wakes B."""
    finished: list[str] = []

    async def the_task(name: str, customer_id: Annotated[int, ConcurrencyLimit(1)]):
        finished.append(name)

    replace_after_the_first_park(the_task, 2)

    now = datetime.now(timezone.utc).timestamp()
    async with docket.redis() as redis:
        for customer in (1, 2):
            slots = f"{docket.prefix}:concurrency:customer_id:{customer}"
            await redis.zadd(slots, {f"dead-holder-{customer}": now})
            await redis.expire(slots, 60)

    await docket.add(the_task, key="k")("original", customer_id=1)

    async def replacement_parked() -> bool:
        async with docket.redis() as redis:
            return await redis.xlen(waiters(docket, 2)) == 1

    async with Worker(
        docket, concurrency=4, redelivery_timeout=timedelta(seconds=1)
    ) as worker:
        run = asyncio.create_task(worker.run_forever())
        await wait_until(replacement_parked, description="the replacement's park")
        assert await safeguard_stream(docket) == waiters(docket, 2)
        await wait_until(
            lambda: finished == ["replacement"],
            timeout=6.0,
            description="the replacement's run",
        )
        run.cancel()
        await asyncio.gather(run, return_exceptions=True)

    async with docket.redis() as redis:
        await redis.delete(f"{docket.prefix}:concurrency:customer_id:1")


async def test_a_replacement_parked_behind_the_same_limit_has_a_safeguard(
    docket: Docket, replace_after_the_first_park: ReplaceAfterPark
):
    """The replacement parks behind the slot the holder keeps, with a
    safeguard for that stream, and runs once the holder releases."""
    holder_may_finish = asyncio.Event()
    finished: list[str] = []

    async def the_task(name: str, customer_id: Annotated[int, ConcurrencyLimit(1)]):
        await holder_may_finish.wait()
        finished.append(name)

    await docket.add(the_task, key="holder")("holder", customer_id=1)

    async def replacement_parked() -> bool:
        async with docket.redis() as redis:
            record = await redis.hgetall(docket.runs_key("k"))
        return b"waiter_entry_id" in record and cloudpickle.loads(record[b"args"]) == (
            "replacement",
        )

    async def holder_started() -> bool:
        async with docket.redis() as redis:
            return await redis.zcard(f"{docket.prefix}:concurrency:customer_id:1") == 1

    async with Worker(
        docket, concurrency=4, redelivery_timeout=timedelta(seconds=30)
    ) as worker:
        run = asyncio.create_task(worker.run_until_finished())
        await wait_until(holder_started, description="the holder's start")
        replace_after_the_first_park(the_task, 1)
        await docket.add(the_task, key="k")("original", customer_id=1)
        await wait_until(replacement_parked, description="the replacement's park")
        assert await safeguard_stream(docket) == waiters(docket, 1)
        holder_may_finish.set()
        await asyncio.wait_for(run, timeout=10)

    assert finished == ["holder", "replacement"]
    assert await docket.get_execution(SAFEGUARD) is None
