"""How long ``get_result()`` waits for a result storage that doesn't answer, and
what it returns or raises when its time limit has passed."""

import asyncio
from collections.abc import AsyncGenerator, Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from key_value.aio.stores.memory import MemoryStore
from redis.asyncio.cluster import RedisCluster

from docket import Docket, Worker
from docket.execution import Execution
from tests.conftest import skip_memory


async def returns_value() -> int:
    return 42


async def raises_timeout() -> None:
    raise TimeoutError("the task's own timeout")


async def finish(docket: Docket, task: Callable[..., Any]) -> Execution:
    """Run ``task``, and return an execution that knows that it has finished."""
    execution = await docket.add(task)()
    async with Worker(docket, concurrency=1) as worker:
        await worker.run_until_finished()
    await execution.sync()
    return execution


class UnreliableStore(MemoryStore):
    """A result storage whose reads can stop answering, or raise."""

    def __init__(self) -> None:
        super().__init__()
        self.answering = asyncio.Event()
        self.answering.set()
        self.error: Exception | None = None

    async def get(
        self, key: str, *, collection: str | None = None
    ) -> dict[str, Any] | None:
        await self.answering.wait()
        if self.error is not None:
            raise self.error
        return await super().get(key, collection=collection)


@pytest.fixture
def store() -> UnreliableStore:
    return UnreliableStore()


@pytest.fixture
async def unreliable(
    redis_url: str, make_docket_name: Callable[[], str], store: UnreliableStore
) -> AsyncGenerator[Docket, None]:
    """A Docket that stores its results in ``store``."""
    async with Docket(
        name=make_docket_name(), url=redis_url, result_storage=store
    ) as docket:
        yield docket


@pytest.mark.parametrize("task", [returns_value, raises_timeout])
async def test_times_out_while_the_storage_does_not_answer(
    unreliable: Docket, store: UnreliableStore, task: Callable[..., Any]
):
    execution = await finish(unreliable, task)
    store.answering.clear()

    with pytest.raises(TimeoutError, match="Timeout reading the result"):
        await execution.get_result(timeout=timedelta(seconds=1.1))


async def test_waits_without_a_limit_when_there_is_no_timeout(
    unreliable: Docket, store: UnreliableStore
):
    execution = await finish(unreliable, returns_value)
    store.answering.clear()
    asyncio.get_running_loop().call_later(1.5, store.answering.set)

    assert await execution.get_result() == 42


@pytest.mark.parametrize(
    "limit",
    [
        {"timeout": timedelta(0)},
        {"timeout": timedelta(seconds=-1)},
        {"deadline": datetime(2020, 1, 1, tzinfo=timezone.utc)},
        {"deadline": datetime(2020, 1, 1)},
    ],
    ids=["zero", "negative", "past", "past-without-a-timezone"],
)
async def test_returns_a_finished_tasks_result_after_the_deadline(
    docket: Docket, limit: dict[str, Any]
):
    execution = await finish(docket, returns_value)

    assert await execution.get_result(**limit) == 42


async def test_a_storage_gets_a_second_to_answer_after_the_deadline(
    unreliable: Docket, store: UnreliableStore
):
    execution = await finish(unreliable, returns_value)
    store.answering.clear()
    asyncio.get_running_loop().call_later(0.3, store.answering.set)

    assert await execution.get_result(timeout=timedelta(0)) == 42


async def test_raises_the_timeout_error_that_the_task_raised(docket: Docket):
    execution = await finish(docket, raises_timeout)

    with pytest.raises(TimeoutError, match="the task's own timeout"):
        await execution.get_result(timeout=timedelta(0))


async def test_raises_the_timeout_error_that_the_storage_raised(
    unreliable: Docket, store: UnreliableStore
):
    execution = await finish(unreliable, returns_value)
    store.error = TimeoutError("the storage's own timeout")

    with pytest.raises(TimeoutError, match="the storage's own timeout"):
        await execution.get_result(timeout=timedelta(seconds=5))


async def stop_answering(
    docket: Docket, duration: timedelta
) -> None:  # pragma: no cover - needs a real Redis
    """Make the Redis server that has the docket's keys hold every command for
    ``duration``, without closing a connection."""
    command = ("CLIENT PAUSE", int(duration.total_seconds() * 1000), "ALL")
    async with docket.redis() as redis:
        await (
            redis.execute_command(
                *command, target_nodes=redis.get_node_from_key(docket.key(""))
            )
            if isinstance(redis, RedisCluster)
            else redis.execute_command(*command)  # ty: ignore[missing-attribute]
        )


@skip_memory
async def test_times_out_when_redis_stops_answering_before_the_task_finishes(
    docket: Docket,
):  # pragma: no cover - needs a real Redis
    execution = await docket.add(returns_value)()
    await stop_answering(docket, timedelta(seconds=3))

    with pytest.raises(TimeoutError):
        await execution.get_result(timeout=timedelta(seconds=0.5))


@skip_memory
async def test_times_out_when_redis_stops_answering_after_the_task_finishes(
    docket: Docket,
):  # pragma: no cover - needs a real Redis
    execution = await finish(docket, returns_value)
    await stop_answering(docket, timedelta(seconds=3))

    with pytest.raises(TimeoutError):
        await execution.get_result(timeout=timedelta(seconds=0.5))
