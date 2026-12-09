"""Tests for how the worker survives Redis trouble.

redis-py reports trouble three ways: a ConnectionError when the socket breaks,
a TimeoutError when a read or a connect runs out of time, and a ResponseError
when the server refuses a command.  None is a subclass of another, and only
some refusals get their own class, so these tests cover a sample of each.
redis-py's cluster client adds two that are not RedisErrors: a
RedisClusterException caused by a connection error when a topology refresh
reaches no node, and a SlotNotCoveredError.
"""

import asyncio
from asyncio import timeout as async_timeout
from contextlib import asynccontextmanager, suppress
from datetime import timedelta
from typing import Any, AsyncGenerator
from unittest.mock import AsyncMock, patch

import pytest
from docket._redis import RedisClient, RedisConnection
from docket.execution import Execution
from redis.exceptions import (
    ConnectionError,
    ReadOnlyError,
    RedisClusterException,
    ResponseError,
    SlotNotCoveredError,
    TimeoutError,
)

from docket import Docket, Perpetual, Worker
from tests.conftest import wait_until


def unreachable_cluster() -> RedisClusterException:
    """The error redis-py's cluster client raises when a topology refresh
    reaches no node: RedisClusterUnreachableError on redis-py 8.2, a plain
    RedisClusterException before, each caused by the last connection error."""
    error = RedisClusterException(
        "Redis Cluster cannot be connected. Please provide at least one "
        "reachable node: Connection closed by server."
    )
    error.__cause__ = ConnectionError("Connection closed by server.")
    return error


# One of each way redis-py reports Redis trouble.  NOREPLICAS and MISCONF are
# plain ResponseErrors that redis-py does not type, so the worker has to treat
# the whole family as Redis being unavailable, not pick out known codes.
REDIS_ERRORS = [
    pytest.param(ConnectionError("Connection closed by server."), id="connection"),
    pytest.param(TimeoutError("Timeout reading from socket"), id="timeout"),
    pytest.param(
        ResponseError("NOREPLICAS Not enough good replicas to write."),
        id="noreplicas",
    ),
    pytest.param(
        ResponseError(
            "MISCONF Redis is configured to save RDB snapshots, but it's "
            "currently unable to persist to disk."
        ),
        id="misconf",
    ),
    pytest.param(
        ReadOnlyError("You can't write against a read only replica."),
        id="readonly",
    ),
    pytest.param(unreachable_cluster(), id="cluster-unreachable"),
    pytest.param(
        SlotNotCoveredError('Slot "1234" is not covered by the cluster.'),
        id="slot-not-covered",
    ),
]


@pytest.mark.parametrize("error", REDIS_ERRORS)
async def test_worker_reconnects_when_connection_is_lost(
    docket: Docket, the_task: AsyncMock, error: Exception
):
    """The worker should reconnect when Redis fails it"""
    worker = Worker(docket, reconnection_delay=timedelta(milliseconds=100))

    # Mock the _worker_loop method to fail once then succeed
    original_worker_loop = worker._worker_loop
    call_count = 0

    async def mock_worker_loop(redis: RedisClient, forever: bool = False):
        nonlocal call_count
        call_count += 1
        if call_count == 1:
            raise error
        return await original_worker_loop(redis, forever=forever)

    worker._worker_loop = mock_worker_loop

    await docket.add(the_task)()

    async with worker:
        await worker.run_until_finished()

        assert call_count == 2
        the_task.assert_called_once()


async def test_worker_raises_a_cluster_error_that_redis_did_not_cause(
    docket: Docket,
):
    """A RedisClusterException with no Redis error behind it, such as a
    command whose keys are in different slots, is a bug, so it ends the
    worker."""
    worker = Worker(docket, reconnection_delay=timedelta(milliseconds=100))
    error = RedisClusterException("XREAD - all keys must map to the same key slot")

    async def mock_worker_loop(redis: RedisClient, forever: bool = False):
        raise error

    worker._worker_loop = mock_worker_loop

    async with worker:
        with pytest.raises(RedisClusterException) as raised:
            await worker.run_until_finished()

    assert raised.value is error


@pytest.mark.parametrize("error", REDIS_ERRORS)
async def test_worker_reconnects_when_main_loop_read_disconnects(
    docket: Docket, the_task: AsyncMock, error: Exception
):
    """A Redis error raised by the worker's own blocking read should
    reconnect, not kill the worker.

    The main poll loop runs inside a TaskGroup, which re-raises a body
    exception wrapped in an ExceptionGroup. A failover, a plain server
    restart, or a Redis too busy to answer drops a blocked XREADGROUP, and a
    Redis that cannot persist or reach its replicas refuses it; the worker
    must wait and reconnect rather than dying with an unhandled
    ExceptionGroup.

    The fault is injected by wrapping the client the worker actually uses, so
    this exercises the real reconnect path on every backend -- standalone,
    cluster, and memory alike."""
    reads = {"count": 0}

    class FailFirstRead:
        """Delegates to a real client but raises on its first xreadgroup."""

        def __init__(self, wrapped: Any):
            self._wrapped = wrapped

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xreadgroup(self, *args: Any, **kwargs: Any) -> Any:
            reads["count"] += 1
            if reads["count"] == 1:
                raise error
            return await self._wrapped.xreadgroup(*args, **kwargs)

    original_redis = Docket.redis

    @asynccontextmanager
    async def flaky_redis(self: Docket) -> AsyncGenerator[RedisClient, None]:
        async with original_redis(self) as r:
            yield FailFirstRead(r)  # ty: ignore[invalid-yield]

    await docket.add(the_task)()

    with patch.object(Docket, "redis", flaky_redis):
        async with Worker(
            docket, reconnection_delay=timedelta(milliseconds=50)
        ) as worker:
            await worker.run_until_finished()

    the_task.assert_called_once()
    assert reads["count"] >= 2


async def test_worker_reconnects_when_an_ack_is_refused(
    docket: Docket, the_task: AsyncMock
):
    """A refused acknowledgement reconnects the worker and redelivers the task.

    Redis refusing writes hits a finishing task at its acknowledgement, which
    surfaces through the completed-task bookkeeping rather than the polling
    read.  A refused completion is handled as a task failure first, so Redis
    refuses that acknowledgement too, the way a real outage would.  The worker
    must wait and reconnect there, and the message whose acks failed stays
    pending until the redelivery sweep claims it again, so the task runs a
    second time and is acknowledged then."""
    acks = {"count": 0}
    original_ack = Execution._mark_as_terminal

    async def refused_acks(self: Execution, *args: Any, **kwargs: Any) -> None:
        acks["count"] += 1
        if acks["count"] <= 2:
            raise ResponseError("NOREPLICAS Not enough good replicas to write.")
        await original_ack(self, *args, **kwargs)

    await docket.add(the_task)()

    with patch.object(Execution, "_mark_as_terminal", refused_acks):
        async with Worker(
            docket,
            reconnection_delay=timedelta(milliseconds=50),
            redelivery_timeout=timedelta(milliseconds=200),
        ) as worker:
            await worker.run_until_finished()

    assert the_task.call_count == 2
    assert acks["count"] == 3


async def test_worker_reconnects_when_an_infrastructure_task_fails_on_redis(
    docket: Docket, the_task: AsyncMock
):
    """A Redis error escaping a background loop reconnects instead of killing.

    The scheduler, lease renewal, and cancellation listener each run as tasks
    in the worker's TaskGroup.  An error that escapes one of them arrives at
    the reconnect loop wrapped in an ExceptionGroup, and the worker has to see
    through the wrapper when every error inside is Redis trouble."""
    runs = {"count": 0}
    original_scheduler_loop = Worker._scheduler_loop

    async def flaky_scheduler_loop(self: Worker, redis: Any) -> None:
        runs["count"] += 1
        if runs["count"] == 1:
            raise ResponseError("NOREPLICAS Not enough good replicas to write.")
        await original_scheduler_loop(self, redis)

    await docket.add(the_task)()

    with patch.object(Worker, "_scheduler_loop", flaky_scheduler_loop):
        async with Worker(
            docket,
            reconnection_delay=timedelta(milliseconds=50),
            redelivery_timeout=timedelta(milliseconds=200),
        ) as worker:
            await worker.run_until_finished()

    the_task.assert_called_once()
    assert runs["count"] == 2


async def test_worker_stops_when_the_docket_connection_closes(docket: Docket):
    """A worker whose docket closed underneath it stops instead of raising.

    Docket teardown closes the one client every caller shares.  The worker's
    own read fails, and the retry that follows has nothing to reconnect to,
    so the worker has to finish rather than spin or raise.
    """
    worker = Worker(docket, reconnection_delay=timedelta(milliseconds=10))

    async def disconnected_worker_loop(redis: RedisClient, forever: bool = False):
        await docket._redis.__aexit__(None, None, None)
        raise ConnectionError("Simulated server loss")

    worker._worker_loop = disconnected_worker_loop

    async with worker:
        async with async_timeout(5):
            await worker.run_forever()

        await docket._redis.__aenter__()


async def test_heartbeat_resumes_after_reconnect(docket: Docket):
    """The worker heartbeats again once it has reconnected and is ready.

    A worker leaves the workers set while it drains after a disconnect, and
    it must come back once it can claim work again, or `docket.workers()` and
    every decision that reads that set treat a live worker as dead.  Here the
    cancellation listener fails once to resubscribe after the reconnect, so
    the worker is announced again only after that second attempt succeeds.
    """
    docket.heartbeat_interval = timedelta(milliseconds=20)

    fail_next_read = asyncio.Event()
    read_failed = asyncio.Event()
    read_ok = asyncio.Event()
    fail_pubsub = asyncio.Event()
    pubsub_failed = asyncio.Event()

    class FailNextRead:
        def __init__(self, wrapped: Any):
            self._wrapped = wrapped

        def __getattr__(self, name: str) -> Any:
            return getattr(self._wrapped, name)

        async def xreadgroup(self, *args: Any, **kwargs: Any) -> Any:
            if fail_next_read.is_set() and not read_failed.is_set():
                read_failed.set()
                raise ConnectionError("Simulated server loss mid-XREADGROUP")
            result = await self._wrapped.xreadgroup(*args, **kwargs)
            read_ok.set()
            return result

    original_redis = Docket.redis
    original_pubsub = RedisConnection.pubsub

    @asynccontextmanager
    async def flaky_redis(self: Docket) -> AsyncGenerator[RedisClient, None]:
        async with original_redis(self) as redis:
            yield FailNextRead(redis)  # ty: ignore[invalid-yield]

    @asynccontextmanager
    async def flaky_pubsub(
        self: RedisConnection, channel: str | None = None
    ) -> AsyncGenerator[Any, None]:
        if fail_pubsub.is_set() and not pubsub_failed.is_set():
            pubsub_failed.set()
            raise ConnectionError("Simulated server loss on PSUBSCRIBE")
        async with original_pubsub(self, channel) as pubsub:
            yield pubsub

    async def worker_is_visible(name: str) -> bool:
        return any(worker.name == name for worker in await docket.workers())

    async def worker_is_absent(name: str) -> bool:
        return not await worker_is_visible(name)

    with (
        patch.object(Docket, "redis", flaky_redis),
        patch.object(RedisConnection, "pubsub", flaky_pubsub),
    ):
        async with Worker(
            docket,
            name="reconnecting-worker",
            reconnection_delay=timedelta(milliseconds=500),
            minimum_check_interval=timedelta(milliseconds=5),
            scheduling_resolution=timedelta(milliseconds=5),
        ) as worker:
            worker_run = asyncio.create_task(worker.run_forever())
            try:
                await wait_until(
                    lambda: worker_is_visible(worker.name),
                    timeout=10.0,
                    description="the first heartbeat",
                )

                await asyncio.wait_for(read_ok.wait(), timeout=10.0)

                fail_pubsub.set()
                fail_next_read.set()
                await asyncio.wait_for(read_failed.wait(), timeout=10.0)
                await wait_until(
                    lambda: worker_is_absent(worker.name),
                    timeout=10.0,
                    description="the draining worker to leave the workers set",
                )

                await wait_until(
                    lambda: worker_is_visible(worker.name),
                    timeout=10.0,
                    description="the heartbeat to resume after reconnecting",
                )
            finally:
                worker_run.cancel()
                with suppress(asyncio.CancelledError):  # pragma: no branch
                    await worker_run


@pytest.mark.parametrize("error", REDIS_ERRORS)
async def test_worker_reconnects_when_automatic_seeding_disconnects(
    docket: Docket, error: Exception
):
    """Redis failing the seeding of automatic perpetuals should reconnect.

    The worker seeds its automatic perpetuals inside the TaskGroup that runs
    its infrastructure, so an error there would come back wrapped in an
    ExceptionGroup.  The worker has to reconnect and seed again, not die on
    its first blip."""
    calls = 0

    async def automatic_task(
        perpetual: Perpetual = Perpetual(every=timedelta(seconds=30), automatic=True),
    ):
        nonlocal calls
        calls += 1

    docket.register(automatic_task)

    seedings = 0
    original_seeding = Worker._schedule_all_automatic_perpetual_tasks

    async def flaky_seeding(self: Worker) -> None:
        nonlocal seedings
        seedings += 1
        if seedings == 1:
            raise error
        await original_seeding(self)

    with patch.object(Worker, "_schedule_all_automatic_perpetual_tasks", flaky_seeding):
        async with Worker(
            docket, reconnection_delay=timedelta(milliseconds=50)
        ) as worker:
            await worker.run_at_most({"automatic_task": 1})

    assert seedings == 2
    assert calls == 1

    await docket.cancel("automatic_task")


async def test_worker_fails_when_automatic_seeding_raises_a_real_error(docket: Docket):
    """A bug in seeding still fails the worker.

    Only a Redis error earns a reconnect.  Anything else has to reach the
    caller, so the worker cannot swallow real errors while it waits out Redis
    trouble."""

    async def automatic_task(
        perpetual: Perpetual = Perpetual(every=timedelta(seconds=30), automatic=True),
    ):
        pass  # pragma: no cover

    docket.register(automatic_task)

    async def broken_seeding(self: Worker) -> None:
        raise ValueError("a real bug while seeding automatic perpetuals")

    with patch.object(
        Worker, "_schedule_all_automatic_perpetual_tasks", broken_seeding
    ):
        async with Worker(
            docket, reconnection_delay=timedelta(milliseconds=50)
        ) as worker:
            with pytest.raises(ExceptionGroup) as caught:  # pragma: no branch
                await worker.run_until_finished()

    assert [type(error) for error in caught.value.exceptions] == [ValueError]
