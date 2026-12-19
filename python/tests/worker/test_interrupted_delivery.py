"""A worker can hand back a delivery it sees interrupted during shutdown."""

import asyncio
from collections.abc import Callable
from datetime import datetime, timedelta, tzinfo
from typing import Any

import pytest
from redis.exceptions import ConnectionError

from docket import (
    CurrentExecution,
    Docket,
    Execution,
    ExecutionState,
    Perpetual,
    Worker,
)
from docket import _worker_session as worker_session
from docket import execution as execution_module
from docket._worker_session import hand_back
from tests.conftest import wait_until
from tests.test_get_result_cancellation import claim_as_a_worker_that_dies


@pytest.fixture
async def reads_outlive_their_cancel(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep a delivery read waiting after its reader is cancelled.

    Redis and the memory backend can each serve a read shortly after its
    reader is cancelled.  Here the read waits until its block runs out, so the
    test does not depend on how soon the backend notices the cancel.
    """
    async with docket.redis() as redis:
        client = type(redis)
    xreadgroup = client.xreadgroup

    async def read_on(self: Any, *args: Any, **kwargs: Any) -> Any:
        return await asyncio.shield(
            asyncio.ensure_future(xreadgroup(self, *args, **kwargs))
        )

    monkeypatch.setattr(client, "xreadgroup", read_on)


async def test_a_second_signal_hands_the_automatic_task_to_the_next_worker(
    docket: Docket,
    reads_outlive_their_cancel: None,
    caplog: pytest.LogCaptureFixture,
):
    started = asyncio.Event()
    runs: list[tuple[int, bool]] = []

    async def periodic(
        execution: Execution = CurrentExecution(),
        perpetual: Perpetual = Perpetual(automatic=True, every=timedelta(minutes=1)),
    ) -> None:
        runs.append((execution.attempt, execution.redelivered))
        started.set()
        await asyncio.wait_for(finish.wait(), timeout=10)
        perpetual.cancel()

    finish = asyncio.Event()
    docket.register(periodic)
    # The long block keeps the worker's read waiting when the second signal
    # hands the task back.
    async with Worker(docket, minimum_check_interval=timedelta(minutes=1)) as worker:
        run = asyncio.create_task(worker.run_forever())
        await asyncio.wait_for(started.wait(), timeout=5)
        run.cancel()
        await wait_until(lambda: "Shutdown requested" in caplog.text)
        run.cancel()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    finish.set()
    async with Worker(docket, name="next") as successor:
        await asyncio.wait_for(successor.run_until_finished(), timeout=3)

    assert runs == [(1, False), (1, True)]


async def test_a_failed_hand_back_still_ends_the_run_cancelled(
    docket: Docket, caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
):
    async def refuse(*args: Any, **kwargs: Any) -> bool:
        raise ConnectionError("Redis went away")

    async def noop() -> None: ...

    monkeypatch.setattr(worker_session, "hand_back", refuse)
    docket.register(noop)
    async with Worker(docket, minimum_check_interval=timedelta(minutes=1)) as worker:
        run = asyncio.create_task(worker.run_forever())
        await wait_until(lambda: "Getting new deliveries" in caplog.text)
        run.cancel()
        await docket.add(noop)()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert "Could not hand back the worker's last read" in caplog.text


@pytest.fixture(params=["before", "after"])
async def interrupted_claim(
    monkeypatch: pytest.MonkeyPatch,
    request: pytest.FixtureRequest,
) -> asyncio.Future[asyncio.Task[Any]]:
    """Interrupt claim on either side of the write to Redis."""
    pending: asyncio.Future[asyncio.Task[Any]] = (
        asyncio.get_running_loop().create_future()
    )
    claim = execution_module._claim

    async def interrupt(*args: Any, **kwargs: Any) -> None:
        monkeypatch.setattr(execution_module, "_claim", claim)
        if request.param == "after":
            await claim(*args, **kwargs)
        # The worker is still waiting for the reply, even if Redis has
        # already written the claim. Let the test cancel that exact task.
        task = asyncio.current_task()
        assert task is not None
        pending.set_result(task)
        await asyncio.wait_for(asyncio.Event().wait(), timeout=10)

    monkeypatch.setattr(execution_module, "_claim", interrupt)
    return pending


@pytest.mark.parametrize(
    "delay", [timedelta(), timedelta(milliseconds=250)], ids=["immediate", "scheduled"]
)
async def test_a_worker_hands_back_an_interrupted_claim(
    now: Callable[[], datetime],
    delay: timedelta,
    docket: Docket,
    worker: Worker,
    interrupted_claim: asyncio.Future[asyncio.Task[Any]],
    caplog: pytest.LogCaptureFixture,
):
    calls: list[int] = []

    async def record(value: int) -> None:
        calls.append(value)

    await docket.add(record, key="replaced")(1)
    await docket.replace(record, now() + delay, key="replaced")(42)
    run = asyncio.create_task(worker.run_forever())
    claiming = await asyncio.wait_for(interrupted_claim, timeout=5)
    run.cancel()
    await wait_until(lambda: "Shutdown requested" in caplog.text)
    claiming.cancel()
    await asyncio.wait([run], timeout=5)
    assert run.cancelled()
    assert not calls

    async with Worker(docket, name="next") as successor:
        await asyncio.wait_for(successor.run_until_finished(), timeout=3)

    assert calls == [42]


@pytest.fixture
async def claimed(docket: Docket) -> Execution:
    async def echo(text: str) -> str:
        return text

    await docket.add(echo, key="interrupted")("old")
    return await claim_as_a_worker_that_dies(docket)


async def return_delivery(docket: Docket, execution: Execution) -> None:
    assert execution.message_id is not None
    await hand_back(Worker(docket, name="dead-worker"), execution, execution.message_id)


async def test_a_repeated_handoff_runs_the_task_once(
    docket: Docket, claimed: Execution, worker: Worker
):
    await return_delivery(docket, claimed)
    await return_delivery(docket, claimed)

    async with docket.redis() as redis:
        assert await redis.xlen(docket.stream_key) == 1
    await asyncio.wait_for(worker.run_until_finished(), timeout=5)
    assert await claimed.get_result(timeout=timedelta(seconds=5)) == "old"


async def test_a_handoff_keeps_a_replacement(
    docket: Docket, claimed: Execution, worker: Worker, now: Callable[[], datetime]
):
    replacement = await docket.replace("echo", now(), claimed.key)("new")
    await return_delivery(docket, claimed)

    await asyncio.wait_for(worker.run_until_finished(), timeout=5)
    assert await replacement.get_result(timeout=timedelta(seconds=5)) == "new"


@pytest.fixture
def stopped_clock(monkeypatch: pytest.MonkeyPatch, claimed: Execution) -> None:
    """Make every claim read the same time, as Windows can before Python 3.13."""
    assert claimed.started_at is not None
    frozen = claimed.started_at.timestamp()

    class StoppedClock(datetime):
        @classmethod
        def now(cls, tz: tzinfo | None = None) -> datetime:
            return cls.fromtimestamp(frozen, tz)

    monkeypatch.setattr(execution_module, "datetime", StoppedClock)


@pytest.mark.parametrize("owner", ["next-worker", "dead-worker"])
async def test_a_handoff_leaves_another_workers_claim_alone(
    docket: Docket, claimed: Execution, owner: str, stopped_clock: None
):
    async with docket.redis() as redis:
        [(message_id, message)] = await redis.xrange(docket.stream_key, count=1)
    later = await Execution.from_message(docket, message, message_id=message_id)
    assert await later.claim(owner)
    assert later.started_at == claimed.started_at
    await return_delivery(docket, claimed)

    await claimed.sync()
    assert claimed.worker == owner
    assert claimed.started_at == later.started_at
    assert claimed.state == ExecutionState.RUNNING
    await later.mark_as_completed()


async def test_a_handoff_does_not_revive_a_cancelled_run(
    docket: Docket, claimed: Execution
):
    await docket.cancel(claimed.key)
    await return_delivery(docket, claimed)

    await claimed.sync()
    assert claimed.state == ExecutionState.CANCELLED
    assert not await claimed.claim("next-worker")


async def test_a_claim_interrupted_outside_shutdown_waits_for_redelivery(
    docket: Docket,
    worker: Worker,
    interrupted_claim: asyncio.Future[asyncio.Task[Any]],
):
    second_started = asyncio.Event()
    runs: list[str] = []

    async def first() -> None:
        runs.append("first")

    async def second() -> None:
        second_started.set()

    worker.concurrency = 1
    await docket.add(first)()
    run = asyncio.create_task(worker.run_forever())
    claiming = await asyncio.wait_for(interrupted_claim, timeout=5)
    await docket.add(second)()
    claiming.cancel()
    await asyncio.wait_for(second_started.wait(), timeout=5)
    run.cancel()
    await asyncio.wait([run], timeout=5)

    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    assert pending["pending"] == 1
    assert not runs

    async with Worker(
        docket, redelivery_timeout=timedelta(milliseconds=200)
    ) as successor:
        await asyncio.wait_for(successor.run_until_finished(), timeout=5)
    assert runs == ["first"]
