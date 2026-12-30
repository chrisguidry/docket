"""Running tasks still need their worker after it stops taking work."""

import asyncio
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest
from redis.exceptions import ConnectionError, ResponseError

from docket import Docket, Execution, Worker
from docket._redis import RedisClient
from docket.dependencies import Dependency
from tests._key_leak_checker import KeyCountChecker
from tests.conftest import wait_until


@dataclass
class InFlight:
    started: asyncio.Event = field(default_factory=asyncio.Event)
    finish: asyncio.Event = field(default_factory=asyncio.Event)
    cancelled: asyncio.Event = field(default_factory=asyncio.Event)
    runs: int = 0

    async def hold(self) -> None:
        self.runs += 1
        self.started.set()
        try:
            await asyncio.wait_for(self.finish.wait(), timeout=15)
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


@pytest.fixture
async def holding(docket: Docket) -> AsyncGenerator[InFlight, None]:
    task = InFlight()
    await docket.add(task.hold, key="held")()
    yield task
    task.finish.set()


@pytest.fixture
async def failing_scheduler(
    worker: Worker,
    holding: InFlight,
    monkeypatch: pytest.MonkeyPatch,
) -> AsyncGenerator[asyncio.Future[Exception], None]:
    fault: asyncio.Future[Exception] = asyncio.get_running_loop().create_future()

    async def stop(redis: RedisClient) -> None:
        raise await fault

    monkeypatch.setattr(worker, "_scheduler_loop", stop)
    worker.reconnection_delay = timedelta(milliseconds=50)
    worker.redelivery_timeout = timedelta(milliseconds=500)
    run = asyncio.create_task(worker.run_forever())
    await asyncio.wait_for(holding.started.wait(), timeout=5)
    yield fault
    holding.finish.set()
    run.cancel()
    await asyncio.gather(run, return_exceptions=True)


async def test_a_redis_error_leaves_the_worker_listening_for_cancels(
    docket: Docket,
    holding: InFlight,
    failing_scheduler: asyncio.Future[Exception],
    caplog: pytest.LogCaptureFixture,
):
    failing_scheduler.set_result(ResponseError("NOREPLICAS"))
    await wait_until(lambda: "NOREPLICAS" in caplog.text)

    await docket.cancel("held")
    await asyncio.wait_for(holding.cancelled.wait(), timeout=5)


async def test_a_redis_error_keeps_the_lease_until_the_run_ends(
    docket: Docket,
    holding: InFlight,
    failing_scheduler: asyncio.Future[Exception],
):
    failing_scheduler.set_result(ResponseError("NOREPLICAS"))
    # Give a second worker a chance to claim the message well past its
    # redelivery timeout. An empty stream ends run_until_finished.
    await asyncio.sleep(1)
    async with Worker(
        docket, name="second", redelivery_timeout=timedelta(milliseconds=500)
    ) as other:
        run = asyncio.create_task(other.run_until_finished())
        await asyncio.sleep(0.5)
        holding.finish.set()
        await asyncio.wait_for(run, timeout=5)

    assert holding.runs == 1


async def test_an_unexpected_error_is_logged_before_the_drain(
    holding: InFlight,
    failing_scheduler: asyncio.Future[Exception],
    caplog: pytest.LogCaptureFixture,
):
    with caplog.at_level(logging.ERROR):
        failing_scheduler.set_result(RuntimeError("lost the scheduler"))
        await wait_until(lambda: "lost the scheduler" in caplog.text)
    assert not holding.finish.is_set()


async def test_an_ack_failure_during_shutdown_cannot_restart_the_worker(
    docket: Docket,
    worker: Worker,
    holding: InFlight,
    monkeypatch: pytest.MonkeyPatch,
    key_leak_checker: KeyCountChecker,
    caplog: pytest.LogCaptureFixture,
):
    async def refuse_ack(self: Execution, *args: Any, **kwargs: Any) -> None:
        raise ConnectionError("ack refused")

    # Without an acknowledgement the message stays pending for redelivery.
    key_leak_checker.add_exemption(docket.runs_key("held"))
    key_leak_checker.add_exemption(docket.key("progress:held"))
    monkeypatch.setattr(Execution, "_mark_as_terminal", refuse_ack)
    worker.reconnection_delay = timedelta(milliseconds=50)
    run = asyncio.create_task(worker.run_forever())
    await asyncio.wait_for(holding.started.wait(), timeout=5)

    run.cancel()
    await wait_until(lambda: "Shutdown requested" in caplog.text)
    holding.finish.set()
    await asyncio.wait([run], timeout=2)

    assert run.cancelled()
    async with docket.redis() as redis:
        pending = await redis.xpending(docket.stream_key, docket.worker_group_name)
    assert pending["pending"] == 1


async def test_a_broken_lease_renewer_stops_the_worker(
    worker: Worker, monkeypatch: pytest.MonkeyPatch
):
    async def broken(*args: Any) -> None:
        raise RuntimeError("broken renewer")

    monkeypatch.setattr(worker, "_renew_leases", broken)
    run = asyncio.create_task(worker.run_forever())
    await asyncio.wait([run], timeout=2)
    assert run.done()
    with pytest.raises(ExceptionGroup) as raised:
        await run
    assert "broken renewer" in str(raised.value.exceptions[0])


async def test_a_refused_renewal_during_the_drain_is_retried(
    holding: InFlight,
    failing_scheduler: asyncio.Future[Exception],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
):
    from docket import worker as worker_module

    renew = worker_module.renew_leases
    renewed = asyncio.Event()

    async def retry(*args: Any, **kwargs: Any) -> None:
        await renew(*args, **kwargs)
        renewed.set()

    async def fail_once(*args: Any, **kwargs: Any) -> None:
        monkeypatch.setattr(worker_module, "renew_leases", retry)
        raise ConnectionError("first renewal refused")

    failing_scheduler.set_result(ResponseError("NOREPLICAS"))
    await wait_until(lambda: "NOREPLICAS" in caplog.text)
    monkeypatch.setattr(worker_module, "renew_leases", fail_once)
    await asyncio.wait_for(renewed.wait(), timeout=3)
    assert holding.runs == 1


async def test_a_first_signal_during_an_error_drain_lets_the_task_finish(
    worker: Worker,
    holding: InFlight,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
):
    async def fail(redis: RedisClient) -> None:
        await holding.started.wait()
        raise ResponseError("NOREPLICAS")

    monkeypatch.setattr(worker, "_scheduler_loop", fail)
    run = asyncio.create_task(worker.run_forever())
    await wait_until(lambda: "NOREPLICAS" in caplog.text)
    run.cancel()
    asyncio.get_running_loop().call_soon(holding.finish.set)
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(run, timeout=5)

    assert not holding.cancelled.is_set()


@pytest.mark.parametrize("failing", ["_scheduler_loop", "_worker_loop"])
async def test_a_cancel_that_arrives_with_a_redis_error_stops_the_worker(
    worker: Worker, monkeypatch: pytest.MonkeyPatch, failing: str
):
    """The scheduler fails inside a TaskGroup, which can drop the cancel.  The
    worker loop fails outside one, so every Python checks the cancel count."""
    attempts = 0

    async def fail(*args: Any, **kwargs: Any) -> None:
        nonlocal attempts
        attempts += 1
        run.cancel()
        raise ResponseError("NOREPLICAS")

    monkeypatch.setattr(worker, failing, fail)
    worker.reconnection_delay = timedelta(milliseconds=50)
    run = asyncio.create_task(worker.run_forever())
    await asyncio.wait([run], timeout=2)

    assert run.cancelled()
    assert attempts == 1


async def test_a_redis_error_during_cleanup_does_not_replace_the_cancel(
    docket: Docket, worker: Worker
):
    ready = asyncio.Event()

    class FailsToClose(Dependency[None]):
        @classmethod
        @asynccontextmanager
        async def worker_lifecycle(
            cls, docket: Docket, worker: Worker
        ) -> AsyncGenerator[None, None]:
            ready.set()
            try:
                yield
            finally:
                raise ConnectionError("closing")

        async def __aenter__(self) -> None: ...

    async def uses_it(dependency: None = FailsToClose()) -> None: ...  # ty: ignore[invalid-parameter-default]

    docket.register(uses_it)
    run = asyncio.create_task(worker.run_forever())
    await asyncio.wait_for(ready.wait(), timeout=5)
    run.cancel()
    await asyncio.wait([run], timeout=2)

    assert run.cancelled()


async def test_a_renewal_blocked_in_redis_does_not_hold_the_worker_open(
    worker: Worker, holding: InFlight, monkeypatch: pytest.MonkeyPatch
):
    started = asyncio.Event()
    unblock = asyncio.Event()

    async def blocked(*args: Any, **kwargs: Any) -> None:
        started.set()
        await unblock.wait()

    monkeypatch.setattr("docket.worker.renew_leases", blocked)
    worker.redelivery_timeout = timedelta(milliseconds=400)
    run = asyncio.create_task(worker.run_until_finished())
    await asyncio.wait_for(started.wait(), timeout=5)
    holding.finish.set()
    _, pending = await asyncio.wait([run], timeout=2)
    unblock.set()
    await asyncio.wait_for(run, timeout=5)
    assert not pending


async def test_a_draining_task_can_still_use_its_worker_dependency(
    docket: Docket, worker: Worker, caplog: pytest.LogCaptureFixture
):
    events: list[str] = []
    started = asyncio.Event()
    finish = asyncio.Event()

    class Resource(Dependency[None]):
        @classmethod
        @asynccontextmanager
        async def worker_lifecycle(
            cls, docket: Docket, worker: Worker
        ) -> AsyncGenerator[None, None]:
            try:
                yield
            finally:
                events.append("dependency closed")

        async def __aenter__(self) -> None:
            return None

    async def task(resource: None = Resource()) -> None:  # ty: ignore[invalid-parameter-default]
        started.set()
        await asyncio.wait_for(finish.wait(), timeout=10)
        events.append("task finished")

    await docket.add(task)()
    run = asyncio.create_task(worker.run_forever())
    await asyncio.wait_for(started.wait(), timeout=5)
    run.cancel()
    await wait_until(lambda: "Shutdown requested" in caplog.text)
    finish.set()
    await asyncio.wait([run], timeout=5)

    assert events == ["task finished", "dependency closed"]
