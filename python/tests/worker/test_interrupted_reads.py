"""A worker stopped while it takes deliveries hands back what it took.

Redis puts a delivery in the reader's pending list when it serves the read,
before the worker sees the reply.  A worker that is cancelled in between, or
before it starts every delivery of a batch, must put those deliveries back on
the stream, or nobody runs them until the redelivery timeout.
"""

import asyncio
import logging
from collections.abc import Callable, Generator
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

import pytest
from redis.exceptions import ConnectionError

from docket import Docket, Worker
from docket import _worker_session as worker_session
from docket._redis_streams import stream_reads
from docket.execution import TaskFunction
from tests._key_leak_checker import KeyCountChecker
from tests.conftest import wait_until
from tests.test_get_result_cancellation import claim_as_a_worker_that_dies


@pytest.fixture
def calls() -> list[str]:
    return []


@pytest.fixture
def record(docket: Docket, calls: list[str]) -> TaskFunction:
    async def record(value: str) -> None:
        calls.append(value)

    docket.register(record)
    return record


@dataclass
class HeldReply:
    """The first reply that carried deliveries, held until the test releases it."""

    arrived: asyncio.Event = field(default_factory=asyncio.Event)
    released: asyncio.Event = field(default_factory=asyncio.Event)


@pytest.fixture
async def hold_reply(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
) -> Callable[[str, Callable[[Any], bool]], HeldReply]:
    """Hold back the first reply to a Redis command that carries deliveries.

    Redis has served the command by the time its reply arrives, so the
    deliveries are already in the reader's pending list.  A cancel that reaches
    the worker while the reply is held lands where a shutdown can strand them:
    after Redis served the read and before the worker saw what it returned.
    """
    async with docket.redis() as redis:
        client = type(redis)

    def hold(command: str, carries_deliveries: Callable[[Any], bool]) -> HeldReply:
        held = HeldReply()
        original = getattr(client, command)

        async def held_back(self: Any, *args: Any, **kwargs: Any) -> Any:
            reply = await original(self, *args, **kwargs)
            if carries_deliveries(reply) and not held.arrived.is_set():
                held.arrived.set()
                await held.released.wait()
            return reply

        monkeypatch.setattr(client, command, held_back)
        return held

    return hold


async def pending(docket: Docket) -> int:
    async with docket.redis() as redis:
        summary = await redis.xpending(docket.stream_key, docket.worker_group_name)
    return summary["pending"]


async def test_a_task_read_as_the_worker_stops_reaches_the_next_worker(
    docket: Docket,
    record: TaskFunction,
    calls: list[str],
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
):
    held = hold_reply("xreadgroup", lambda reply: bool(stream_reads(reply)))

    async with Worker(docket, name="stopping") as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await docket.add(record)("read as the worker stopped")
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        held.released.set()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert await pending(docket) == 0

    async with Worker(docket, name="next") as successor:
        await asyncio.wait_for(successor.run_until_finished(), timeout=3)

    assert calls == ["read as the worker stopped"]


async def test_a_signal_during_the_hand_back_waits_for_it_to_finish(
    docket: Docket,
    record: TaskFunction,
    calls: list[str],
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
):
    held = hold_reply("xreadgroup", lambda reply: bool(stream_reads(reply)))

    async with Worker(docket, name="stopping") as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await docket.add(record)("read as the worker stopped")
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        # The worker marks itself stopping and goes straight on to wait for
        # its read, which stays held until the test releases it.
        await wait_until(stopping._worker_stopping.is_set)
        run.cancel()
        held.released.set()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert await pending(docket) == 0

    async with Worker(docket, name="next") as successor:
        await asyncio.wait_for(successor.run_until_finished(), timeout=3)

    assert calls == ["read as the worker stopped"]


async def test_a_refused_hand_back_leaves_the_task_for_redelivery(
    docket: Docket,
    record: TaskFunction,
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
    monkeypatch: pytest.MonkeyPatch,
    key_leak_checker: KeyCountChecker,
    caplog: pytest.LogCaptureFixture,
):
    async def refuse(*args: Any, **kwargs: Any) -> int:
        raise ConnectionError("hand-back refused")

    monkeypatch.setattr(worker_session, "_requeue", refuse)
    key_leak_checker.add_exemption(docket.runs_key("refused"))
    held = hold_reply("xreadgroup", lambda reply: bool(stream_reads(reply)))

    async with Worker(docket, name="stopping") as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await docket.add(record, key="refused")("refused")
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        held.released.set()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert "leaving them for redelivery" in caplog.text
    assert await pending(docket) == 1


async def test_a_hand_back_redis_never_answers_gives_up_within_its_bound(
    docket: Docket,
    record: TaskFunction,
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
    monkeypatch: pytest.MonkeyPatch,
    key_leak_checker: KeyCountChecker,
    caplog: pytest.LogCaptureFixture,
):
    async def never_answer(*args: Any, **kwargs: Any) -> int:
        await asyncio.Event().wait()
        raise AssertionError("unreachable")  # pragma: no cover

    monkeypatch.setattr(worker_session, "_requeue", never_answer)
    key_leak_checker.add_exemption(docket.runs_key("unanswered"))
    held = hold_reply("xreadgroup", lambda reply: bool(stream_reads(reply)))

    async with Worker(
        docket, name="stopping", reconnection_delay=timedelta(milliseconds=100)
    ) as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await docket.add(record, key="unanswered")("unanswered")
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        held.released.set()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert "gave up handing back" in caplog.text
    assert await pending(docket) == 1


def carries_key(key: bytes) -> Callable[[Any], bool]:
    def carries(reply: Any) -> bool:
        return any(
            message[b"key"] == key
            for _, messages in stream_reads(reply)
            for _, message in messages
        )

    return carries


async def test_a_task_read_during_a_long_drain_reaches_the_next_worker_first(
    docket: Docket,
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
):
    first_started = asyncio.Event()
    first_may_finish = asyncio.Event()
    second_ran = asyncio.Event()

    async def first() -> None:
        first_started.set()
        await asyncio.wait_for(first_may_finish.wait(), timeout=10)

    async def second() -> None:
        second_ran.set()

    held = hold_reply("xreadgroup", carries_key(b"second"))

    async with Worker(docket, name="stopping") as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await docket.add(first, key="first")()
        await asyncio.wait_for(first_started.wait(), timeout=5)
        await docket.add(second, key="second")()
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        held.released.set()

        async with Worker(docket, name="next") as successor:
            running = asyncio.create_task(successor.run_forever())
            await asyncio.wait_for(second_ran.wait(), timeout=5)
            assert not run.done()
            first_may_finish.set()
            await asyncio.wait([run], timeout=5)
            assert run.cancelled()
            running.cancel()
            await asyncio.gather(running, return_exceptions=True)


async def test_a_read_that_is_itself_cancelled_stops_the_worker_cleanly(
    docket: Docket, monkeypatch: pytest.MonkeyPatch
):
    async with docket.redis() as redis:
        client = type(redis)

    async def cancelled_read(self: Any, *args: Any, **kwargs: Any) -> Any:
        raise asyncio.CancelledError

    monkeypatch.setattr(client, "xreadgroup", cancelled_read)

    async with Worker(docket, name="stopping") as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()


async def test_an_unreadable_message_read_as_the_worker_stops_is_dropped(
    docket: Docket,
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
    caplog: pytest.LogCaptureFixture,
):
    held = hold_reply("xreadgroup", lambda reply: bool(stream_reads(reply)))
    await docket._ensure_stream_and_group()
    async with docket.redis() as redis:
        await redis.xadd(docket.stream_key, {"function": "unreadable"})

    async with Worker(docket, name="stopping") as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        held.released.set()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert "Dropping message" in caplog.text
    assert await pending(docket) == 0
    async with docket.redis() as redis:
        assert await redis.xlen(docket.stream_key) == 0


# How long a dead worker's delivery sits before the stopping worker's sweep
# takes it.  The fixtures backdate deliveries by this much, and the memory
# backend on Windows panics when that reaches back past the machine's boot, so
# it stays short instead of the default five minutes.
SWEEP_AFTER = timedelta(seconds=10)


@pytest.fixture
async def abandoned(docket: Docket, record: TaskFunction) -> None:
    """A task a worker read and then died holding, before it claimed the task.

    Its idle time says ``SWEEP_AFTER``, so the first redelivery sweep of a
    worker with that redelivery timeout takes it.
    """
    await docket.add(record)("abandoned")
    await docket._ensure_stream_and_group()
    async with docket.redis() as redis:
        reply = await redis.xreadgroup(
            groupname=docket.worker_group_name,
            consumername="dead-worker",
            streams={docket.stream_key: ">"},
            count=1,
        )
        [(_, [(message_id, _)])] = stream_reads(reply)
        await redis.xclaim(
            docket.stream_key,
            docket.worker_group_name,
            "dead-worker",
            min_idle_time=0,
            message_ids=[message_id],
            idle=int(SWEEP_AFTER / timedelta(milliseconds=1)),
            justid=True,
        )


async def test_a_redelivery_claimed_as_the_worker_stops_reaches_the_next_worker(
    docket: Docket,
    abandoned: None,
    calls: list[str],
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
):
    held = hold_reply("xautoclaim", lambda reply: bool(reply[1]))

    async with Worker(
        docket, name="stopping", redelivery_timeout=SWEEP_AFTER
    ) as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        held.released.set()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert await pending(docket) == 0

    # The successor's own sweep would wait out its five-minute redelivery
    # timeout before taking a delivery back from the stopping worker.
    async with Worker(docket, name="next") as successor:
        await asyncio.wait_for(successor.run_until_finished(), timeout=3)

    assert calls == ["abandoned"]


@pytest.fixture
async def died_running(docket: Docket, record: TaskFunction) -> None:
    """A task whose worker claimed it, started running it, and died.

    Its idle time says ``SWEEP_AFTER``, so the first redelivery sweep of a
    worker with that redelivery timeout takes it.
    """
    await docket.add(record, key="died-running")("died running")
    execution = await claim_as_a_worker_that_dies(docket)
    assert execution.message_id is not None
    async with docket.redis() as redis:
        await redis.xclaim(
            docket.stream_key,
            docket.worker_group_name,
            "dead-worker",
            min_idle_time=0,
            message_ids=[execution.message_id],
            idle=int(SWEEP_AFTER / timedelta(milliseconds=1)),
            justid=True,
        )


async def test_a_running_task_swept_as_the_worker_stops_goes_to_the_next_sweep(
    docket: Docket,
    died_running: None,
    hold_reply: Callable[[str, Callable[[Any], bool]], HeldReply],
    key_leak_checker: KeyCountChecker,
):
    key_leak_checker.add_exemption(docket.runs_key("died-running"))
    key_leak_checker.add_exemption(docket.key("progress:died-running"))
    held = hold_reply("xautoclaim", lambda reply: bool(reply[1]))

    async with Worker(
        docket, name="stopping", redelivery_timeout=SWEEP_AFTER
    ) as stopping:
        run = asyncio.create_task(stopping.run_forever())
        await asyncio.wait_for(held.arrived.wait(), timeout=5)
        run.cancel()
        held.released.set()
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    # The requeue script refuses a run another worker claimed, so the task
    # stays pending, idle long enough for the next sweep of any worker.
    async with docket.redis() as redis:
        abandoned = await redis.xpending_range(
            docket.stream_key,
            docket.worker_group_name,
            "-",
            "+",
            10,
            idle=int(stopping.redelivery_timeout / timedelta(milliseconds=1)),
        )
    assert len(abandoned) == 1


class CancelOnRecord(logging.Handler):
    """Cancels a task each time its logger emits a record."""

    task: asyncio.Task[Any]

    def emit(self, record: logging.LogRecord) -> None:
        self.task.cancel()


@pytest.fixture
def cancel_on_drop() -> Generator[CancelOnRecord, None, None]:
    """Cancel a task when a worker drops a message it cannot read.

    The worker logs the drop before it acknowledges and deletes the message,
    so the cancel lands while it is still starting the batch the message came
    in.  The memory backend acknowledges without yielding to the event loop,
    so there the cancel lands only after the whole batch has started.
    """
    handler = CancelOnRecord()
    deliveries = logging.getLogger("docket._deliveries")
    deliveries.addHandler(handler)
    yield handler
    deliveries.removeHandler(handler)


async def test_a_batch_interrupted_before_it_all_started_reaches_the_next_worker(
    docket: Docket,
    record: TaskFunction,
    calls: list[str],
    cancel_on_drop: CancelOnRecord,
):
    await docket._ensure_stream_and_group()
    async with docket.redis() as redis:
        await redis.xadd(docket.stream_key, {"function": "unreadable"})
    await docket.add(record)("after the unreadable message")

    async with Worker(docket, name="stopping") as stopping:
        run = asyncio.create_task(stopping.run_forever())
        cancel_on_drop.task = run
        await asyncio.wait([run], timeout=5)
        assert run.cancelled()

    assert await pending(docket) == 0

    async with Worker(docket, name="next") as successor:
        await asyncio.wait_for(successor.run_until_finished(), timeout=3)

    assert calls == ["after the unreadable message"]
