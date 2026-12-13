"""Tests for Docket execution retrieval, scheduling, and cancellation."""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Callable
from unittest.mock import AsyncMock

import pytest

from docket import Execution
from docket._redis import RedisClient
from docket.docket import Docket
from docket.execution import ExecutionState
from tests._key_leak_checker import KeyCountChecker


async def test_docket_schedule_method_with_immediate_task(
    docket: Docket, the_task: AsyncMock
):
    """Test direct scheduling via docket.schedule(execution) for immediate execution."""
    # Register task so snapshot can look it up
    docket.register(the_task)

    execution = Execution(
        docket, the_task, ("arg",), {}, "test-key", datetime.now(timezone.utc), 1
    )

    await docket.schedule(execution)

    # Verify task was scheduled
    snapshot = await docket.snapshot()
    assert len(snapshot.future) == 1


async def test_docket_schedule_with_stricken_task(docket: Docket, the_task: AsyncMock):
    """Test that docket.schedule respects strike list."""
    # Register task
    docket.register(the_task)

    # Strike the task
    await docket.strike("the_task")

    execution = Execution(
        docket, the_task, (), {}, "test-key", datetime.now(timezone.utc), 1
    )

    # Try to schedule - should be blocked
    await docket.schedule(execution)

    # Verify task was NOT scheduled
    snapshot = await docket.snapshot()
    assert len(snapshot.future) == 0


async def test_docket_schedule_is_idempotent_per_key(
    docket: Docket, the_task: AsyncMock
):
    """A second docket.schedule for the same key is a no-op; the prior
    schedule is preserved and the new execution reports ALREADY_SCHEDULED."""
    from docket import Disposition

    docket.register(the_task)

    when = datetime.now(timezone.utc) + timedelta(seconds=60)

    first = Execution(docket, the_task, ("first",), {}, "dup-key", when, 1)
    await docket.schedule(first)
    assert first.disposition is Disposition.SCHEDULED

    second = Execution(docket, the_task, ("second",), {}, "dup-key", when, 1)
    await docket.schedule(second)
    assert second.disposition is Disposition.ALREADY_SCHEDULED

    snapshot = await docket.snapshot()
    assert len(snapshot.future) == 1


async def test_already_scheduled_preserves_first_calls_args_and_when(
    docket: Docket, the_task: AsyncMock
):
    """``add()`` with a duplicate key is a no-op: the persisted task in
    Redis still reflects the FIRST call's ``when`` / args / function, not
    the intruder's.  The disposition alone (``ALREADY_SCHEDULED``) doesn't
    prove this -- a regression could silently overwrite args while still
    returning the correct disposition.

    Locks in the ``_schedule`` Lua's ``'EXISTS'`` early-return branch
    against a future change that, for example, decided to "merge" or
    "upgrade" duplicate adds.
    """
    from docket import Disposition

    docket.register(the_task)
    first_when = datetime.now(timezone.utc) + timedelta(seconds=60)

    first = await docket.add(the_task, when=first_when, key="dup-args")(
        "first-arg", kwarg1="first-kwarg"
    )
    assert first.disposition is Disposition.SCHEDULED

    # Intruder: different args, different when, same key.
    intruder_when = first_when + timedelta(seconds=120)
    second = await docket.add(the_task, when=intruder_when, key="dup-args")(
        "intruder-arg", kwarg1="intruder-kwarg"
    )
    assert second.disposition is Disposition.ALREADY_SCHEDULED

    # The persisted task in Redis must still describe the FIRST call.
    persisted = await docket.get_execution("dup-args")
    assert persisted is not None
    assert persisted.args == ("first-arg",), (
        f"intruder add() must not have rewritten the persisted args; "
        f"got: {persisted.args!r}"
    )
    assert persisted.kwargs == {"kwarg1": "first-kwarg"}, (
        f"intruder add() must not have rewritten the persisted kwargs; "
        f"got: {persisted.kwargs!r}"
    )
    # The persisted ``when`` should match the first call's, not the intruder's.
    # Allow a tiny tolerance for serialization round-trip (timestamps are
    # stored as floats then re-parsed via fromisoformat).
    assert abs((persisted.when - first_when).total_seconds()) < 0.001, (
        f"intruder add() must not have rewritten the persisted when; "
        f"expected {first_when.isoformat()}, got: {persisted.when.isoformat()}"
    )


async def test_get_execution_nonexistent_key(docket: Docket):
    """get_execution should return None for non-existent key."""
    execution = await docket.get_execution("nonexistent-key")
    assert execution is None


async def test_get_execution_for_scheduled_task(docket: Docket, the_task: AsyncMock):
    """get_execution should return execution for scheduled task with correct data."""
    docket.register(the_task)

    future = datetime.now(timezone.utc) + timedelta(seconds=60)
    await docket.add(the_task, when=future, key="scheduled-task")(
        "arg1", kwarg1="value1"
    )

    execution = await docket.get_execution("scheduled-task")
    assert execution is not None
    assert execution.key == "scheduled-task"
    assert execution.function == the_task
    assert execution.args == ("arg1",)
    assert execution.kwargs == {"kwarg1": "value1"}


async def test_lookup_follows_the_attempt_and_generation(
    docket: Docket, the_task: AsyncMock
):
    docket.register(the_task)
    retry = Execution(docket, the_task, (), {}, "retry", datetime.now(timezone.utc), 3)
    await docket.schedule(retry)
    lookup = await docket.get_execution("retry")
    assert lookup is not None
    assert lookup.attempt == 3
    assert lookup.generation == 1
    await docket.replace(the_task, key="retry", when=datetime.now(timezone.utc))()
    assert await lookup.is_superseded()


@pytest.fixture
async def replacing_docket(
    docket: Docket, the_task: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> Docket:
    await docket.add(the_task, key="order")("original")
    connect = docket.redis

    @asynccontextmanager
    async def replace_before_next_read() -> AsyncGenerator[RedisClient, None]:
        monkeypatch.setattr(docket, "redis", connect)
        later = datetime.now(timezone.utc) + timedelta(hours=1)
        await docket.replace(the_task, key="order", when=later)("replacement")
        async with connect() as redis:
            yield redis

    @asynccontextmanager
    async def first_read() -> AsyncGenerator[RedisClient, None]:
        monkeypatch.setattr(docket, "redis", replace_before_next_read)
        async with connect() as redis:
            yield redis

    monkeypatch.setattr(docket, "redis", first_read)
    return docket


async def test_lookup_keeps_the_state_of_the_run_it_read(replacing_docket: Docket):
    found = await replacing_docket.get_execution("order")
    assert found is not None
    assert found.args == ("original",)
    assert found.state == ExecutionState.QUEUED
    assert await found.is_superseded()


async def test_lookup_of_a_record_without_counters(docket: Docket, the_task: AsyncMock):
    await docket.add(the_task, key="old")()
    async with docket.redis() as redis:
        await redis.hdel(docket.runs_key("old"), "attempt", "generation")

    lookup = await docket.get_execution("old")
    assert lookup is not None
    assert lookup.attempt == 1
    assert lookup.generation == 0
    assert not await lookup.is_superseded()


async def test_get_execution_for_queued_task(docket: Docket, the_task: AsyncMock):
    """get_execution should return execution for immediate (queued) task."""
    docket.register(the_task)

    await docket.add(the_task, key="immediate-task")("arg1", kwarg1="value1")

    execution = await docket.get_execution("immediate-task")
    assert execution is not None
    assert execution.key == "immediate-task"
    assert execution.function == the_task
    assert execution.args == ("arg1",)
    assert execution.kwargs == {"kwarg1": "value1"}


async def test_get_execution_function_not_registered(
    docket: Docket, the_task: AsyncMock
):
    """get_execution should create placeholder when function not registered in current docket."""
    # Schedule a task with the function registered
    docket.register(the_task)
    await docket.add(the_task, key="task-key")("arg1")

    # Create a new docket instance that doesn't have the task registered
    # (simulates CLI accessing a task without having all functions imported)
    async with Docket(name=docket.name, url=docket.url) as new_docket:
        # Try to get execution without having the function registered
        # Should return execution with placeholder function
        execution = await new_docket.get_execution("task-key")
        assert execution is not None
        assert execution.function.__name__ == "the_task"  # ty: ignore[missing-attribute]
        assert execution.args == ("arg1",)


async def test_get_execution_with_complex_args(docket: Docket, the_task: AsyncMock):
    """get_execution should handle complex args and kwargs."""
    docket.register(the_task)

    complex_arg = {"nested": {"data": [1, 2, 3]}, "key": "value"}
    complex_kwarg = {"items": [{"id": 1}, {"id": 2}]}

    await docket.add(the_task, key="complex-task")(complex_arg, data=complex_kwarg)

    execution = await docket.get_execution("complex-task")
    assert execution is not None
    assert execution.args == (complex_arg,)
    assert execution.kwargs == {"data": complex_kwarg}


async def test_get_execution_claim_check_pattern(docket: Docket, the_task: AsyncMock):
    """Demonstrate the claim check pattern: schedule task, get key, retrieve later."""
    docket.register(the_task)

    # Schedule a task and get the key
    future = datetime.now(timezone.utc) + timedelta(seconds=60)
    original_execution = await docket.add(
        the_task, when=future, key="claim-check-task"
    )("important-data", priority="high")
    task_key = original_execution.key

    # Later, retrieve the execution using just the key
    retrieved_execution = await docket.get_execution(task_key)
    assert retrieved_execution is not None
    assert retrieved_execution.key == task_key
    assert retrieved_execution.function == the_task
    assert retrieved_execution.args == ("important-data",)
    assert retrieved_execution.kwargs == {"priority": "high"}


async def test_get_execution_with_incomplete_data(
    docket: Docket, key_leak_checker: KeyCountChecker
):
    """get_execution should return None when runs hash has incomplete data."""
    # This test manually creates incomplete test data
    runs_key = docket.runs_key("incomplete-task")
    key_leak_checker.add_exemption(runs_key)

    # Manually create runs hash with missing fields
    async with docket.redis() as redis:
        # Only set state, missing function/args/kwargs
        await redis.hset(runs_key, mapping={"state": "scheduled"})

    execution = await docket.get_execution("incomplete-task")
    assert execution is None


async def test_get_execution_with_missing_when(
    docket: Docket, the_task: AsyncMock, key_leak_checker: KeyCountChecker
):
    """get_execution should return None when runs hash is missing when field."""
    import cloudpickle

    docket.register(the_task)

    # This test manually creates incomplete test data
    runs_key = docket.runs_key("no-when-task")
    key_leak_checker.add_exemption(runs_key)

    # Manually create runs hash with function/args/kwargs but no when
    async with docket.redis() as redis:
        await redis.hset(
            runs_key,
            mapping={
                "state": "scheduled",
                "function": "the_task",
                "args": cloudpickle.dumps(()),
                "kwargs": cloudpickle.dumps({}),
                # Missing "when" field
            },
        )

    execution = await docket.get_execution("no-when-task")
    assert execution is None


async def test_get_execution_with_unregistered_function_creates_placeholder(
    docket: Docket,
    key_leak_checker: KeyCountChecker,
):
    """get_execution should create placeholder function when not registered."""
    import cloudpickle

    # This test manually creates incomplete test data
    runs_key = docket.runs_key("unregistered-task")
    key_leak_checker.add_exemption(runs_key)

    # Manually create runs hash with unregistered function
    async with docket.redis() as redis:
        await redis.hset(
            runs_key,
            mapping={
                "state": "scheduled",
                "function": "unknown_function",
                "args": cloudpickle.dumps(("arg1",)),
                "kwargs": cloudpickle.dumps({"key": "value"}),
                "when": str(datetime.now(timezone.utc).timestamp()),
            },
        )

    execution = await docket.get_execution("unregistered-task")
    assert execution is not None
    assert execution.function.__name__ == "unknown_function"  # ty: ignore[missing-attribute]
    assert execution.args == ("arg1",)
    assert execution.kwargs == {"key": "value"}


# Tests for cancellation


async def test_cancelled_state_creates_tombstone(docket: Docket, the_task: AsyncMock):
    """Cancelling a task should create a tombstone with CANCELLED state."""
    docket.register(the_task)

    # Schedule a future task
    future = datetime.now(timezone.utc) + timedelta(seconds=60)
    execution = await docket.add(the_task, when=future, key="task-to-cancel")(
        "arg1", kwarg1="value1"
    )

    # Cancel the task
    await docket.cancel(execution.key)

    # Retrieve execution - should have CANCELLED state
    retrieved = await docket.get_execution(execution.key)
    assert retrieved is not None
    assert retrieved.state == ExecutionState.CANCELLED
    assert retrieved.key == "task-to-cancel"
    assert retrieved.function == the_task
    assert retrieved.args == ("arg1",)
    assert retrieved.kwargs == {"kwarg1": "value1"}


async def test_cancelled_state_respects_ttl(docket: Docket, the_task: AsyncMock):
    """Cancelled task tombstone should have TTL set from execution_ttl."""
    docket.register(the_task)

    # Schedule a task
    future = datetime.now(timezone.utc) + timedelta(seconds=60)
    execution = await docket.add(the_task, when=future, key="ttl-task")("test")

    # Cancel the task
    await docket.cancel(execution.key)

    # Check that the runs hash has TTL set
    async with docket.redis() as redis:
        runs_key = docket.runs_key(execution.key)
        ttl = await redis.ttl(runs_key)

        # TTL should be set (not -1 which means no expiry)
        # Should be close to execution_ttl (default 15 minutes = 900 seconds)
        assert ttl > 0
        assert ttl <= int(docket.execution_ttl.total_seconds())


async def test_cancelled_state_with_ttl_zero(
    docket: Docket, the_task: AsyncMock, make_docket_name: Callable[[], str]
):
    """Cancelled task with execution_ttl=0 should delete tombstone immediately."""
    # Create docket with TTL=0
    async with Docket(
        name=make_docket_name(),
        url=docket.url,
        execution_ttl=timedelta(0),
    ) as zero_ttl_docket:
        zero_ttl_docket.register(the_task)

        # Schedule and cancel a task
        future = datetime.now(timezone.utc) + timedelta(seconds=60)
        execution = await zero_ttl_docket.add(
            the_task, when=future, key="zero-ttl-task"
        )("test")
        await zero_ttl_docket.cancel(execution.key)

        # Tombstone should be deleted immediately
        retrieved = await zero_ttl_docket.get_execution(execution.key)
        assert retrieved is None


async def test_get_execution_after_cancel(docket: Docket, the_task: AsyncMock):
    """get_execution should retrieve cancelled task state."""
    docket.register(the_task)

    # Schedule task
    execution = await docket.add(the_task, key="cancelled-task")("data")

    # Cancel it
    await docket.cancel(execution.key)

    # Should be able to retrieve it with CANCELLED state
    retrieved = await docket.get_execution("cancelled-task")
    assert retrieved is not None
    assert retrieved.state == ExecutionState.CANCELLED
    assert retrieved.key == "cancelled-task"


async def test_replace_does_not_set_cancelled_state(
    docket: Docket, the_task: AsyncMock
):
    """replace() should not create CANCELLED state - it's a replacement, not cancellation."""
    docket.register(the_task)

    # Schedule a task
    future = datetime.now(timezone.utc) + timedelta(seconds=60)
    await docket.add(the_task, when=future, key="replace-task")("original")

    # Replace it
    await docket.replace(the_task, when=future, key="replace-task")("replaced")

    # The new execution should be SCHEDULED, not CANCELLED
    retrieved = await docket.get_execution("replace-task")
    assert retrieved is not None
    assert retrieved.state == ExecutionState.SCHEDULED
    assert retrieved.args == ("replaced",)  # New args


async def test_cancellation_idempotent_with_tombstone(
    docket: Docket, the_task: AsyncMock
):
    """Cancelling twice should be idempotent - second cancel sees the tombstone."""
    docket.register(the_task)

    # Schedule a task
    future = datetime.now(timezone.utc) + timedelta(seconds=60)
    execution = await docket.add(the_task, when=future, key="idempotent-task")("test")

    # Cancel it twice - both should succeed
    await docket.cancel(execution.key)
    await docket.cancel(execution.key)  # Should be no-op

    # Should still have CANCELLED tombstone
    retrieved = await docket.get_execution(execution.key)
    assert retrieved is not None
    assert retrieved.state == ExecutionState.CANCELLED
