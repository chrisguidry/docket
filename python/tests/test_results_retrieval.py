"""Tests for result retrieval, waiting, TTL, and concurrent operations."""

import asyncio
from contextlib import aclosing
from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable
from unittest.mock import AsyncMock, Mock, patch

import pytest

from docket import Docket, Worker
from docket.execution import Execution, ExecutionState
from tests.test_get_result_cancellation import wait_for_subscriber


async def test_get_result_waits_for_completion(docket: Docket, worker: Worker):
    """Test that get_result waits for execution to complete."""
    result_value = 123

    async def slow_task() -> int:
        await asyncio.sleep(0.1)
        return result_value

    docket.register(slow_task)
    execution = await docket.add(slow_task)()

    # Start worker in background
    worker_task = asyncio.create_task(worker.run_until_finished())

    # get_result should wait for completion
    result = await execution.get_result()
    assert result == result_value

    await worker_task


async def test_get_result_when_task_finishes_while_subscribing(
    docket: Docket, worker: Worker, monkeypatch: pytest.MonkeyPatch
):
    """Test that get_result returns when the task finishes right after subscribe() reads its state."""

    async def returns_value() -> int:
        return 42

    docket.register(returns_value)
    execution = await docket.add(returns_value)()

    # get_result() waits on subscribe(), which calls sync() to read the task's
    # state.  This wrapper restores the real sync(), does that read, and then
    # runs the worker, so the task finishes right after the read.  Timing alone
    # cannot put the finish there on every run.
    async def sync_then_finish_task() -> None:
        monkeypatch.undo()
        await execution.sync()
        await worker.run_until_finished()

    monkeypatch.setattr(execution, "sync", sync_then_finish_task)

    result = await execution.get_result(timeout=timedelta(seconds=5))
    assert result == 42


async def test_get_result_timeout(docket: Docket, worker: Worker):
    """Test that get_result respects timeout."""
    event = asyncio.Event()  # Never set, simulates hung task

    async def hung_task():
        await event.wait()

    docket.register(hung_task)
    execution = await docket.add(hung_task)()

    # Start worker in background
    worker_task = asyncio.create_task(worker.run_until_finished())

    # get_result should timeout
    deadline = datetime.now(timezone.utc) + timedelta(seconds=1)
    with pytest.raises(TimeoutError):
        await execution.get_result(deadline=deadline)

    # Let the task complete so worker can finish
    event.set()
    await worker_task


async def test_multiple_concurrent_get_result_calls(docket: Docket, worker: Worker):
    """Test that multiple concurrent get_result calls work correctly."""
    result_value = 999

    async def returns_value() -> int:
        await asyncio.sleep(0.05)
        return result_value

    docket.register(returns_value)
    execution = await docket.add(returns_value)()

    # Start worker in background
    worker_task = asyncio.create_task(worker.run_until_finished())

    # Multiple concurrent get_result calls
    results = await asyncio.gather(
        execution.get_result(),
        execution.get_result(),
        execution.get_result(),
    )

    # All should return the same result
    assert all(r == result_value for r in results)

    await worker_task


async def test_get_result_on_already_completed_task(docket: Docket, worker: Worker):
    """Test get_result on an already completed task."""
    result_value = 555

    async def returns_value() -> int:
        return result_value

    docket.register(returns_value)
    execution = await docket.add(returns_value)()
    await worker.run_until_finished()

    # Wait for completion
    await execution.sync()
    assert execution.state == ExecutionState.COMPLETED

    # get_result should return immediately
    result = await execution.get_result()
    assert result == result_value


async def test_get_result_on_already_failed_task(docket: Docket, worker: Worker):
    """Test get_result on an already failed task."""

    async def raises_error() -> int:
        raise ValueError("test error")

    docket.register(raises_error)
    execution = await docket.add(raises_error)()
    await worker.run_until_finished()

    # Wait for failure
    await execution.sync()
    assert execution.state == ExecutionState.FAILED

    # get_result should raise immediately
    with pytest.raises(ValueError):
        await execution.get_result()


async def first_state(execution: Execution) -> ExecutionState:
    """Return the state in the first event that ``subscribe()`` yields."""
    async with aclosing(execution.subscribe()) as events:
        event = await anext(events)
    assert event["type"] == "state"
    return event["state"]


@pytest.mark.parametrize(
    "read, expected",
    [
        pytest.param(Execution.get_result, 42, id="get_result"),
        pytest.param(first_state, ExecutionState.COMPLETED, id="subscribe"),
    ],
)
async def test_reading_a_finished_task_opens_no_pubsub_connection(
    docket: Docket,
    worker: Worker,
    monkeypatch: pytest.MonkeyPatch,
    read: Callable[[Execution], Awaitable[Any]],
    expected: Any,
):
    """Test that get_result() and subscribe() read a finished task without pub/sub.

    Each pub/sub connection is one more Redis connection, from a pool that the
    URL's ``max_connections`` can fill.  A finished task needs no real-time
    updates, so reading it must not open a connection or fail when the pool is
    full.
    """

    async def returns_value() -> int:
        return 42

    docket.register(returns_value)
    execution = await docket.add(returns_value)()
    await worker.run_until_finished()

    subscription = Mock(wraps=docket._subscription)
    monkeypatch.setattr(docket, "_subscription", subscription)
    assert await read(execution) == expected
    subscription.assert_not_called()


async def test_get_result_with_expired_timeout(docket: Docket):
    """Test that get_result raises immediately if timeout already expired."""
    # Create execution in non-terminal state
    execution = Execution(
        docket, AsyncMock(), (), {}, "test-key", datetime.now(timezone.utc), 1
    )
    execution.state = ExecutionState.RUNNING

    # Set deadline to 1 second in the past
    deadline = datetime.now(timezone.utc) - timedelta(seconds=1)

    # Should raise TimeoutError immediately without waiting
    with pytest.raises(TimeoutError) as exc_info:
        await execution.get_result(deadline=deadline)

    assert "Timeout waiting for execution" in str(exc_info.value)


async def test_get_result_failed_task_without_result_key(docket: Docket):
    """Test get_result on failed task without stored exception."""
    # Create execution in FAILED state without result_key
    execution = Execution(
        docket, AsyncMock(), (), {}, "test-key", datetime.now(timezone.utc), 1
    )
    execution.state = ExecutionState.FAILED
    execution.error = "Something went wrong"
    execution.result_key = None  # No exception stored

    # Should raise generic Exception with error message
    with pytest.raises(Exception) as exc_info:
        await execution.get_result()

    assert str(exc_info.value) == "Something went wrong"


async def test_get_result_with_malformed_result_data(docket: Docket, worker: Worker):
    """Test get_result gracefully handles malformed result data."""

    async def returns_value() -> int:
        return 123

    docket.register(returns_value)
    execution = await docket.add(returns_value)()
    await worker.run_until_finished()

    # Verify execution completed
    await execution.sync()
    assert execution.state == ExecutionState.COMPLETED
    assert execution.result_key is not None

    # Mock result_storage.get() to return data without "data" field
    mock_result = {"some_field": "but_no_data"}
    with patch.object(
        docket.result_storage, "get", return_value=mock_result
    ) as mock_get:
        result = await execution.get_result()

    # Should return None when data field is missing
    assert result is None
    mock_get.assert_called_once_with(execution.result_key)


async def test_get_result_failed_task_with_missing_exception_data(
    docket: Docket, worker: Worker
):
    """Test get_result on failed task when exception data is missing from storage."""

    async def raises_error() -> int:
        raise ValueError("test error")

    docket.register(raises_error)
    execution = await docket.add(raises_error)()
    await worker.run_until_finished()

    # Verify execution failed with result_key
    await execution.sync()
    assert execution.state == ExecutionState.FAILED
    assert execution.result_key is not None

    # Mock result_storage.get() to return None (exception data missing)
    with patch.object(docket.result_storage, "get", return_value=None):
        # Should fall back to generic error with error message
        with pytest.raises(Exception) as exc_info:
            await execution.get_result()

    # Should use the error message from execution.error
    assert "test error" in str(exc_info.value)


async def test_get_result_with_timeout_timedelta(docket: Docket, worker: Worker):
    """Test get_result using timeout parameter (timedelta)."""

    async def returns_value() -> int:
        return 42

    docket.register(returns_value)
    execution = await docket.add(returns_value)()
    await worker.run_until_finished()

    result = await execution.get_result(timeout=timedelta(seconds=1))
    assert result == 42


async def test_get_result_with_deadline_datetime(docket: Docket, worker: Worker):
    """Test get_result using deadline parameter (datetime)."""

    async def returns_value() -> int:
        return 42

    docket.register(returns_value)
    execution = await docket.add(returns_value)()
    await worker.run_until_finished()

    deadline = datetime.now(timezone.utc) + timedelta(seconds=1)
    result = await execution.get_result(deadline=deadline)
    assert result == 42


async def test_get_result_with_both_timeout_and_deadline_raises(
    docket: Docket,
):
    """Test that specifying both timeout and deadline raises ValueError."""
    execution = Execution(
        docket, AsyncMock(), (), {}, "test-key", datetime.now(timezone.utc), 1
    )
    execution.state = ExecutionState.COMPLETED

    with pytest.raises(ValueError) as exc_info:
        await execution.get_result(
            timeout=timedelta(seconds=1),
            deadline=datetime.now(timezone.utc) + timedelta(seconds=1),
        )

    assert "Cannot specify both timeout and deadline" in str(exc_info.value)


async def test_get_result_timeout_on_pending_task(docket: Docket, worker: Worker):
    """Test get_result with timeout (timedelta) on pending task."""
    event = asyncio.Event()

    async def waits_forever() -> int:
        await event.wait()
        return 42

    docket.register(waits_forever)
    execution = await docket.add(waits_forever)()

    worker_task = asyncio.create_task(worker.run_until_finished())

    with pytest.raises(TimeoutError):
        await execution.get_result(timeout=timedelta(seconds=0.1))

    event.set()
    await worker_task


@pytest.mark.parametrize("run", [0, 1], ids=["original", "replacement"])
async def test_a_waiter_on_either_run_gets_the_replacements_result(
    docket: Docket, worker: Worker, now: Callable[[], datetime], run: int
):
    started = asyncio.Event()
    finish = asyncio.Event()

    async def first() -> str:
        started.set()
        await asyncio.wait_for(finish.wait(), timeout=10)
        return "first"

    async def replacement() -> str:
        return "replacement"

    original = await docket.add(first, key="swapped")()
    running = asyncio.create_task(worker.run_until_finished())
    await asyncio.wait_for(started.wait(), timeout=5)
    successor = await docket.replace(
        replacement, now() + timedelta(seconds=1), "swapped"
    )()
    execution = (original, successor)[run]
    waiting = asyncio.create_task(execution.get_result(timeout=timedelta(seconds=10)))
    await wait_for_subscriber(docket, execution.key)
    finish.set()
    await asyncio.wait_for(running, timeout=10)

    assert await waiting == "replacement"
