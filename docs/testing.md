# Testing with Docket

Testing background tasks shouldn't mean spinning up a whole Redis stack just to run a unit test. Docket lets you call tasks directly as plain async functions, run full worker loops in-process with an in-memory backend, or point the exact same tests at a real Redis server. (The examples below use `pydocket` and `pytest`.)

## Using In-Memory Backend (No Redis Required)

For fast, isolated tests without a Redis server, use the `memory://` backend powered by [burner-redis](https://github.com/prefectlabs/burner-redis). It's a standard dependency of `pydocket`, so there's nothing extra to install.

### Usage

Use the `memory://` URL scheme to enable the in-memory backend:

```python
from docket import Docket

async with Docket(name="test-docket", url="memory://test") as docket:
    # Use docket normally - all operations are in-memory
    docket.register(my_task)
    await docket.add(my_task)("arg")
```

### Multiple In-Memory Dockets

You can run multiple independent in-memory dockets simultaneously by using different URLs:

```python
async with (
    Docket(name="service-a", url="memory://service-a") as docket_a,
    Docket(name="service-b", url="memory://service-b") as docket_b,
):
    # Each docket has its own isolated in-memory data
    await docket_a.add(task_a)()
    await docket_b.add(task_b)()
```

### Limitations

The in-memory backend differs from real Redis in a few ways:

- **Single process only** - Cannot distribute work across multiple processes, machines, or workers written in other languages
- **Data is ephemeral** - Lost when the process exits
- **Performance may differ** - Timing-sensitive tests may behave differently
- **Async polling behavior** - Uses non-blocking reads with manual sleeps for proper asyncio integration

For integration tests, multi-process setups, or cross-language tests (for example, Python producers with Rust workers), use a real Redis instance.

## Testing Tasks as Simple Functions

Often you don't even need a worker to test a task. Docket tasks are just `async` Python functions, so you can call them directly and hand them whatever test doubles you like for their dependencies:

```python
from unittest.mock import AsyncMock

from docket import CurrentDocket, Docket, Retry

async def process_order(
    order_id: int,
    docket: Docket = CurrentDocket(),
    retry: Retry = Retry(attempts=3)
) -> None:
    # Your task logic here
    order = await fetch_order(order_id)
    await charge_payment(order)
    await docket.add(send_confirmation)(order_id)

async def test_process_order_logic() -> None:
    """Test the task logic without running a worker."""
    mock_docket = AsyncMock()

    # Call the task directly with test parameters
    await process_order(
        order_id=123,
        docket=mock_docket,
        retry=Retry(attempts=1)
    )

    # Verify the task scheduled follow-up work
    mock_docket.add.assert_called_once()
```

Direct calls are fast and easy for business logic; reach for a `Docket` and `Worker` when you want to test scheduling, retries, concurrency limits, or cancellation.

## Testing with Pytest Fixtures

For end-to-end tests (the style Docket's own test suite uses), set up a pair of pytest fixtures with a unique docket name per test and snappy polling intervals:

### Basic Fixture Setup

```python
from collections.abc import AsyncGenerator
from datetime import timedelta
from uuid import uuid4

import pytest

from docket import Docket, Worker

@pytest.fixture
async def test_docket() -> AsyncGenerator[Docket, None]:
    """Create an isolated test docket and clear it on teardown."""
    name = f"test-{uuid4()}"
    # Use memory:// for fast unit tests, or swap in a redis:// URL for real Redis
    async with Docket(name=name, url=f"memory://{name}") as docket:
        yield docket
        await docket.clear()

@pytest.fixture
async def test_worker(test_docket: Docket) -> AsyncGenerator[Worker, None]:
    """Create a test worker with fast polling for quick tests."""
    async with Worker(
        test_docket,
        minimum_check_interval=timedelta(milliseconds=5),
        scheduling_resolution=timedelta(milliseconds=5),
    ) as worker:
        yield worker
```

### Using Fixtures in Tests

With those two fixtures in place, a full end-to-end task test is only a few lines:

```python
async def send_notification(user_id: int, message: str) -> None:
    """Example task for testing."""
    print(f"Sending '{message}' to user {user_id}")

async def test_task_execution(test_docket: Docket, test_worker: Worker) -> None:
    """Test that tasks execute with correct arguments."""
    test_docket.register(send_notification)
    await test_docket.add(send_notification)(123, "Welcome!")

    await test_worker.run_until_finished()

    # Verify by checking side effects or using test doubles
```

## Running Until Finished

For tests and batch processing, use [`run_until_finished()`](api-reference.md#docket.Worker.run_until_finished) to process all pending tasks then stop:

```python
async def test_order_processing(test_docket: Docket, test_worker: Worker) -> None:
    """Test order processing workflow."""
    test_docket.register(process_order)
    test_docket.register(send_confirmation)
    test_docket.register(update_inventory)

    # Schedule some work
    await test_docket.add(process_order)(order_id=123)
    await test_docket.add(send_confirmation)(order_id=123)
    await test_docket.add(update_inventory)(product_id=456)

    # Process all pending tasks
    await test_worker.run_until_finished()

    # Now verify results
    assert order_is_processed(123)
    assert confirmation_was_sent(123)
    assert inventory_was_updated(456)
```

This works well for testing workflows where you need to ensure all tasks complete before making assertions.

### Testing Task Registration

Test that tasks are properly registered and can be called by name:

```python
async def test_task_registration_by_name(test_docket: Docket, test_worker: Worker) -> None:
    """Test executing tasks by string name."""
    async def example_task(data: str) -> None:
        print(f"Processing: {data}")

    test_docket.register(example_task)

    # Execute by name instead of function reference
    await test_docket.add("example_task")("test data")

    await test_worker.run_until_finished()

    # Verify by checking side effects or logs
```

## Controlling Perpetual Tasks

Perpetual tasks usually reschedule themselves on completion, so unless they cancel themselves a worker running them via `run_until_finished()` will not finish — there is more work in the queue. Use [`run_at_most()`](api-reference.md#docket.Worker.run_at_most) to bound iterations per task key for testing:

```python
async def test_perpetual_monitoring(test_docket: Docket, test_worker: Worker) -> None:
    """Test perpetual task monitoring."""
    test_docket.register(health_check_service)
    test_docket.register(process_data)
    test_docket.register(send_reports)

    # This would normally run forever
    health_check = await test_docket.add(health_check_service)(
        "https://api.example.com"
    )

    # Also schedule some regular tasks
    await test_docket.add(process_data)(dataset="test")
    await test_docket.add(send_reports)()

    # Let health check run 3 times, everything else runs to completion
    await test_worker.run_at_most({health_check.key: 3})

    # Verify the health check ran the expected number of times
    assert health_check_call_count == 3
```

The [`run_at_most()`](api-reference.md#docket.Worker.run_at_most) method takes a dictionary mapping task keys to maximum execution counts. A task added without a `key` gets a new UUID as its key, so take the key from the `Execution` that `add()` returns. Tasks whose keys are not in the dictionary run to completion as normal.

## Testing Self-Perpetuating Chains

For tasks that create chains of future work, you can control the chain length:

```python
async def test_batch_processing_chain(test_docket: Docket, test_worker: Worker) -> None:
    """Test batch processing chains."""
    test_docket.register(process_batch)

    # This creates a chain: batch 1 -> batch 2 -> batch 3
    await test_docket.add(process_batch, key="batch-job")(batch_id=1, total_batches=3)

    # Let this specific key run 3 times (for 3 batches)
    await test_worker.run_at_most({"batch-job": 3})

    # Verify all batches were processed
    assert all_batches_processed([1, 2, 3])
```

You can use task keys in [`run_at_most()`](api-reference.md#docket.Worker.run_at_most) to control specific task instances rather than all tasks of a given type.

## Testing Task Scheduling

Test that tasks are scheduled correctly without running them:

```python
from datetime import datetime, timedelta, timezone

async def test_scheduling_logic(test_docket: Docket) -> None:
    """Test task scheduling without execution."""
    test_docket.register(send_reminder)

    # Schedule some tasks
    future_time = datetime.now(timezone.utc) + timedelta(hours=1)
    await test_docket.add(send_reminder, when=future_time, key="reminder-123")(
        customer_id=123,
        message="Your subscription expires soon"
    )

    # Check that task was scheduled (but not executed)
    snapshot = await test_docket.snapshot()

    assert len(snapshot.future) == 1
    assert len(snapshot.running) == 0
    assert snapshot.future[0].key == "reminder-123"
    assert snapshot.future[0].function.__name__ == "send_reminder"
```

## Integration Testing with Real Redis

To run the same tests against a real Redis server, swap the `url` in `test_docket` from `memory://` to a `redis://` URL (a dedicated database index like `/1` keeps test keys out of your default database, and `await docket.clear()` cleans up after each test):

```python
from collections.abc import AsyncGenerator
from uuid import uuid4

import pytest

from docket import Docket, Worker

@pytest.fixture
async def test_docket() -> AsyncGenerator[Docket, None]:
    test_name = f"test-{uuid4()}"

    async with Docket(name=test_name, url="redis://localhost:6379/1") as docket:
        yield docket
        await docket.clear()

async def test_full_workflow(test_docket: Docket) -> None:
    test_docket.register(process_order)
    test_docket.register(send_confirmation)

    await test_docket.add(process_order)(order_id=123)

    async with Worker(test_docket) as worker:
        await worker.run_until_finished()

    # Verify against real external systems
    assert order_exists_in_database(123)
    assert email_was_sent_to_customer(123)
```

## Testing Guidelines

### Use Descriptive Task Keys

Use meaningful task keys in tests to make debugging easier:

```python
from uuid import uuid4

# Good: Clear what this task represents
await test_docket.add(process_order, key=f"test-order-{order_id}")(order_id)

# Less clear: Generic key doesn't help with debugging
await test_docket.add(process_order, key=f"task-{uuid4()}")(order_id)
```

### Test Error Scenarios

Always test what happens when tasks fail:

```python
from unittest import mock

async def test_order_processing_failure(test_docket: Docket, test_worker: Worker) -> None:
    """Test error handling in order processing."""
    test_docket.register(process_order)

    # Simulate a failing external service
    with mock.patch("external_service.process_payment", side_effect=PaymentError):
        await test_docket.add(process_order)(order_id=123)

        await test_worker.run_until_finished()

        # Verify error handling
        assert order_status(123) == "payment_failed"
        assert error_notification_sent()
```

### Test Idempotency

`docket.add(..., key=key)` is a no-op when a task with that key is already scheduled or running: it keeps the first call's arguments and returns `Disposition.ALREADY_SCHEDULED`. Use `docket.replace(..., key=key)` when you want a newer call to overwrite the existing one.

`snapshot.future` holds both future-scheduled tasks and immediate tasks that no worker has claimed yet, so you can inspect either before starting a worker:

```python
from docket import Disposition, Docket

async def test_idempotent_scheduling(test_docket: Docket) -> None:
    """Test that add() keeps the first call and replace() overwrites it."""
    test_docket.register(send_notification)
    key = "notification-123"

    first = await test_docket.add(send_notification, key=key)(123, "message1")
    duplicate = await test_docket.add(send_notification, key=key)(123, "message2")

    assert first.disposition is Disposition.SCHEDULED
    assert duplicate.disposition is Disposition.ALREADY_SCHEDULED

    snapshot = await test_docket.snapshot()
    assert len(snapshot.future) == 1
    assert snapshot.future[0].key == key
    assert snapshot.future[0].args == (123, "message1")

    # Use replace() when you want the new arguments to win
    await test_docket.replace(send_notification, key=key)(123, "message2")
    snapshot = await test_docket.snapshot()
    assert len(snapshot.future) == 1
    assert snapshot.future[0].args == (123, "message2")
```

### Test Timing-Sensitive Logic

`run_until_finished()` also waits for tasks scheduled in the future, and runs each one when it comes due. To test what happens before a task's scheduled time, make your assertions before you run the worker. Keep the delays short, since the test waits for them:

```python
from datetime import datetime, timedelta, timezone

async def test_scheduled_task_timing(test_docket: Docket, test_worker: Worker) -> None:
    """Test timing-sensitive task scheduling."""
    test_docket.register(send_reminder)
    future_time = datetime.now(timezone.utc) + timedelta(seconds=1)

    await test_docket.add(send_reminder, when=future_time)(customer_id=123)

    # Before the worker runs, the task waits on the docket
    snapshot = await test_docket.snapshot()
    assert len(snapshot.future) == 1
    assert not reminder_was_sent(123)

    # This waits until the task is due, then runs it
    await test_worker.run_until_finished()

    assert reminder_was_sent(123)
    assert datetime.now(timezone.utc) >= future_time
```
