# Getting Started

This guide walks through Python (`pydocket`). For Rust, see the
[`docket-rs` README](https://github.com/chrisguidry/docket/blob/main/rust/docket/README.md)
and [docs.rs/docket-rs](https://docs.rs/docket-rs).

## Installation

Docket is [available on PyPI](https://pypi.org/project/pydocket/) under the package name
`pydocket`. It targets Python 3.11 or above.

With [`uv`](https://docs.astral.sh/uv/):

```bash
uv pip install pydocket

# or

uv add pydocket
```

With `pip`:

```bash
pip install pydocket
```

You'll also need [Redis](https://redis.io/) 6.2 or later, or [Valkey](https://valkey.io/) 8.0 or later. `pydocket` is tested in CI with Redis 6.2 and 8.10 (standalone, Cluster, ACLs, and credential providers) and Valkey 8.0 and 9.1 (including ACLs).

To try docket without setting up Redis, you can use the in-memory backend — see [Testing with Docket](testing.md) for details.

## Your First Docket

Each `Docket` should have a name that will be shared across your system, like the name
of a topic or queue. By default this is `"docket"`. You can run multiple separate
dockets on a single Redis server as long as they have different names.

```python
from datetime import datetime, timedelta, timezone
from docket import Docket

async def send_welcome_email(customer_id: int, name: str) -> None:
    print(f"Welcome, {name}! (customer {customer_id})")

async with Docket(name="emails", url="redis://localhost:6379/0") as docket:
    # Schedule immediate work
    await docket.add(send_welcome_email)(12345, "Alice")

    # Schedule future work
    tomorrow = datetime.now(timezone.utc) + timedelta(days=1)
    await docket.add(send_welcome_email, when=tomorrow)(67890, "Bob")
```

The `name` and `url` together represent a single shared docket of work across all your
system. Different services can schedule work on the same docket as long as they use the same connection details.

## Understanding Task Keys

Every task gets a unique identifier called a `key`. By default, Docket generates random UUIDs for these keys, which works well for most use cases since each task execution is truly independent work.

```python
async def send_notification(user_id: int, message: str) -> None:
    print(f"Sending to user {user_id}: {message}")

async with Docket() as docket:
    # Each of these gets a random key and will execute independently
    await docket.add(send_notification)(123, "Welcome!")
    await docket.add(send_notification)(456, "Your order shipped")
    await docket.add(send_notification)(123, "Thank you for your purchase")
```

Sometimes though, you want to control whether multiple tasks represent the same logical work. For example, if a user clicks "process my order" multiple times, you probably only want to process that order once.

Custom keys make scheduling idempotent. While a key has an active run—scheduled, queued, parked behind a concurrency limit, or running—a second `add()` with that key keeps the existing schedule and arguments and returns an execution with `disposition` set to `Disposition.ALREADY_SCHEDULED`. Once the task reaches a terminal state (`COMPLETED`, `FAILED`, or `CANCELLED`), the key can be scheduled again.

```python
async def process_order(order_id: int) -> None:
    print(f"Processing order {order_id}")

async with Docket() as docket:
    key = f"process-order-{12345}"
    await docket.add(process_order, key=key)(12345)
    await docket.add(process_order, key=key)(12345)  # No-op while the key is active
```

If you need to confirm whether your call actually placed a task or was a no-op (for audit logs, dead-man switches, or any handoff where safety matters), inspect the returned execution's `disposition`:

```python
from docket import Disposition

execution = await docket.add(process_order, key=key)(12345)

if execution.disposition is Disposition.SCHEDULED:
    log.info("handoff confirmed", key=execution.key)
elif execution.disposition is Disposition.ALREADY_SCHEDULED:
    log.info("duplicate handoff, prior schedule preserved", key=execution.key)
elif execution.disposition is Disposition.STRUCK:
    log.warning("blocked by a strike rule", key=execution.key)
```

This is especially valuable for web APIs where client retries or network issues might cause the same request to arrive multiple times:

```python
@app.post("/orders/{order_id}/process")
async def api_process_order(order_id: int):
    # Even if this endpoint gets called multiple times, only one task is scheduled
    key = f"process-order-{order_id}"
    await docket.add(process_order, key=key)(order_id)
    return {"status": "scheduled"}
```

Custom keys also let you update or remove scheduled work with `replace()` and `cancel()`.

`docket.replace()` overwrites a scheduled, queued, or concurrency-parked task with new timing and arguments. If a previous run with that key is already running, `replace()` does not cancel it—it supersedes that run (bumping the key's generation so the older run's ending or retries won't overwrite the replacement or announce completion for the key) and schedules the new run.

```python
key = f"reminder-{customer_id}"

# Schedule a reminder for next week
next_week = datetime.now(timezone.utc) + timedelta(days=7)
await docket.add(send_reminder, when=next_week, key=key)(
    customer_id, "Your trial expires soon"
)

# Customer upgrades - move reminder to next month instead
next_month = datetime.now(timezone.utc) + timedelta(days=30)
await docket.replace(send_reminder, when=next_month, key=key)(
    customer_id, "Thanks for upgrading!"
)

# Customer cancels - remove reminder entirely
await docket.cancel(key)
```

`docket.cancel(key)` removes a queued or scheduled task atomically and publishes a cancellation signal so each worker that receives it tries to stop every run currently executing under that key, including an older run that a replacement superseded. A run may finish before the signal arrives.

When you're scheduling many tasks at once, `add_many` and `replace_many`
send the whole batch to Redis in a single pipelined round-trip instead of
one round-trip per task:

```python
await docket.add_many(
    docket.call(send_notification)(user_id, "Welcome!")
    for user_id in new_user_ids
)
```

`cancel_many` does the same for a batch of keys to cancel.  See [Batch Scheduling](task-patterns.md#batch-scheduling-with-add_many-and-replace_many) for the details.

## Running Tasks: Workers

Tasks don't execute automatically - you need workers to process them. A worker connects to the same docket and continuously pulls tasks from the queue.

```python
from docket import Docket, Worker

async def process_order(order_id: int) -> None:
    print(f"Processing order {order_id}")

async def send_notification(message: str) -> None:
    print(f"Notification: {message}")

async with Docket() as docket:
    # Register tasks so workers know about them
    docket.register(process_order)
    docket.register(send_notification)

    async with Worker(docket) as worker:
        await worker.run_forever()  # Process tasks until interrupted
```

For production deployments, you'll typically run workers via the CLI:

```python
# In tasks.py
async def process_order(order_id: int) -> None:
    print(f"Processing order {order_id}")

async def send_notification(message: str) -> None:
    print(f"Notification: {message}")

tasks = [process_order, send_notification]
```

```bash
docket worker --tasks tasks:tasks --concurrency 5
```

(`python -m docket worker` runs the same CLI if `docket` is not on your `PATH`.)

Workers automatically handle concurrency (processing multiple tasks simultaneously), retries on failure, and graceful shutdown. By default, a worker processes up to 10 tasks concurrently.

For local development, add `--reload` to restart the worker when Python files
change under the current directory. Run the command from your project root.

```bash
docket worker --tasks tasks:tasks --reload
```

The reloader keeps watching if the worker fails to start, so saving a fix
starts it again. On a file change or shutdown, the reloader gives the worker
five seconds to finish active tasks before forcibly stopping it. This applies
when you press Ctrl+C or send SIGTERM. Interrupted tasks can remain pending in
Redis until they become eligible for redelivery.

The `--reload` and `--until-finished` options are mutually exclusive.

## Basic Error Handling

By default, if a task fails (raises an exception), Docket will log the error and mark the task as failed in its OpenTelemetry traces. The task won't be retried and the worker will move on to the next task.

For tasks that might fail due to transient issues, you can configure automatic retries:

```python
from docket import Retry

async def flaky_api_call(
    url: str,
    retry: Retry = Retry(attempts=3, delay=timedelta(seconds=5))
) -> None:
    # This will retry up to 3 times with 5 seconds between each attempt
    response = await http_client.get(url)
    if response.status_code != 200:
        raise Exception(f"API returned {response.status_code}")

    print(f"Success on attempt {retry.attempt}")
```

Tasks use a dependency injection pattern similar to FastAPI. The `Retry` dependency tells Docket how to handle failures for that specific task. Each retry runs the entire task function again from the start, so any side effects that ran before the exception can happen again.

## Worker Configuration

Workers handle task delivery guarantees and fault tolerance. By default, workers process up to 10 tasks simultaneously, which you can adjust with the `concurrency=` parameter or `--concurrency` CLI option.

While a task runs, its worker periodically renews its lease in Redis (four times per `redelivery_timeout`). If a worker crashes or stops renewing leases, another worker picks up the task after `redelivery_timeout` elapses (5 minutes by default). `redelivery_timeout` controls failover time, not how long a task is allowed to run—for a runtime cap, use `Timeout`.

Docket provides at-least-once delivery semantics, meaning tasks may be delivered more than once if workers crash, so design your tasks to be idempotent when possible.

## Task Observability

Docket automatically tracks task execution state and provides tools for monitoring long-running tasks.

### Execution State

Every task transitions through well-defined states (SCHEDULED → QUEUED → RUNNING → COMPLETED/FAILED) that you can query at any time:

```python
execution = await docket.add(process_order)(order_id=12345)

# Check the current state
await execution.sync()
print(f"Task state: {execution.state}")
```

### Progress Reporting

Long-running tasks can report their progress to provide visibility:

```python
from docket import Progress

async def import_records(
    file_path: str,
    progress: Progress = Progress()
) -> None:
    records = await load_records(file_path)
    await progress.set_total(len(records))

    for record in records:
        await process_record(record)
        await progress.increment()
```

Progress updates are published in real-time via Redis pub/sub and can be monitored with the `docket watch` CLI command or programmatically.

### Task Results

Tasks can return values that are automatically persisted and retrievable:

```python
async def calculate_total(order_id: int) -> float:
    items = await fetch_order_items(order_id)
    return sum(item.price for item in items)

# Schedule and retrieve the result
execution = await docket.add(calculate_total)(order_id=12345)
total = await execution.get_result()  # Waits for completion if needed
print(f"Order total: ${total:.2f}")
```

For detailed information on state tracking, progress monitoring, result retrieval, and CLI monitoring tools, see [Task Observability](observability.md).

## What's Next?

- **[Task Behaviors](task-behaviors.md)** - `Perpetual` and `Cron` schedules, retries, timeouts, progress reporting, concurrency control, cooldown, debounce, and `RateLimit`
- **[Dependency Injection](dependency-injection.md)** - Access current docket, custom dependencies, shared resources
- **[Testing with Docket](testing.md)** - In-memory backend and testing utilities for unit and integration tests
- **[Task Design Patterns](task-patterns.md)** - Find & flood, task scattering, logging, and task chains
- **[Task Observability](observability.md)** - State tracking, progress monitoring, results, and CLI watch
- **[Docket in Production](production.md)** - Worker configuration, Redis connections, monitoring, and striking
- **[API Reference](api-reference.md)** - Complete documentation of all classes and methods

## A Note on Security

Docket uses `cloudpickle` to serialize task functions and their arguments. This allows passing nearly any Python object as task arguments, but also means deserializing arguments can execute arbitrary code. Only schedule tasks from trusted sources in your system. A worker that cannot import a module or class that a task's arguments need, including a module that an argument's `__setstate__` imports, leaves the task for another worker: the redelivery sweep hands it out again after the worker's redelivery timeout, so a worker that has that module runs it. Arguments that cannot be unpickled for any other reason fail the run with the unpickling error, without calling the task, and `Retry` and `Perpetual` treat that run as they treat any failed run.
