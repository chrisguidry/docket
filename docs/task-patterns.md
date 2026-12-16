# Task Design Patterns

Background queues shine once you start composing small tasks into bigger shapes. The patterns below cover the ones Docket was built around, from find-and-flood batching and time-scattered jobs to multi-step task chains.

## Find & Flood Pattern

A common perpetual task pattern is "find & flood" - a single perpetual task that periodically discovers work to do, then creates many smaller tasks to handle the actual work:

```python
from docket import CurrentDocket, Perpetual

async def find_pending_orders(
    docket: Docket = CurrentDocket(),
    perpetual: Perpetual = Perpetual(every=timedelta(minutes=1))
) -> None:
    # Find all orders that need processing
    pending_orders = await database.fetch_pending_orders()

    # Flood the queue with individual processing tasks
    for order in pending_orders:
        await docket.add(process_single_order)(order.id)

    print(f"Queued {len(pending_orders)} orders for processing")

async def process_single_order(order_id: int) -> None:
    # Handle one specific order
    await process_order_payment(order_id)
    await update_inventory(order_id)
    await send_confirmation_email(order_id)
```

Separating discovery from execution keeps the perpetual task quick and lightweight while spreading the real work across your worker fleet. Once discovery starts returning hundreds of items, swap the loop for `add_many` below so you don't pay a Redis round-trip per task.

## Batch Scheduling with add_many and replace_many

Scheduling in a loop costs one Redis round-trip per task, which adds up
quickly when flooding hundreds of tasks from a hot code path. The batch
methods collapse the whole fan-out into a single pipelined round-trip:

```python
from docket import CurrentDocket, Docket

async def find_pending_orders(docket: Docket = CurrentDocket()) -> None:
    pending_orders = await database.fetch_pending_orders()

    await docket.add_many(
        docket.call(process_single_order)(order.id)
        for order in pending_orders
    )
```

`docket.call(...)` mirrors the currying of `docket.add(...)` — the same
`when` and `key` parameters, the same argument type-checking — but returns a
`TaskCall` spec instead of scheduling anything. Passing a batch of specs to
`add_many` (or `replace_many`) schedules them all in one round-trip and
returns one `Execution` per call, in order.

Per-task semantics are exactly the single-call semantics: each task is
individually checked against the strike list, deduplicated by key, and
scheduled atomically. Each execution's `disposition` reports its own
outcome (`SCHEDULED`, `ALREADY_SCHEDULED`, `STRUCK`, or `FAILED` with the
error attached as `schedule_exception`); there is no atomicity across the
batch, and a Redis error for one task never poisons the others.

Very large batches are sent in chunks of `chunk_size` (default 1,000) to
bound how much is buffered client-side per round-trip — still
O(N / chunk_size) round-trips rather than O(N). Tune it up (or pass
`chunk_size=None` for a single pipeline) when round-trips matter more than
memory, or down for gentler pacing.

`replace_many` is the batched form of `replace`, useful for periodically
re-scheduling a fleet of keyed tasks:

```python
next_check = datetime.now(timezone.utc) + timedelta(minutes=5)

await docket.replace_many(
    docket.call(check_freshness, when=next_check, key=f"freshness-{d.id}")(d.id)
    for d in deployments
)
```

`cancel_many` is the batched form of `cancel`. It takes the keys to cancel
and the same `chunk_size`, and cancels each key exactly as `cancel` does:
the task comes off the queue or the stream, its record moves to
`CANCELLED`, and a running task gets its cancellation signal.  A chunk
costs two round-trips, one for the cancels and one for the signals.  There
is no atomicity across the batch: if Redis fails a command, the rest of that
chunk is still cancelled and signalled, then `cancel_many` raises the error.
The chunks before it stay cancelled, and the chunks after it are not sent.

```python
await docket.cancel_many(f"freshness-{d.id}" for d in retired_deployments)
```

## Task Scattering with Agenda

For "find-and-flood" workloads, you often want to distribute a batch of tasks over time rather than scheduling them all immediately. The `Agenda` class collects related tasks and scatters them evenly across a time window.

### Basic Scattering

```python
from datetime import timedelta
from docket import Agenda, Docket

async def process_item(item_id: int) -> None:
    await perform_expensive_operation(item_id)
    await update_database(item_id)

async with Docket() as docket:
    # Build an agenda of tasks
    agenda = Agenda()
    for item_id in range(1, 101):  # 100 items to process
        agenda.add(process_item)(item_id)

    # Scatter them evenly over 50 minutes to avoid overwhelming the system
    executions = await agenda.scatter(docket, over=timedelta(minutes=50))
    print(f"Scheduled {len(executions)} tasks over 50 minutes")
```

Tasks are distributed evenly across the time window. For 100 tasks over 50 minutes, they'll be scheduled approximately 30 seconds apart.

### Jitter for Thundering Herd Prevention

Add random jitter to prevent multiple processes from scheduling identical work at exactly the same times:

```python
# Scatter with ±30 second jitter around each scheduled time
await agenda.scatter(
    docket,
    over=timedelta(minutes=50),
    jitter=timedelta(seconds=30)
)
```

### Future Scatter Windows

Schedule the entire batch to start at a specific time in the future:

```python
from datetime import datetime, timezone

# Start scattering in 2 hours, spread over 30 minutes
start_time = datetime.now(timezone.utc) + timedelta(hours=2)
await agenda.scatter(
    docket,
    start=start_time,
    over=timedelta(minutes=30)
)
```

### Mixed Task Types

Agendas can contain different types of tasks:

```python
async def send_email(user_id: str, template: str) -> None:
    await email_service.send(user_id, template)

async def update_analytics(event_data: dict[str, str]) -> None:
    await analytics_service.track(event_data)

# Create a mixed agenda
agenda = Agenda()
agenda.add(process_item)(item_id=1001)
agenda.add(send_email)("user123", "welcome")
agenda.add(update_analytics)({"event": "signup", "user": "user123"})
agenda.add(process_item)(item_id=1002)

# All tasks will be scattered in the order they were added
await agenda.scatter(docket, over=timedelta(minutes=10))
```

### Single Task Positioning

When scattering a single task, it's positioned at the midpoint of the time window:

```python
agenda = Agenda()
agenda.add(process_item)(item_id=42)

# This task will be scheduled 5 minutes from now (middle of 10-minute window)
await agenda.scatter(docket, over=timedelta(minutes=10))
```

### Idempotent Scatter with Stable Keys

By default, every task scattered from an `Agenda` is assigned a fresh `uuid7`
key, so re-running the same find-and-flood job enqueues a duplicate batch.
Pass an explicit `key` to `Agenda.add()` when you have a stable identifier
for each unit of work — re-scattering then becomes idempotent, because the
Docket preserves the existing schedule for any key it already knows:

```python
agenda = Agenda()
for item in items_needing_processing:
    agenda.add(process_item, key=f"process-item:{item.id}")(item.id)

executions = await agenda.scatter(docket, over=timedelta(minutes=10))

# Running the same scan again — anything still pending stays where it was.
executions = await agenda.scatter(docket, over=timedelta(minutes=10))
```

Each returned `Execution` carries a `disposition` (`SCHEDULED`,
`ALREADY_SCHEDULED`, or `STRUCK`) so you can tell which tasks were newly
placed and which were no-ops. Explicit and generated keys can be mixed
freely inside the same agenda.

### Agenda Reusability

Agendas can be reused for multiple scatter operations:

```python
# Create a reusable template
daily_cleanup_agenda = Agenda()
daily_cleanup_agenda.add(cleanup_temp_files)()
daily_cleanup_agenda.add(compress_old_logs)()
daily_cleanup_agenda.add(update_metrics)()

# Use it multiple times with different timing
await daily_cleanup_agenda.scatter(docket, over=timedelta(hours=1))

# Later, scatter the same tasks over a different window
tomorrow = datetime.now(timezone.utc) + timedelta(days=1)
await daily_cleanup_agenda.scatter(
    docket,
    start=tomorrow,
    over=timedelta(minutes=30)
)
```

### Failure Behavior

`scatter()` validates `over` and resolves every task name before scheduling anything, so an unregistered task name raises `KeyError` and leaves your docket untouched.

Once validation passes, `scatter()` schedules each task one by one. If something goes wrong partway through, like a Redis hiccup, the tasks added before the error stay scheduled and the rest never get sent. Giving each task an explicit `key` keeps a retry from duplicating anything still scheduled, queued, or running, because those keys return `ALREADY_SCHEDULED`. Once a task finishes, its key can be scheduled again, so make `process_item` idempotent (or skip completed items) if a retry might land after earlier tasks have finished:

```python
agenda = Agenda()
for item in items:
    agenda.add(process_item, key=f"process-item:{item.id}")(item.id)

try:
    await agenda.scatter(docket, over=timedelta(minutes=10))
except RedisError:
    # Keys still scheduled or running become ALREADY_SCHEDULED no-ops
    raise
```

## Task Chain Patterns

### Sequential Processing

Create chains of related tasks that pass data forward, using deterministic keys on each downstream step:

```python
async def download_data(
    job_id: str,
    url: str,
    docket: Docket = CurrentDocket(),
) -> None:
    file_path = await download_file(url)
    await docket.add(validate_data, key=f"validate:{job_id}")(job_id, file_path)

async def validate_data(
    job_id: str,
    file_path: str,
    docket: Docket = CurrentDocket(),
) -> None:
    if await is_valid_data(file_path):
        await docket.add(process_data, key=f"process:{job_id}")(job_id, file_path)
    else:
        await docket.add(handle_invalid_data, key=f"invalid:{job_id}")(job_id, file_path)

async def process_data(job_id: str, file_path: str) -> None:
    await transform_and_store(file_path)
```

Giving each downstream task a deterministic `key` stops a retry from queueing a duplicate while that downstream run is still scheduled, queued, or running. Because a key becomes reusable as soon as a task finishes, a parent that retries after its successor has already completed will schedule it again. Make downstream steps idempotent or record completion durably whenever repeating a step would cause unwanted side effects.

### Fan-out Processing

Break large jobs into parallel subtasks with `add_many`:

```python
async def process_large_dataset(
    dataset_id: str,
    docket: Docket = CurrentDocket(),
) -> None:
    chunk_ids = await split_dataset_into_chunks(dataset_id)

    await docket.add_many(
        docket.call(
            process_chunk,
            key=f"chunk:{dataset_id}:{chunk_id}",
        )(dataset_id, chunk_id)
        for chunk_id in chunk_ids
    )
```

Docket doesn't ship a built-in barrier or chord to wait on a dynamic set of subtasks. It's tempting to schedule `finalize_dataset` two hours out and hope the chunks beat the clock, until a slow batch finalizes half-finished, or a fast batch finishes in two minutes and sits around waiting for the timer. Two better ways to close the loop:

1. **Track completion in your database or Redis**, and let the last chunk to finish schedule `finalize_dataset` with a deterministic key so concurrent chunks don't overlap while finalization is still scheduled or running (and make `finalize_dataset` idempotent, or guard it with a durable finalized flag, in case a retry arrives after it finishes):

```python
async def process_chunk(
    dataset_id: str,
    chunk_id: str,
    docket: Docket = CurrentDocket(),
) -> None:
    await process_data_chunk(dataset_id, chunk_id)
    remaining = await mark_chunk_complete_and_count_remaining(dataset_id, chunk_id)

    if remaining == 0:
        await docket.add(
            finalize_dataset,
            key=f"finalize:{dataset_id}",
        )(dataset_id)
```

2. **Use a `Perpetual` watcher task** that checks whether all chunks are done, schedules `finalize_dataset` with `key=f"finalize:{dataset_id}"` once they are, and calls `perpetual.cancel()` to bow out (with the same idempotent finalizer or durable completion flag in case the watcher retries after finalization finishes).

### Conditional Workflows

Tasks can decide what to schedule next based on what they find. Deterministic keys stop retries from overlapping with a campaign that is still queued or running, and making each campaign task idempotent (or checking a durable record) protects you if a retry happens after the campaign already completed:

```python
async def analyze_user_behavior(
    user_id: str,
    period: str,
    docket: Docket = CurrentDocket(),
) -> None:
    behavior_data = await collect_user_behavior(user_id)

    if behavior_data.indicates_churn_risk():
        await docket.add(
            create_retention_campaign,
            key=f"retention:{user_id}:{period}",
        )(user_id)
    elif behavior_data.indicates_upsell_opportunity():
        await docket.add(
            create_upsell_campaign,
            key=f"upsell:{user_id}:{period}",
        )(user_id)
    elif behavior_data.indicates_satisfaction():
        future_check = datetime.now(timezone.utc) + timedelta(days=30)
        await docket.add(
            analyze_user_behavior,
            when=future_check,
            key=f"behavior-check:{user_id}",
        )(user_id, next_period(period))
```
