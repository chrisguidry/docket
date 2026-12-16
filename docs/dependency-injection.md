# Dependency Injection

Docket includes a dependency injection system that provides access to context, configuration, and custom resources. It's similar to FastAPI's dependency injection but tailored for background task patterns.

Docket's dependency injection is built on the
[`uncalled-for`](https://github.com/chrisguidry/uncalled-for) package
([PyPI](https://pypi.org/project/uncalled-for/)), which provides the core
resolution engine, `Depends`, `Shared`, `CallArgument`, and the `Dependency`
base class. Docket layers on task-specific context (`CurrentDocket`,
`CurrentWorker`, etc.) and behavioral dependencies (`Retry`, `Perpetual`,
`Timeout`, etc.).

## Contextual Dependencies

### Accessing the Current Docket

Tasks often need to schedule other tasks. The `CurrentDocket` dependency gives you access to the same docket the worker is processing:

```python
from datetime import datetime, timedelta, timezone
from docket import Docket, CurrentDocket

async def process_order(
    order_id: int,
    customer_email: str,
    docket: Docket = CurrentDocket(),
) -> None:
    await charge_order(order_id)

    # Fan out follow-up work to other tasks
    await docket.add(send_receipt, key=f"receipt-{order_id}")(
        order_id, customer_email
    )
    follow_up = datetime.now(timezone.utc) + timedelta(days=7)
    await docket.add(
        request_review, when=follow_up, key=f"review-{order_id}"
    )(order_id, customer_email)
```

For a task that reschedules *itself* — whether on a fixed interval or with a dynamic delay via `perpetual.after()` or `perpetual.at()` — use [`Perpetual`](task-behaviors.md#perpetual-tasks) instead of scheduling from `CurrentDocket`.

### Getting Your Task Key

Use `TaskKey` to access the current task's key, which is helpful for creating related work or maintaining task chains:

```python
from docket import CurrentDocket, TaskKey

async def process_data_chunk(
    dataset_id: int,
    chunk: int,
    total_chunks: int,
    key: str = TaskKey(),
    docket: Docket = CurrentDocket()
) -> None:
    print(f"Processing chunk {chunk}/{total_chunks} for dataset {dataset_id}")

    # Process this chunk...
    await process_chunk_data(dataset_id, chunk)

    if chunk < total_chunks:
        # Schedule next chunk with a related key
        next_key = f"dataset-{dataset_id}-chunk-{chunk + 1}"
        await docket.add(
            process_data_chunk,
            key=next_key
        )(dataset_id, chunk + 1, total_chunks)
```

### Worker and Execution Context

Access the current worker and execution details when needed:

```python
from docket import CurrentWorker, CurrentExecution, Worker, Execution

async def diagnostic_task(
    worker: Worker = CurrentWorker(),
    execution: Execution = CurrentExecution()
) -> None:
    print(f"Running on worker: {worker.name}")
    print(f"Task key: {execution.key}")
    print(f"Scheduled at: {execution.when}")
    print(f"Worker concurrency: {worker.concurrency}")
```

### TaskArgument

Dependencies can access the task's input arguments using `TaskArgument`. This lets a dependency function pull values from the task's call site without the task having to pass them explicitly:

```python
from docket import TaskArgument

async def get_user_context(user_id: int = TaskArgument()) -> dict:
    """Dependency that fetches user context based on task argument."""
    user = await fetch_user(user_id)
    return {
        'user': user,
        'permissions': await fetch_user_permissions(user_id),
        'preferences': await fetch_user_preferences(user_id)
    }

async def send_personalized_email(
    user_id: int,
    message: str,
    user_context=Depends(get_user_context)
) -> None:
    # user_context is populated based on the user_id argument
    email = personalize_email(message, user_context['preferences'])
    await send_email(user_context['user'].email, email)
```

You can access arguments by name or make them optional:

```python
async def get_optional_config(
    config_name: str | None = TaskArgument("config", optional=True)
) -> dict:
    """Get configuration if provided, otherwise use defaults."""
    if config_name:
        return await load_config(config_name)
    return DEFAULT_CONFIG

async def flexible_task(
    data: dict,
    config: str | None = None,  # Optional argument
    resolved_config=Depends(get_optional_config)
) -> None:
    # resolved_config will be loaded config or defaults
    await process_data(data, resolved_config)
```

### CallArgument

`CallArgument` declares that a dependency function's parameter takes its value
from a parameter of the task itself. It comes from
[`uncalled-for`](https://github.com/chrisguidry/uncalled-for) and is
re-exported from `docket`. The bare form takes the name of the parameter it is
declared on:

```python
from docket import CallArgument, Depends

async def load_user(user_id: int = CallArgument()) -> User:
    return await fetch_user(user_id)

async def send_welcome_email(
    user_id: int,
    user: User = Depends(load_user),
) -> None:
    await send_email(user.email, "Welcome!")
```

`CallArgument("name")` names a different parameter of the task:

```python
async def load_recipient(user_id: int = CallArgument("recipient_id")) -> User:
    return await fetch_user(user_id)

async def send_invoice(
    recipient_id: int,
    invoice_id: int,
    recipient: User = Depends(load_recipient),
) -> None:
    ...
```

The reference sees the same value the task receives for that parameter,
wherever it comes from. An argument the caller passed always wins. A parameter
backed by another dependency resolves once, and the task and every reference
share that one value. A plain signature default like `count: int = 5` is
returned as-is:

```python
def default_region() -> str:
    return "us-east-1"

async def get_bucket(region: str = CallArgument()) -> Bucket:
    return await connect_bucket(region)

async def archive_report(
    report_id: int,
    region: str = Depends(default_region),
    bucket: Bucket = Depends(get_bucket),
) -> None:
    ...
```

When the caller passes `region="eu-west-1"`, `default_region` is never called,
and both the task and `get_bucket` see the caller's value. Otherwise
`default_region` runs once and supplies both.

`CallArgument(optional=True)` yields `None` when the task has no parameter
with that name. References that form a cycle fail the task with a
`CycleError` (also re-exported from `docket`) naming the path, such as
`a -> b -> a`. `optional=True` does not suppress a cycle.

#### TaskArgument and CallArgument

`TaskArgument` is built on `CallArgument`, and the two differ in what they
can see. `TaskArgument` sees only the
arguments the caller supplied at the task's call site: for anything else,
including a parameter backed by a dependency, it raises (or yields `None` with
`optional=True`). `CallArgument` also sees values produced by sibling
dependencies on the task's signature and plain signature defaults.

## Using Functions as Dependencies

### Depends

`Depends()` wraps any callable (sync or async, plain or context manager) as a dependency that's resolved fresh for each task execution.

#### Async Dependencies

```python
from contextlib import asynccontextmanager
from docket import Depends

@asynccontextmanager
async def get_database_connection():
    """Async dependency that returns a database connection."""
    conn = await database.connect()
    try:
        yield conn
    finally:
        await conn.close()

async def process_user_data(
    user_id: int,
    db=Depends(get_database_connection)
) -> None:
    # Database connection is automatically provided and cleaned up
    user = await db.fetch_user(user_id)
    await db.update_user(user_id, {"last_seen": datetime.now()})
```

#### Sync Dependencies

Use sync dependencies for pure computations and in-memory operations. Synchronous dependencies should **not** include blocking I/O (file access, network calls, database queries) as that blocks the event loop and prevents other tasks from running. Use async dependencies for any I/O.

```python
from docket import Depends

# In-memory config lookup - no I/O
def get_config() -> dict:
    """Access configuration from memory."""
    return {"api_url": "https://api.example.com", "timeout": 30}

# Pure computation - no I/O
def build_request_headers(config: dict = Depends(get_config)) -> dict:
    """Construct headers from config."""
    return {
        "User-Agent": "MyApp/1.0",
        "Timeout": str(config["timeout"])
    }

async def call_api(
    headers: dict = Depends(build_request_headers)
) -> None:
    # Headers are computed without blocking
    # Network I/O happens here (async)
    response = await http_client.get(url, headers=headers)
```

#### Context Managers

Dependencies that are async context managers get automatic cleanup:

```python
@asynccontextmanager
async def get_database_connection():
    conn = await database.connect()
    try:
        yield conn
    finally:
        await conn.close()
```

The connection is created before your task runs and closed after it finishes, even if the task raises an exception.

#### Nesting and Caching

Dependency functions can themselves declare dependencies as parameters — including other `Depends()` values and built-in context like `CurrentExecution()`. Docket resolves the full graph in the right order:

```python
async def get_auth_service(db=Depends(get_database_connection)):
    """A service that depends on the database connection."""
    return AuthService(db)

async def get_user_service(
    db=Depends(get_database_connection),
    auth=Depends(get_auth_service)
):
    """A service that depends on both database and auth service."""
    return UserService(db, auth)

async def update_user_profile(
    user_id: int,
    profile_data: dict,
    user_service=Depends(get_user_service)
) -> None:
    # All dependencies are resolved automatically:
    # db -> auth_service -> user_service -> this task
    await user_service.update_profile(user_id, profile_data)
```

Dependencies are resolved once per task execution and cached, so if multiple parameters depend on the same resource, only one instance is created.

```python
async def get_task_logger(
    execution: Execution = CurrentExecution(),
    worker: Worker = CurrentWorker()
) -> LoggerAdapter:
    logger = logging.getLogger(f"worker.{worker.name}")
    return LoggerAdapter(logger, {
        'task_key': execution.key,
        'worker_name': worker.name
    })

async def important_task(
    data: dict,
    logger=Depends(get_task_logger)
) -> None:
    logger.info("Starting important task")
    await process_important_data(data)
    logger.info("Important task completed")
```

#### Keyword Bindings

`Depends` accepts keyword bindings, so you can wire arguments into a
dependency function from the place that declares it, without changing the
function itself. This is the other position for `CallArgument`:

```python
from docket import CallArgument, Depends

async def load_user(user_id: int) -> User:
    return await fetch_user(user_id)

async def send_invoice(
    user_id: int,
    invoice_id: int,
    user: User = Depends(load_user, user_id=CallArgument("user_id")),
) -> None:
    ...
```

A binding that is itself a dependency, such as `CallArgument(...)` or another
`Depends(...)`, resolves first and the function receives its value. Any other
value passes through as it is:

```python
async def fetch_report(source: str, timeout: int = 30) -> Report:
    ...

async def nightly_summary(
    report: Report = Depends(fetch_report, source="warehouse", timeout=5),
) -> None:
    ...
```

A binding replaces the default of the function's own parameter, which is then
never resolved. Here `Depends(get_replica)` never runs, because the binding
supplies `db` directly:

```python
async def get_orders(db: Database = Depends(get_replica)) -> list[Order]:
    return await db.fetch_orders()

async def reconcile(
    orders: list[Order] = Depends(get_orders, db=Depends(get_primary)),
) -> None:
    ...
```

Caching still applies per task execution, keyed by the function and its
bindings. Two `Depends(same_function)` declarations with the same bindings
share one result; declarations with different bindings each get their own.

### Shared

While `Depends` gives each task execution a fresh value, `Shared` creates a resource lazily the first time a task on that worker asks for it and reuses it across every task that follows. If the factory is an async context manager, Docket cleans it up when the worker shuts down. It's the right home for expensive resources like connection pools, loaded configuration, or shared HTTP clients.

#### Async Context Manager (with cleanup)

Use an async context manager when the resource needs cleanup at worker shutdown:

```python
from contextlib import asynccontextmanager
from docket import Shared

@asynccontextmanager
async def create_db_pool():
    pool = await AsyncConnectionPool.create(conninfo="postgresql://...")
    try:
        yield pool
    finally:
        await pool.close()

async def query_users(
    pool: AsyncConnectionPool = Shared(create_db_pool)
) -> None:
    async with pool.connection() as conn:
        await conn.execute("SELECT ...")
```

The pool is created once on first use and closed when the worker shuts down.

#### Simple Async Function

For shared values that don't need cleanup, a plain async function works:

```python
from docket import Shared

async def load_config() -> Config:
    return await fetch_config_from_remote()

async def process_order(
    config: Config = Shared(load_config)
) -> None:
    # Same config instance across all tasks on this worker
    print(config.api_url)
```

#### Identity

Shared dependencies are keyed by the factory function itself. Multiple `Shared(same_factory)` calls anywhere in the codebase resolve to the same cached value:

```python
async def task_a(pool: AsyncConnectionPool = Shared(create_db_pool)) -> None:
    ...

async def task_b(pool: AsyncConnectionPool = Shared(create_db_pool)) -> None:
    # Same pool instance as task_a
    ...
```

### Declaring dependencies with `Annotated`

`Depends`, `Shared`, `CallArgument`, `TaskArgument`, and the contextual dependencies also work as `Annotated` metadata, so you can name a dependency once and reuse it across tasks:

```python
from typing import Annotated
from docket import CurrentDocket, Depends, Docket

DB = Annotated[Connection, Depends(get_db_connection)]

async def update_user(user_id: int, db: DB) -> None:
    await db.execute("UPDATE users SET ...", user_id)

async def notify(user_id: int, docket: Annotated[Docket, CurrentDocket()]) -> None:
    ...
```

This resolves exactly like `db: Connection = Depends(get_db_connection)`. Both forms also support positional-only task parameters. The difference is that `db` stays a required parameter, so a type checker flags a direct call to `update_user(1)` that the default form would let through. Declare a parameter's value one way only: a parameter with both a dependency in its metadata and a dependency default raises `TypeError`.

### Error Handling

When a `Depends` factory raises, the task function never runs. Docket wraps the dependency errors in an `ExceptionGroup` and logs which parameter failed:

```python
async def unreliable_dependency():
    if random.random() < 0.5:
        raise ValueError("Service unavailable")
    return "success"

async def dependent_task(
    value=Depends(unreliable_dependency)
) -> None:
    print(f"Got value: {value}")
```

If the task has a `Retry` (and `Retry` itself resolved), Docket retries it just like a task-body failure: `Depends` factories run fresh on the next attempt, while `Shared` resources stay cached on the worker.

## Subclassing Dependency

For full control, subclass `Dependency` directly. This is how all of Docket's built-in dependencies (`Progress`, `ConcurrencyLimit`, `Timeout`, etc.) are implemented. A `Dependency` subclass is an async context manager — `__aenter__` sets up the resource and returns the value injected into the task, and `__aexit__` handles cleanup.

```python
from docket.dependencies import Dependency

class RateLimitedClient(Dependency):
    """Injects a rate-limited HTTP client scoped to this task execution."""

    def __init__(self, requests_per_second: int = 10) -> None:
        self.requests_per_second = requests_per_second

    async def __aenter__(self) -> httpx.AsyncClient:
        self._client = httpx.AsyncClient(
            limits=httpx.Limits(max_connections=self.requests_per_second)
        )
        return self._client

    async def __aexit__(self, exc_type, exc_value, traceback) -> None:
        await self._client.aclose()

async def fetch_pages(
    urls: list[str],
    client: httpx.AsyncClient = RateLimitedClient(requests_per_second=5)
) -> None:
    for url in urls:
        response = await client.get(url)
        await process_response(response)
```

### As `Annotated` metadata

When a dependency **wraps** the task's execution rather than supplying a value — tracing, validation, audit logging — attach it as `Annotated[T, ...]` metadata on the parameter you want to scope it to. Docket calls `bind_to_parameter(name, value)` so the dependency can capture context, then enters it as an async context manager around the task body. The parameter still receives its real value from the caller.

```python
from typing import Annotated, Any
from docket.dependencies import Dependency

class Traced(Dependency):
    """Wraps the task body in a trace span tagged with the parameter."""

    def bind_to_parameter(self, name: str, value: Any) -> "Traced":
        copy = Traced()
        copy._tag = (name, value)
        return copy

    async def __aenter__(self) -> None:
        self._span = tracer.start_span("task", attributes=dict([self._tag]))

    async def __aexit__(self, *exc: Any) -> None:
        self._span.end()

async def fetch_pages(
    urls: Annotated[list[str], Traced],
) -> None:
    ...
```

A dependency in metadata wraps the call unless it subclasses `Provider`, in which case it supplies the parameter's value instead, as `Depends` does. Subclass `Provider` rather than `Dependency` for a custom dependency that should work both ways:

```python
from docket.dependencies import Provider

class CurrentTenant(Provider[str]):
    async def __aenter__(self) -> str:
        return current_tenant.get()

async def bill(invoice_id: int, tenant: Annotated[str, CurrentTenant()]) -> None:
    ...
```

For parameterless subclasses the bare class is shorthand: `Annotated[list[str], Traced]` and `Annotated[list[str], Traced()]` are equivalent.

Inside `__aenter__`, you can access the current execution context through the
module-level context variables `current_docket`, `current_worker`, and
`current_execution`:

```python
from docket.dependencies import Dependency, current_execution, current_worker

class AuditedDependency(Dependency):
    async def __aenter__(self) -> AuditLog:
        execution = current_execution.get()
        worker = current_worker.get()
        return AuditLog(task_key=execution.key, worker_name=worker.name)
```

Or use the higher-level contextual dependencies for cleaner code:

```python
from docket import CurrentExecution, CurrentWorker, Depends, Execution, Worker

async def create_audit_log(
    execution: Execution = CurrentExecution(),
    worker: Worker = CurrentWorker(),
) -> AuditLog:
    return AuditLog(task_key=execution.key, worker_name=worker.name)

async def audited_task(
    audit_log: AuditLog = Depends(create_audit_log),
) -> None:
    ...
```


### Subclassing the built-in behaviors

You can also subclass a built-in behavior to change one part of it: override `handle_failure` on `Retry`, `on_complete` on `Perpetual` or `Cron`, or `run` on `Timeout`. The task receives an instance of your subclass, and the worker calls your overrides. See [Custom Retry Policies](task-behaviors.md#custom-retry-policies) for an example.

Each execution works with a shallow copy of the instance you declared, so your subclass's constructor may take any arguments, and attributes it sets are available on the copy. `ConcurrencyLimit`, `Cooldown`, `RateLimit`, and `Debounce` are copied the same way when they are bound to a parameter through `Annotated`.

## Worker-level dependencies

Sometimes you want a dependency to run around **every** task a worker
executes — tracing, a database transaction, an audit log, a feature-flag
context. Instead of repeating the same `Depends(...)` on every task,
register them on the worker itself:

```python
from contextlib import asynccontextmanager

@asynccontextmanager
async def trace_task(key: str = TaskKey()):
    with tracer.start_as_current_span(f"task:{key}"):
        yield

async def get_db_pool() -> Pool:
    return await create_pool()

async with Worker(
    docket,
    dependencies={
        "trace":   Depends(trace_task),
        "db":      Depends(get_db_pool),
        "timeout": Timeout(timedelta(seconds=30)),
    },
) as worker:
    await worker.run_forever()
```

Worker dependencies behave like task-level `Depends(...)` — they can
declare their own parameters (`TaskKey`, `TaskArgument("customer_id")`,
`CurrentWorker`, nested `Depends(...)`), share the per-task resolution
cache with the task's own `Depends(...)`, and a failed setup fails the
task through the same path as any other dependency failure (including
`Retry` and `AdmissionBlocked`). Names starting with `__` are reserved.

If you don't care about the names (e.g. nothing else needs to reference
them for diagnostics), pass a list or tuple instead and docket will
generate internal names for you:

```python
async with Worker(
    docket,
    dependencies=[Depends(trace_task), Depends(get_db_pool)],
) as worker:
    ...
```

### Standalone workers

[`Worker.run()`](api-reference.md#docket.Worker.run) accepts the same
`dependencies` argument, while providing task registration, optional healthcheck
and metrics servers, signal handling, and graceful shutdown for standalone workers:

```python
import asyncio
from docket import Depends, Worker

asyncio.run(
    Worker.run(
        docket_name="orders",
        tasks=["myapp.tasks:tasks"],
        dependencies=[Depends(trace_task)],
        healthcheck_port=8080,
    )
)
```

For the CLI, export a mapping or sequence of configured dependency instances
from an importable module, such as `myapp.dependencies`:

```python
# myapp/dependencies.py, alongside the trace_task function above
worker_dependencies = [Depends(trace_task)]
```

Load that collection with `--dependencies`:

```bash
docket worker --tasks myapp.tasks:tasks \
    --dependencies myapp.dependencies:worker_dependencies
```

For the CLI, you can also set `DOCKET_WORKER_DEPENDENCIES` to the `module:member`
path. An explicit `--dependencies` option takes precedence. Direct calls to
`Worker.run()` accept that path as the `dependencies` argument too, but do not
read the CLI environment variables. Collections must contain dependency
instances; wrap dependency functions with `Depends(...)`.

As with the constructor, `Depends(...)` resolves per task execution: context
managers are entered for each execution and cleaned up afterward, including when
a task fails. See [Docket in Production](production.md#worker-configuration) for
the other worker settings.

### `single=True` dependencies

These dependency families are `single=True`, meaning a task may have at
most one of each in scope:

- `Runtime`: `Timeout`
- `FailureHandler`: `Retry`, `ExponentialRetry`
- `CompletionHandler`: `Perpetual`, `Cron`
- `ConcurrencyLimit`
- `Debounce`

Everything else (`RateLimit`, `Cooldown`, `Progress`, `Depends`, `Shared`,
and contextual dependencies) has `single=False` and may appear multiple
times on a task.

The `single=True` rule applies across task- and worker-level declarations
together, and across subclasses of the same base (such as `Retry` with
`ExponentialRetry`, or `Perpetual` with `Cron`). Declaring a conflict
fails the task with a `ValueError` naming both sources. Declare each one
in exactly one place.
