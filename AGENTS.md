# AGENTS.md

## Project Overview

Docket (`pydocket` on PyPI) schedules Python functions to run in the
background, either immediately or at a specified time. Redis persists the
tasks, and workers handle dependency injection, retries, and redelivery.

Use Python 3.11 or later. For the backend, use Redis 6.2+ or Valkey 8.0+.

## Writing about Docket

Write for a Python developer who wants to know what will happen when
their code runs on a worker. Make it clear which work happens when the
caller schedules a task, which happens on the worker, and what a retry
can repeat. A short example with an observable result often explains a
guarantee better than naming it.

For example, if two callers schedule a task with the same key, which
arguments will the worker receive? Say how long the key prevents another
execution and what changes if the caller uses `replace` instead of `add`.
Check the tests and the Redis scripts before making a promise about
ordering, cancellation, or delivery.

The repository is a uv workspace.  The Python package lives in `python/`,
and the tools that work across the repository (prek, loq, codespell, the
docs, the conformance driver, examples) live at the root.  Run `uv sync` once at the root;
it installs everything.  Do not run `uv sync` inside `python/`, because it
syncs only that member and removes the root tools from the shared `.venv`.
`uv run` from any directory is safe.

## Development Commands

### Testing

Run the tests from `python/`:

```bash
cd python

# Run full test suite with coverage and parallel execution
uv run pytest

# Run specific test
uv run pytest tests/fundamentals/test_scheduling.py::test_immediate_task_execution
```

The tests start Redis in Docker; `REDIS_VERSION=memory` needs no Docker.  On
the cluster legs (`REDIS_VERSION=8.10-cluster`), the tests that start clusters
of their own run them in a container on Docker's host network.  Docker Desktop
needs Settings > Resources > Network > Enable host networking turned on, and
rootless Docker cannot run these tests: its host network is not the machine's.
Without host networking, the first such cluster fails with a message that says
so.

The project requires 100% test coverage.

### Docker Test Runner (for reproducing CI timing issues)

If a timing failure appears only in CI, run the tests with a CPU limit in
Docker Compose from the repository root. Try 0.2 CPU to reproduce failures
that depend on CPU contention.

```bash
# Run specific tests with CPU limit (default 0.5 = half a core)
docker compose run --rm pytest tests/path/to/test.py -v

# Try a lower CPU limit for timing failures
CPU_LIMIT=0.2 docker compose run --rm pytest tests/concurrency_limits/ -v --timeout=120

# Different Python version
PYTHON_VERSION=3.12 docker compose build
PYTHON_VERSION=3.12 docker compose run --rm pytest tests/path -v
```

Environment variables:
- `PYTHON_VERSION`: Python version (default: 3.11)
- `CPU_LIMIT`: CPU cores fraction (default: 0.5)
- `MEM_LIMIT`: Memory limit (default: 512M)
- `REDIS_VERSION`: `memory` or version like `6.2`, `8.10`, `valkey-9.1` (default: memory)

```bash
# With real Redis
REDIS_VERSION=6.2 docker compose run --rm pytest tests/path -v
```

### Code Quality

```bash
# Run all checks (linting, formatting, type checking, file size limits)
uv run prek run --all-files
```

This runs ruff, ty, loq, and other checks in one command.

**File size limits**: This project uses [loq](https://github.com/jakekaplan/loq) to enforce file size limits. The default limit is 500 lines. Existing large files have baselines in `loq.toml`. If you need to exceed a limit, run `loq baseline` to update the configuration.

### Development Setup

```bash
# Install development dependencies, from the repository root
uv sync

# Install prek hooks
uv run prek install
```

### Git Workflow

- This project uses Github for issue tracking
- This project can use git worktrees under .worktrees/
- The **`release`** skill at `.claude/skills/release/SKILL.md` covers tags,
  version bumps, release names, and publishing

### Keeping docs honest as you edit

While editing `python/src/docket/`, `docs/*.md`, or `README.md`, follow the
`audit-docs` skill at `.claude/skills/audit-docs/SKILL.md`. When you change a
function body, signature, Lua script, or public contract, re-read the affected
docstring and any documentation section that mentions the API. Update them
in the same edit. Use the skill's standalone report mode only when the user
explicitly asks for an audit.

## Core Architecture

### Key Classes

- **`Docket`** (`python/src/docket/docket.py`): Central task registry and scheduler
  - `add()`: Schedule tasks for execution
  - `replace()`: Replace existing scheduled tasks
  - `call()` + `add_many()`/`replace_many()`: Batch scheduling in one pipelined round-trip
  - `cancel()`: Cancel pending tasks
  - `cancel_many()`: Batch cancellation in pipelined round-trips
  - `strike()`/`restore()`: Conditionally block/unblock tasks
  - `snapshot()`: Get current state for observability

- **`Worker`** (`python/src/docket/worker.py`): Task execution engine
  - `run_forever()`/`run_until_finished()`: Main execution loops
  - Handles concurrency, retries, and dependency injection
  - Maintains heartbeat for liveness tracking

- **`Execution`** (`python/src/docket/execution.py`): Task execution context with metadata

### Dependencies System (`python/src/docket/dependencies/`)

A task can request these dependencies through its parameters.

- Context access: `CurrentDocket`, `CurrentWorker`, `CurrentExecution`
- Retry strategies: `Retry`, `ExponentialRetry`
- Special behaviors: `Perpetual` (self-rescheduling), `Timeout`
- Custom injection: `Depends()`
- Contextual logging: `TaskLogger`

### Redis Data Model

- **Streams**: `{docket}:stream` (ready tasks), `{docket}:strikes` (commands)
- **Sorted Sets**: `{docket}:queue` (scheduled tasks), `{docket}:workers` (heartbeats), `{docket}:indexes:concurrency-waiters` (concurrency waiter streams, scored by tasks parked)
- **Hashes**: `{docket}:{key}` (parked task data)
- **Sets**: `{docket}:worker-tasks:{worker}` (worker capabilities)
- **Strings**: `{docket}:leases:redelivery-sweep` (fleet-wide sweep lease, expiring), `{docket}:indexes:concurrency-waiters:total` (tasks parked on all waiter streams)

### Task Lifecycle

1. Registration with `Docket.register()`, or implicitly when `add()`, `replace()`, or `call()` receives a function
2. Scheduling: immediate → Redis stream, future → Redis sorted set
3. Worker processing: scheduler moves due tasks, workers consume via consumer groups
4. Execution: dependency injection, retry logic, acknowledgment

## Project Structure

### Source Code

- `python/src/docket/` - Main package
  - `__init__.py` - Public API exports
  - `docket.py` - Core Docket class
  - `worker.py` - Worker implementation
  - `execution.py` - Task execution context
  - `dependencies/` - Dependency injection system
  - `tasks.py` - Built-in utility tasks
  - `cli/` - Command-line interface

### Testing and Examples

- `python/tests/` - Test suite
- `examples/` - Usage examples
- `conformance/` - Runs the same scenarios, and the chaos run, against each implementation; see its README
- `python/conformance-agent/` - pydocket's agent for the conformance driver

## CLI Usage

```bash
# Run a worker
docket worker --url redis://localhost:6379/0 --tasks your.module --concurrency 4

# See all commands
docket --help
```
