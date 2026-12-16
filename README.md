Docket runs background functions across your machines, now or later, with Redis
or Valkey keeping the queue.

Today Docket has implementations in Python ([`pydocket`](python/README.md)) and
Rust ([`docket-rs`](rust/docket/README.md)), with more languages on the way.
Every implementation shares the same Redis data model, the same Lua scripts in
[`protocol/`](protocol/README.md), and the same [`conformance/`](conformance/README.md)
and chaos suite, so whether you're writing Python, Rust, or whatever joins next,
your queues work and operate the same way.

[![PyPI - Version](https://img.shields.io/pypi/v/pydocket)](https://pypi.org/project/pydocket/)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/pydocket)](https://pypi.org/project/pydocket/)
[![GitHub main checks](https://img.shields.io/github/check-runs/chrisguidry/docket/main)](https://github.com/chrisguidry/docket/actions)
[![Codecov](https://img.shields.io/codecov/c/github/chrisguidry/docket)](https://app.codecov.io/gh/chrisguidry/docket)
[![PyPI - License](https://img.shields.io/pypi/l/pydocket)](https://github.com/chrisguidry/docket/blob/main/LICENSE)
[![Documentation](https://img.shields.io/badge/docs-latest-blue.svg)](https://docket.lol/)

https://github.com/user-attachments/assets/4d74ae6f-b437-41a0-9d4f-5e48a6f468e8

_Thanks to the [Prefect](https://www.prefect.io) team for their support, and to [Josie](https://www.linkedin.com/in/josie-azzam-2487042/) for her rad design._

## At a glance

```python
from datetime import datetime, timedelta, timezone

from docket import Docket


async def greet(name: str, greeting="Hello") -> None:
    print(f"{greeting}, {name} at {datetime.now()}!")


async with Docket() as docket:
    await docket.add(greet)("Jane")

    now = datetime.now(timezone.utc)
    soon = now + timedelta(seconds=3)
    await docket.add(greet, when=soon)("John", greeting="Howdy")
```

```python
from docket import Docket, Worker

async with Docket() as docket:
    docket.register(greet)
    async with Worker(docket) as worker:
        await worker.run_until_finished()
```

```
Hello, Jane at 2025-03-05 13:58:21.552644!
Howdy, John at 2025-03-05 13:58:24.550773!
```

Check out the [documentation](https://docket.lol/) for Python guides,
[examples](https://docket.lol/en/latest/getting-started/), and the [API
reference](https://docket.lol/en/latest/api-reference/). For Rust, see
[`rust/docket/README.md`](rust/docket/README.md).

## Why `docket`?

- Run fire-and-forget tasks on Redis streams, or await results when you need a
  return value (`get_result()` in Python, `result()` in Rust).
- Schedule immediate or future work through the same interface.
- Skip a task entirely, or only when its arguments match, without redeploying.
- Catch bad task arguments early with your Python type checker or the Rust
  compiler.
- Wire up retries, timeouts, concurrency limits, cron schedules, and shared
  resources cleanly, via FastAPI-style dependency injection in Python or handler
  behaviors in Rust.

## Installing `docket`

### Python (`pydocket`)

`pydocket` is [available on PyPI](https://pypi.org/project/pydocket/) and
targets Python 3.11 or above.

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

### Rust (`docket-rs`)

```bash
cargo add docket-rs
```

See [`rust/docket/README.md`](rust/docket/README.md) for feature flags, TLS
setup, and examples.

### Backends

Docket requires [Redis](https://redis.io/) 6.2 or later, or
[Valkey](https://valkey.io/) 8.0 or later. We test it against:

- Redis 6.2 and 8.10: standalone, Cluster, ACLs, and rotating credential
  providers (plus Sentinel in `docket-rs`)
- Valkey 8.0 and 9.1 (including ACLs in `pydocket`)
- `memory://` for testing without a server, backed by
  [burner-redis](https://github.com/prefectlabs/burner-redis) in Python and a
  built-in engine in Rust

For testing in Python without Redis, use the in-memory backend:

```python
from docket import Docket

async with Docket(name="my-docket", url="memory://my-docket") as docket:
    # Use docket normally - all operations are in-memory
    ...
```

See [Testing with Docket](https://docket.lol/en/latest/testing/#using-in-memory-backend-no-redis-required) for more details.

## Hacking on `docket`

The repo keeps shared protocol pieces alongside each language's package:

- `python/` — `pydocket`, the Python package (managed with [`uv`](https://docs.astral.sh/uv/) in a workspace at the repo root)
- `rust/` — `docket-rs` and `docket-rs-macros` (see [`rust/docket/README.md`](rust/docket/README.md#working-on-docket-rs) for Cargo test commands)
- `protocol/` — Lua scripts shared by every implementation
- `conformance/` — cross-language conformance scenarios and chaos suite

From a clone of the repository, run the Python tests with:

```bash
uv sync
cd python
uv run pytest
```

The tests start Redis in Docker, so Docker has to be running.  `REDIS_VERSION`
picks the server: `memory` needs no Docker, and a version ending in `-cluster`,
like `8.10-cluster`, runs a Redis Cluster.  Some cluster tests start clusters of
their own in a container on Docker's host network.  On Docker Desktop, turn on
Settings > Resources > Network > Enable host networking first.  Rootless
Docker's host network is not the machine's network, so those tests fail there
with a message that says so.

We aim to maintain 100% test coverage, which is required for all PRs to `docket`. We
believe that `docket` should stay small, simple, understandable, and reliable, and that
begins with testing all the dusty branches and corners. This will give us the
confidence to upgrade dependencies quickly and to adapt to new versions of Redis over
time.

To work on the documentation locally, from the repository root:

```bash
uv sync
uv run zensical serve
```

This will start a local preview server. The docs are built with
[Zensical](https://zensical.org/) and configured in `mkdocs.yml`.
