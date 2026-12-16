Docket is a distributed background task system for Python functions, backed by
Redis or Valkey. Use the same API to run a function now or schedule it for
later.

`pydocket` is the Python home for
[Docket](https://github.com/chrisguidry/docket). It shares the same Redis data
model and Lua scripts as Rust's `docket-rs` (and future language
implementations), so the concepts and operational habits carry over if your
stack spans languages.

[![PyPI - Version](https://img.shields.io/pypi/v/pydocket)](https://pypi.org/project/pydocket/)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/pydocket)](https://pypi.org/project/pydocket/)
[![GitHub main checks](https://img.shields.io/github/check-runs/chrisguidry/docket/main)](https://github.com/chrisguidry/docket/actions)
[![Codecov](https://img.shields.io/codecov/c/github/chrisguidry/docket)](https://app.codecov.io/gh/chrisguidry/docket)
[![PyPI - License](https://img.shields.io/pypi/l/pydocket)](https://github.com/chrisguidry/docket/blob/main/LICENSE)
[![Documentation](https://img.shields.io/badge/docs-latest-blue.svg)](https://docket.lol/)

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

Check out our docs for more [details](https://docket.lol/),
[examples](https://docket.lol/en/latest/getting-started/), and the [API
reference](https://docket.lol/en/latest/api-reference/).

## Why `docket`?

- Run fire-and-forget tasks on Redis streams, or await results (`get_result()`)
  when you need a return value.
- Schedule immediate or future work through the same interface.
- Skip a task entirely, or only when its arguments match, without redeploying.
- Check the arguments you pass to a task with your Python type checker.
- Inject reusable resources as you would in FastAPI, Typer, or FastMCP.

## Installing `docket`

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

Docket requires [Redis](https://redis.io/) 6.2 or later, or
[Valkey](https://valkey.io/) 8.0 or later. We test `pydocket` against:

- Redis 6.2 and 8.10: standalone, Cluster, ACLs, and rotating credential providers
- Valkey 8.0 and 9.1 (including ACLs)
- `memory://` via [burner-redis](https://github.com/prefectlabs/burner-redis) for testing without a Redis server

For testing without Redis, use the in-memory backend:

```python
from docket import Docket

async with Docket(name="my-docket", url="memory://my-docket") as docket:
    # Use docket normally - all operations are in-memory
    ...
```

See [Testing with Docket](https://docket.lol/en/latest/testing/#using-in-memory-backend-no-redis-required) for more details.

## Hacking on `docket`

We use [`uv`](https://docs.astral.sh/uv/) for project management.  The
repository is a uv workspace, and the Python package lives in its `python/`
directory.  From a clone of the repository:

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
