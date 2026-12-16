# Welcome to docket

Docket runs background functions across your machines, now or later, with Redis
or Valkey keeping the queue. Use the same API whether a task runs right away or
next Tuesday.

Docket speaks Python (`pydocket`) and Rust (`docket-rs`) today, with more
languages on the way. Every implementation shares one Redis data model, one set
of Lua scripts, and one conformance suite. This site focuses on Python
(`pydocket`); if you're here for Rust, head to the
[`docket-rs` README](https://github.com/chrisguidry/docket/blob/main/rust/docket/README.md)
or [docs.rs/docket-rs](https://docs.rs/docket-rs).

[![PyPI - Version](https://img.shields.io/pypi/v/pydocket)](https://pypi.org/project/pydocket/)
[![PyPI - Python Version](https://img.shields.io/pypi/pyversions/pydocket)](https://pypi.org/project/pydocket/)
[![GitHub main checks](https://img.shields.io/github/check-runs/chrisguidry/docket/main)](https://github.com/chrisguidry/docket/actions)
[![Codecov](https://img.shields.io/codecov/c/github/chrisguidry/docket)](https://app.codecov.io/gh/chrisguidry/docket)
[![PyPI - License](https://img.shields.io/pypi/l/pydocket)](https://github.com/chrisguidry/docket/blob/main/LICENSE)

<video src="how-docket-works.mp4" poster="how-docket-works.jpg" width="360" controls preload="metadata"></video>

_Thanks to the [Prefect](https://www.prefect.io) team for their support, and to [Josie](https://www.linkedin.com/in/josie-azzam-2487042/) for her rad design._

## Install

```bash
uv add pydocket
```

See [Getting Started](getting-started.md) for more installation options.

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

And in another process, run a worker:

```python
from docket import Docket, Worker

async with Docket() as docket:
    docket.register(greet)

    async with Worker(docket) as worker:
        await worker.run_until_finished()
```

Which produces:

```
Hello, Jane at 2025-03-05 13:58:21.552644!
Howdy, John at 2025-03-05 13:58:24.550773!
```

## Why docket?

- Run fire-and-forget tasks on Redis streams, or await results (`get_result()`)
  when you need an answer back.
- Schedule immediate or future work through the same interface.
- Skip a problematic task, or just one set of arguments, without redeploying.
- Catch bad task arguments with your Python type checker before a worker ever
  sees them.
- Inject dependencies and attach retries, timeouts, cron schedules, and rate or
  concurrency limits right in your function signature.

## How It Works

docket integrates two modes of task execution:

1. **Immediate tasks** are pushed onto a Redis stream and are available to be picked up by any worker.
2. **Scheduled tasks** are pushed onto a Redis sorted set with a schedule time. A loop within each worker moves scheduled tasks onto the stream when their schedule time has arrived. A Lua script moves them atomically, at most 1000 tasks per call, and the loop calls it again until no due task is left, so a large backlog does not block Redis for the whole move.

Docket requires [Redis](https://redis.io/) 6.2 or later, or
[Valkey](https://valkey.io/) 8.0 or later. We test it against Redis 6.2 and
8.10 (standalone, Cluster, ACLs, credential providers, plus Sentinel in
`docket-rs`), Valkey 8.0 and 9.1 (including ACLs in `pydocket`), and an
in-memory `memory://` backend for running tests without a server.

For more detailed information, check out our [Getting Started](getting-started.md) guide or dive into the [API Reference](api-reference.md).
