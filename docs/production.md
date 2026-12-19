# Docket in Production

This page covers configuring workers, connecting to Redis, managing state and results, monitoring, and operational tools for running Docket in production. Because `pydocket`, `docket-rs`, and future language implementations share one Redis data model, one set of Lua scripts, and the same metric and trace names, almost everything here applies across languages. Where a client behaves differently, we'll call it out.

## Worker Configuration

### Core Settings

Workers have several configuration knobs for different environments:

```python
async with Worker(
    docket,
    name="worker-1",                                    # Unique worker identifier
    concurrency=20,                                     # Parallel task limit
    redelivery_timeout=timedelta(minutes=5),           # When tasks become redeliverable
    reconnection_delay=timedelta(seconds=5),           # Redis reconnection backoff
    minimum_check_interval=timedelta(milliseconds=100), # Polling frequency
    scheduling_resolution=timedelta(milliseconds=250),  # Future task check frequency
    schedule_automatic_tasks=True,                      # Enable perpetual task startup
    message_batch=1000,                                 # Messages per Redis command
) as worker:
    await worker.run_forever()
```

`redelivery_timeout` sets when a task becomes eligible for redelivery, not when redelivery happens. Each worker sweeps for eligible tasks on a timer at a quarter of the timeout, jittered 0.75–1.25×. A task therefore waits up to about 31% past the timeout before another worker claims it, and usually less. A sweep walks a very long pending list in bounded steps, one per poll pass, so that walk can add time beyond that.

`message_batch` caps how many messages one Redis command may claim, for both the delivery read and the redelivery sweep. A larger batch costs fewer round trips. It also makes Redis serialize that many whole messages into one reply, and makes each sweep read about ten times the batch in pending-list entries. A burst larger than one batch still drains in full, because the worker reads again while slots stay free.

### Environment Variable Configuration

The worker CLI supports environment variables for its configuration:

```bash
# Core docket settings
export DOCKET_NAME=orders
export DOCKET_URL=redis://redis.production.com:6379/0
export DOCKET_EXECUTION_TTL=15m

# Worker settings
export DOCKET_WORKER_NAME=orders-worker-1
export DOCKET_WORKER_CONCURRENCY=50
export DOCKET_WORKER_MESSAGE_BATCH=1000
export DOCKET_WORKER_REDELIVERY_TIMEOUT=10m
export DOCKET_WORKER_RECONNECTION_DELAY=5s
export DOCKET_WORKER_MINIMUM_CHECK_INTERVAL=100ms
export DOCKET_WORKER_SCHEDULING_RESOLUTION=250ms

# Monitoring
export DOCKET_WORKER_HEALTHCHECK_PORT=8080
export DOCKET_WORKER_METRICS_PORT=9090

# Logging
export DOCKET_LOGGING_LEVEL=INFO
export DOCKET_LOGGING_FORMAT=json

# Task modules
export DOCKET_TASKS=myapp.tasks:production_tasks
```

To install [worker-level dependencies](dependency-injection.md#standalone-workers),
set `DOCKET_WORKER_DEPENDENCIES=myapp.dependencies:worker_dependencies`, pointing
to an exported mapping or sequence of dependency instances. These environment
variables configure the CLI; direct `Worker.run()` calls take explicit arguments.

### CLI Usage

Run workers in production using the CLI:

```bash
# Basic worker
docket worker --tasks myapp.tasks:all_tasks

# Production worker with full configuration
docket worker \
  --docket orders \
  --url redis://redis.prod.com:6379/0 \
  --name orders-worker-1 \
  --concurrency 50 \
  --redelivery-timeout 10m \
  --healthcheck-port 8080 \
  --metrics-port 9090 \
  --logging-format json \
  --tasks myapp.tasks:production_tasks
```

Use `--dependencies myapp.dependencies:worker_dependencies` to load a dependency
collection, overriding `DOCKET_WORKER_DEPENDENCIES` if set. See
[Standalone workers](dependency-injection.md#standalone-workers) for the collection
definition and the equivalent Python entry point using `Worker.run()`.

### Signal Handling

Workers started through the CLI or `Worker.run()` catch `SIGTERM` and `SIGINT`.
The first signal stops the worker from accepting new tasks. It keeps renewing
leases and listening for cancellations while it waits for running tasks to
finish. An acknowledgement that fails during shutdown leaves its task pending
for redelivery. The worker still exits.

A second signal during that wait interrupts the remaining tasks. If Redis is
available, the Python worker puts each interrupted delivery it still owns back
on the stream immediately. Another worker can start the same attempt from
the beginning, even if its first run already had side effects. A hard kill or
a lost connection can leave the delivery pending until `redelivery_timeout`.
On Kubernetes, set `terminationGracePeriodSeconds` longer than your slowest
expected task to give it time to finish.

The first signal also ends the worker's last read without abandoning it. A
worker waits for new tasks with a blocking read, and Redis can hand that read
a task after the worker has decided to stop. If the worker walked away from
the read, that task would sit in the worker's pending list until
`redelivery_timeout`. So the worker lets the read finish, which can make an
idle worker take up to one `minimum_check_interval` longer to stop: 250 ms by
default, 100 ms for Python's CLI and `Worker.run()`. If Redis is available,
the worker puts each task it took but never started back on the stream,
including tasks the redelivery sweep took for it, and the worker that runs
one sees it marked as a redelivery. Redis refuses to put back a task that
another worker started before it died, so the worker leaves that task for
the fleet's next redelivery sweep instead of making it wait out another
`redelivery_timeout`. The Python worker hands tasks back while its running
tasks finish, so a task it took at the last moment does not wait for a long
one. A second signal still interrupts running tasks at once, but the worker
exits only once the hand-back is done.

If Redis stops answering, the worker gives up on the read after
`minimum_check_interval` plus `reconnection_delay`, and on putting tasks back
after another `reconnection_delay`, so it still exits. It logs a warning, and
any task it could not put back waits for `redelivery_timeout`.

When embedding a worker in another framework, use `worker.run_forever()` or
`worker.run_until_finished()` within the worker's async context manager. These
methods leave signal handling to the host framework. If the host cancels the
worker task, the worker drains in-flight tasks and finishes its last read,
within the bounds above, before propagating `asyncio.CancelledError`. A
timeout around the run can therefore take longer than its deadline while
those tasks finish.

## Connection Management

### Redis Connection Pools

Docket builds and manages its own Redis connection pool from the `url`. Tune the
pool with standard redis-py options in the URL's query string — for example,
setting `max_connections` to match or exceed your worker concurrency:

```python
async with Docket(
    name="orders",
    url="redis://redis.prod.com:6379/0?max_connections=50&health_check_interval=30",
) as docket:
    pass
```

In Docket for Python, the URL's `protocol` option applies to data connections.
Subscriptions use RESP2 unless you supply a streaming credential provider.
Then they use RESP3 so the worker can refresh credentials while it listens.
If Redis rejects an unknown command such as `HELLO`, Docket removes the
arguments Redis echoes in the error before the exception reaches callers,
logs, or spans. Those arguments can include the username and password.

Docket defaults the connection read timeout (`socket_timeout`) to `None` so its
blocking reads — worker polling, the strike-stream monitor, and execution
state/progress streams — aren't cut short by redis-py 8's 5-second default. If
you set `socket_timeout` in the URL it takes precedence, so keep it comfortably
above your longest blocking read (the strike monitor blocks for 60 seconds) or
leave it unset. TCP keepalive can detect a lost connection even during a
blocking read. redis-py turns keepalive on by default from 8.0, and Sentinel
URLs always turn it on; with an older redis-py and a plain URL, add
`socket_keepalive=true`.

### Redis Cluster Support

Docket supports Redis Cluster using the `redis+cluster://` URL scheme. Every key for a given docket name lives on a single cluster shard (hash-tagged as `{docket_name}:*`) so its Lua scripts stay atomic. That means one docket won't spread its keys across shards. To distribute load across a cluster, give independent workloads their own docket names.

```python
# Connect to Redis Cluster
async with Docket(
    name="orders",
    url="redis+cluster://cluster-node-1:6379/0"
) as docket:
    pass

# With authentication
async with Docket(
    name="orders",
    url="redis+cluster://user:password@cluster-node-1:6379/0"
) as docket:
    pass

# TLS connection to cluster
async with Docket(
    name="orders",
    url="rediss+cluster://cluster-node-1:6379/0"
) as docket:
    pass
```

When using cluster mode, Docket automatically:

- Uses hash-tagged keys (`{docket_name}:*`) to ensure all keys hash to the same slot
- Manages cluster client lifecycle and connection distribution
- Opens each subscription on the primary that owns the docket's slot, or on the address in the URL when that primary is unknown or does not answer
- Reads the cluster's topology again when a subscription fails to open or loses its connection, from the nodes it already knows and from the address in the URL

The options in the URL's query string (see [Redis Connection Pools](#redis-connection-pools) above) apply to every connection to the cluster, such as `rediss+cluster://cluster-node-1:6379/0?ssl_ca_certs=/etc/redis/ca.pem`. Subscriptions do not use `max_connections` or `socket_timeout`, because each one holds a connection open and can be idle for a long time, or `protocol`, which Docket chooses for them.

#### Failover and lost slots

A worker recovers from a failover or a node replacement without a restart, as long as the address in the URL or one of the nodes it knows still leads to the cluster. While no node has a complete topology, such as when a replacement node does not own its slots yet, the worker waits and retries as it does when Redis is unreachable. The first connection is different: if the URL or its credentials are wrong, or the cluster takes more than 50 seconds to answer, entering the `Docket` raises.

If a Redis process freezes, its TCP connections can stay open. With the default
`socket_timeout`, Docket for Python checks with peers when an individual
command goes unanswered for 10 seconds beyond its requested stream block.
If a complete slot map shows that the node no longer owns any slots, the
command raises `RedisError`. A write may already have taken effect. Docket
leaves it to the caller to decide whether to try again. The worker reconnects
and resumes taking work. This check does not run for pipelines or when you
set a socket timeout in the URL.

If the address in the URL and every node the worker knows are gone when it reconnects, it cannot find the cluster and needs a restart. That can happen when the URL names a single node and the nodes are replaced one by one, with the docket's own primary last. If that primary is failed over before it is removed, it redirects the worker to the new one. To avoid the limit, use an address that outlives the nodes, such as a managed service's configuration endpoint or a DNS name that resolves to the current nodes.

#### Slot migrations

During a slot migration Docket for Python sends `ASKING` and the redirected
command on one connection. If Redis refuses the command with `TRYAGAIN`, the
client retries for a limited time. A migration that lasts longer can still
make an `add()` fail. With redis-py before 8, a transactional pipeline through
`docket.redis()` can also fail once after an idle connection drops. Later
commands can still use the docket.

#### Subscriptions and `get_result()`

When another node takes over the docket's shard, a worker's cancellation listener moves to it within a few seconds. Docket for Python learns of the change from the worker's other commands, and Docket for Rust checks the owner at startup and on each heartbeat. The old subscription stays open until the new one is confirmed. A listener that subscribed at the address in the URL, because the primary did not answer, moves to the primary once the primary answers. Docket for Python moves it only if the worker read the cluster's topology when the listener subscribed, or if a later command is redirected to another node; until then it stays at the address in the URL. In Docket for Python, the subscriber that removes cancelled tasks from a `ConcurrencyLimit`'s waiting list moves as well.

A Python caller waiting for `get_result()` or reading `subscribe()` may send
no other commands. During an idle wait, those subscriptions check the slot's
owner together, at most once every 10 seconds per slot on a Docket. In Rust,
`result()` and `subscribe()` check at each heartbeat interval, every 2 seconds
by default. Both clients subscribe on the new primary and read the stored
state and progress again. This lets a caller see a task that finished during
the move if its record is still available. A subscriber may see a repeated
update. Redis does not retain each intermediate progress update.

#### Switching to a different cluster

Docket for Rust does not follow a URL whose host name starts leading to another cluster while the old cluster keeps running. Connections that open after the change, such as a worker's reader after a lost connection, reach the new cluster. The docket's shared command connection stays on the old cluster until that connection closes. The worker's cancellation listener subscribes on the old cluster again each time its subscription drops, for as long as the old cluster answers, and moves to the new one only after the shared command connection does. Until then a worker can run tasks from the new cluster, write its heartbeats and results to the old one, and miss cancels sent on the new one. Restart workers and producers after you point the URL at another cluster.

### Redis Sentinel Support

Docket supports [Redis Sentinel](https://redis.io/docs/latest/operate/oss_and_stack/management/sentinel/)
master discovery using the `redis+sentinel://` URL scheme. The URL lists the
Sentinel daemons (defaulting to port 26379) and names the monitored master
group; Docket resolves the current master through the Sentinels and follows
failover automatically:

```python
# Discover the master named "mymaster" through two Sentinels
async with Docket(
    name="orders",
    url="redis+sentinel://sentinel-a:26379,sentinel-b:26379/mymaster/0"
) as docket:
    pass

# With authentication: the URL credentials apply to the data nodes, and the
# sentinel_username/sentinel_password query parameters to the Sentinels
async with Docket(
    name="orders",
    url=(
        "redis+sentinel://user:password@sentinel-a:26379,sentinel-b:26379"
        "/mymaster/0?sentinel_password=sentinelsecret"
    ),
) as docket:
    pass

# TLS for both the data nodes and the Sentinels
async with Docket(
    name="orders",
    url="rediss+sentinel://sentinel-a:26379,sentinel-b:26379/mymaster/0"
) as docket:
    pass
```

Standard redis-py connection options in the query string (see
[Redis Connection Pools](#redis-connection-pools) above) apply to the data-node
pool just as they do for standalone URLs — for example
`redis+sentinel://sentinel-a:26379/mymaster/0?max_connections=50`. The database
index comes from the path (`/mymaster/0`) and the data-node credentials from the
URL userinfo.

Because Docket disables the read timeout for its long blocking reads, the
Sentinel data-node pool defaults to tight TCP keepalive so that a master which
dies *silently* — a network partition or frozen host that never closes the
connection — is noticed within seconds rather than waiting on the OS-default
keepalive, letting the worker follow the Sentinel failover promptly.

### Backends from Other Packages

A Python package can add a URL scheme to Docket by registering a backend in the
`docket.backends` entry-point group, named for the scheme:

```toml
[project.entry-points."docket.backends"]
myscheme = "mypackage.docket:connection_pool"
```

The name is a lowercase letter followed by lowercase letters, digits, `+`, `-`,
or `.`. TOML needs quotes around a name with a `+` or a `.`, as in
`"my+scheme"`. Docket's own schemes (`redis`, `rediss`, `unix`, the `+sentinel` and
`+cluster` variants, and `memory`) can't be replaced.

The entry point is a synchronous callable with the signature of redis-py's
`redis.asyncio.ConnectionPool.from_url`. Docket calls it with the whole URL and
the keyword arguments it gives a `redis://` pool (`decode_responses`, the RESP
protocol options, the socket timeouts, and `credential_provider` when the
Docket has one), and it returns a `redis.asyncio.ConnectionPool`. Accept keyword
arguments you don't know, because a later Docket may pass more of them. A backend
that can't use a credential provider should refuse one rather than ignore it.

From that pool on, Docket uses the connection exactly as it uses a `redis://`
one, so it expects this of a backend:

- The server behaves like one standalone Redis 6.2 or later, including its Lua
  scripts, streams, blocking reads, and pub/sub. Docket hash-tags keys only for
  its own `+cluster` schemes.
- Every pool for a URL reaches the same data. Each Docket builds separate
  pools for commands, pub/sub, its strike list, and (unless you pass
  `result_storage`) results.
- Each pool closes on its own, with `aclose()`. An in-process engine has to keep
  running until the last of its pools closes.
- Connection trouble raises redis-py's `RedisError` types, such as
  `ConnectionError` and `TimeoutError`. A running worker waits those out and
  tries again, but any other error stops it.

Docket refuses a streaming credential provider with a backend from another
package, with a `ValueError` when you create the `Docket`. When a streaming
provider's token rotates, a connection that is in use gets its `AUTH` as it goes
back to its pool. Docket's own pools send that `AUTH` before another task can
take the connection, and redis-py's `ConnectionPool` doesn't. Give such a backend
credentials it accepts, or a provider that doesn't stream.

With the package installed, its scheme works anywhere Python code or the
`docket` CLI takes a URL:

```python
async with Docket(name="orders", url="myscheme:///some/where") as docket:
    ...
```

A URL whose scheme no installed package provides fails with an error naming the
entry-point group. Docket for Rust doesn't load these backends.

For example, [pionlite](https://pypi.org/project/pionlite/) registers `pion://`,
which runs a Redis-compatible engine inside the Python process and keeps its
data in the URL's path, with no Redis server. Only one process can open a
directory, so the code that schedules tasks and the workers that run them share
that process. It has wheels for macOS on Apple silicon and for Linux on x86-64
and ARM64:

```python
# pip install pionlite 'pydocket>=0.35'
async with Docket(name="orders", url="pion:///var/lib/orders") as docket:
    ...
```

### Redis Outages

A worker keeps running through Redis trouble. When Redis drops the connection,
times out, or refuses a command (`NOREPLICAS` or `MISCONF` when it cannot
persist, `READONLY` after a failover), the worker logs a warning, increments
`docket_redis_disruptions`, lets its in-flight tasks finish, waits
`reconnection_delay`, and reconnects. It repeats that for as long as the outage
lasts and never exits because of Redis. A task whose acknowledgement failed
during the outage stays pending and runs again after `redelivery_timeout`, the
same at-least-once delivery you get when a worker crashes.

The Python worker logs a polling failure before waiting for running tasks.
During that wait it continues to renew leases and listen for cancels while
Redis can answer. If Redis stays unavailable past the lease timeout, another
worker can still start the same task before the first run finishes.

The retry applies to every error redis-py raises, including ones that will not clear on
their own, such as a wrong password or host in the URL, or a key of the wrong
type under the docket's prefix. The worker logs a warning on every retry for as
long as those last, so alert on `docket_redis_disruptions` to catch them. Only an
error from outside redis-py, a bug in docket or in a dependency, stops a running
worker. With a wrong password for a cluster, Docket for Python raises when you
enter the `Docket`, before a worker runs, while a Docket for Rust worker retries
as it does on any other Redis.

### Authentication

Docket supports Redis authentication via URL credentials:

```python
# Password-only authentication (Redis default user)
docket_url = "redis://:password@redis.prod.com:6379/0"

# Username and password authentication (Redis 6.0+ ACL)
docket_url = "redis://myuser:mypassword@redis.prod.com:6379/0"
```

#### Credential providers

When the credentials rotate, as with Azure Entra ID tokens, a URL can't carry
them. Pass a redis-py
[`CredentialProvider`](https://redis.readthedocs.io/en/stable/examples/connection_examples.html)
instead, and leave the credentials out of the URL:

```python
from redis_entraid.cred_provider import create_from_default_azure_credential

from docket import Docket

credential_provider = create_from_default_azure_credential(
    ("https://redis.azure.com/.default",)
)

async with Docket(
    name="orders",
    url="rediss://my-cache.redis.azure.net:10000/0",
    credential_provider=credential_provider,
) as docket:
    ...
```

Docket hands the provider to every connection it opens: the data and pub/sub
connections, the result store, and the strike list. A URL with credentials and
a provider together raise a `ValueError`. With a streaming provider, like
`redis-entraid`'s, docket re-authenticates every open connection when the token
is refreshed, including the subscribed pub/sub connections. A subscribed
connection can send `AUTH` only under RESP3, so with a streaming provider the
pub/sub connections negotiate RESP3, and docket sends the new token on each of
them in place. The subscriber stays connected, so a refresh doesn't lose,
repeat, or reorder pub/sub messages. Returning a closed connection to the pool
discards any queued `AUTH`. The next time it connects, it asks the provider
for current credentials. If the server rejects the refreshed token on an idle
pooled connection, the refresh stops there and the subscribers keep their old
token. If a subscriber is the first connection to send the rejected token, its
next read raises redis-py's `AuthenticationError` and redis-py closes the
connection. That error reaches the caller of `Execution.subscribe()`, and the
worker's own subscribers log it and subscribe again after a second.

Give docket a provider of its own. A streaming provider like `redis-entraid`'s
keeps one refresh callback, so a redis-py client of yours that shares the
provider takes the refreshes away from docket.

For Sentinel URLs the provider authenticates the data nodes, and the Sentinels
keep the `sentinel_username`/`sentinel_password` from the URL. `memory://`
ignores it, a [backend from another package](#backends-from-other-packages)
receives it unless it streams, and the `docket` CLI doesn't expose it, so run workers from Python
(see `Worker`) when you need it.

### ACL Configuration

When using Redis ACLs with a restricted user, grant access to the keys and channels of your docket. These examples are for a docket named `orders`.

**Standalone Redis and Sentinel:** Keys and channels start with the docket's name, as in `orders:*`. Behind Sentinel, create the user on every data node, because a replica can become the primary.

```bash
# All commands (standalone and Sentinel)
ACL SETUSER docket-user on >secure-password \
  ~orders:* resetchannels &orders:* &orders:cancel:* \
  +@all
```

**Redis Cluster:** Keys and channels start with the docket's name in curly braces, as in `{orders}:*`, except for the keys of `RateLimit`, `Cooldown`, and `Debounce`, which start with the name alone. Create the user on every node.

```bash
# All commands (cluster)
ACL SETUSER docket-user on >secure-password \
  ~{orders}:* ~orders:ratelimit:* ~orders:cooldown:* ~orders:debounce:* \
  resetchannels &{orders}:* &{orders}:cancel:* \
  +@all
```

The required permissions are:

- **Key patterns**: On standalone Redis and Sentinel, `~orders:*` matches all Redis keys used by Docket. On a cluster, `~{orders}:*` matches all of them except the keys of `RateLimit`, `Cooldown`, and `Debounce`, which need `~orders:ratelimit:*`, `~orders:cooldown:*`, and `~orders:debounce:*`. A custom `scope` on one of these three replaces the docket's name in its keys, so on any kind of server it needs a key pattern of its own, such as `~billing:ratelimit:*` for a `RateLimit` with `scope="billing"`.
- **Channel patterns**: `&orders:*` and `&orders:cancel:*` (standalone and Sentinel) or `&{orders}:*` and `&{orders}:cancel:*` (cluster) allow the pub/sub channels for task state, progress, and cancellation. Workers subscribe to the pattern `orders:cancel:*`, and Redis allows a pattern subscription only when the ACL lists that exact pattern, so `&orders:*` does not cover it.
- **`resetchannels`**: Redis 6.2 gives a new user access to every channel, and refuses to add a channel pattern until `resetchannels` removes that access. Later versions accept it too.
- **Commands**: `+@all`, or the command categories and commands in the examples below

For production deployments, you may restrict to only the required commands:

```bash
# Only the required commands (standalone)
ACL SETUSER docket-user on >secure-password \
  ~orders:* resetchannels &orders:* &orders:cancel:* \
  +@read +@write +@set +@sortedset +@hash +@stream +@pubsub +@scripting +@connection \
  +multi +exec +select

# Only the required commands (Sentinel)
ACL SETUSER docket-user on >secure-password \
  ~orders:* resetchannels &orders:* &orders:cancel:* \
  +@read +@write +@set +@sortedset +@hash +@stream +@pubsub +@scripting +@connection \
  +multi +exec +select +role

# Only the required commands (cluster)
ACL SETUSER docket-user on >secure-password \
  ~{orders}:* ~orders:ratelimit:* ~orders:cooldown:* ~orders:debounce:* \
  resetchannels &{orders}:* &{orders}:cancel:* \
  +@read +@write +@set +@sortedset +@hash +@stream +@pubsub +@scripting +@connection \
  +cluster|slots +asking
```

Docket for Python needs `+multi` and `+exec` for its pipelines, except on a cluster. Docket for Rust needs `+role` behind Sentinel, to check that the server the Sentinels name is the primary. Both need `+cluster|slots` to find the nodes of a cluster. `+select`, for a database other than 0, and `+asking`, for commands sent while a cluster moves a slot, matter only on Redis 6.2, because later versions include both in `@connection`. If your own code runs other commands through `docket.redis()`, grant those too.

### Valkey Support

Docket also works with Valkey (Redis fork). Valkey uses the Redis protocol, so connect with a `redis://` or `rediss://` URL:

```bash
export DOCKET_URL=redis://valkey.prod.com:6379/0
```

## State and Result Storage

Docket tracks execution state and stores task results by default. You can configure or disable this behavior based on your observability and throughput requirements.

### Execution State Tracking

By default, Docket stores execution state (SCHEDULED, QUEUED, RUNNING, COMPLETED, FAILED) in Redis with a 15-minute TTL:

```python
async with Docket(
    name="orders",
    url="redis://localhost:6379/0",
    execution_ttl=timedelta(minutes=15)  # Default
) as docket:
    # State records expire 15 minutes after task completion
    pass
```

The `execution_ttl` controls:

- How long state records persist in Redis after task completion
- How long result data is retained (see Result Storage below)

A task added under the key of one that has ended starts a record of its own,
which expires only once that task ends.

It does not affect progress information, which Docket deletes when the task ends.

Each `Docket` applies its own `execution_ttl` to the state it writes.  A worker
applies its docket's TTL to the tasks it runs.  Code that cancels a task before
a worker starts it, or clears the docket, applies the TTL of its own `Docket`.
A worker started with the CLI takes `--execution-ttl` or `DOCKET_EXECUTION_TTL`,
in seconds or a duration such as `5m`:

```bash
docket worker --execution-ttl 5m --tasks myapp.tasks:all_tasks
```

With `--execution-ttl 0`, the worker deletes each task's state when the task
ends and stores no result, as below.

### Fire-and-Forget Mode

For maximum throughput in high-volume scenarios, disable state tracking entirely:

```python
async with Docket(
    name="high-throughput",
    url="redis://localhost:6379/0",
    execution_ttl=timedelta(0)  # Disable state persistence
) as docket:
    # State records are deleted when each task ends, and results are not stored
    for event in events:
        await docket.add(process_event)(event)
```

With `execution_ttl=0`:

- **No state records after a task ends**: Docket writes a task's state record while it is scheduled, queued, or running, and deletes the record when the task ends
- **No result storage**: Task return values are not persisted
- **Progress tracking still works**: Docket writes progress updates while the task runs and deletes them when the task ends, the same as with any `execution_ttl`
- **Maximum throughput**: Minimizes Redis operations per task
- **get_result() unavailable**: Cannot retrieve task results

### Result Storage Configuration

Task results are stored using the `py-key-value-aio` library. By default, Docket uses `RedisStore` but you can provide a custom storage backend:

```python
from key_value.stores.redis import RedisStore
from key_value.stores.memory import MemoryStore

# Default: Redis-backed result storage
async with Docket(
    name="production",
    url="redis://localhost:6379/0",
    result_storage=RedisStore(url="redis://localhost:6379/1")  # Separate DB
) as docket:
    pass

# Alternative: In-memory storage for testing
async with Docket(
    name="test",
    url="redis://localhost:6379/0",
    result_storage=MemoryStore()
) as docket:
    pass
```

Custom storage backends must implement the `KeyValueStore` protocol from `py-key-value-aio`.

### Result Storage Tips

**Separate Redis Database**: Store results in a different Redis database than task queues:

```python
result_storage = RedisStore(url="redis://localhost:6379/1")  # DB 1 for results
docket = Docket(
    name="orders",
    url="redis://localhost:6379/0",  # DB 0 for queues
    result_storage=result_storage
)
```

**TTL Management**: Results inherit the `execution_ttl` setting. Adjust based on how long you need results:

```python
# Keep results for 1 hour
async with Docket(execution_ttl=timedelta(hours=1)) as docket:
    execution = await docket.add(generate_report)()
    # Result available for 1 hour after completion
```

**None Returns**: Tasks that return `None` don't write to result storage, saving space:

```python
async def send_notification(user_id: str) -> None:
    await send_email(user_id)
    # No result stored - task returns None
```

**Large Results**: For large result data, consider storing references instead:

```python
# Instead of returning large data
async def process_large_dataset(dataset_id: str) -> dict:
    data = await expensive_computation()
    return data  # Large object stored in Redis

# Store a reference
async def process_large_dataset(dataset_id: str) -> str:
    data = await expensive_computation()
    s3_key = await store_in_s3(data)
    return s3_key  # Small string stored in Redis
```

### Monitoring State and Result Storage

Track Redis memory usage for state and result data (replacing `docket` with your docket name):

```bash
# Check memory usage
redis-cli info memory

# Standalone / Sentinel: count state, progress, and result keys
redis-cli --scan --pattern "docket:runs:*" | wc -l
redis-cli --scan --pattern "docket:progress:*" | wc -l
redis-cli --scan --pattern "docket:results:*" | wc -l

# Redis Cluster: keys use a hash-tagged prefix with literal braces
redis-cli --scan --pattern "{docket}:runs:*" | wc -l
redis-cli --scan --pattern "{docket}:results:*" | wc -l
```

If memory usage is high:

- Reduce `execution_ttl` to expire data sooner
- Use `execution_ttl=0` for fire-and-forget tasks
- Store large results externally (S3, database) and return references
- Separate result storage to a different Redis instance

## Monitoring and Observability

### Prometheus Metrics

Enable Prometheus metrics with the `--metrics-port` option:

```bash
docket worker --metrics-port 9090
```

Available metrics include:

#### Task Counters

- `docket_tasks_added` - Tasks scheduled
- `docket_tasks_started` - Tasks begun execution
- `docket_tasks_succeeded` - Successfully completed tasks
- `docket_tasks_failed` - Failed tasks
- `docket_tasks_retried` - Retry attempts
- `docket_tasks_stricken` - Tasks blocked by strikes

#### Task Timing

- `docket_task_duration` - Histogram of task execution times
- `docket_task_punctuality` - How close tasks run to their scheduled time

#### System Health

- `docket_queue_depth` - Tasks ready for immediate execution
- `docket_schedule_depth` - Tasks scheduled for future execution
- `docket_parked_depth` - Tasks waiting for a slot under a `ConcurrencyLimit`. Neither of the other two depths counts them, so watch this one for a backlog behind a limit
- `docket_tasks_running` - Currently executing tasks
- `docket_redis_disruptions` - Times Redis dropped, timed out, or refused a command that the worker then retried
- `docket_strikes_in_effect` - Active strike rules

`pydocket` and `docket-rs` export the same metric names and OpenTelemetry attributes (`docket.name`, `docket.worker`, and `docket.task`, exported in Prometheus as `docket_name`, `docket_worker`, and `docket_task`), scoped to what each metric measures:

- **Worker task metrics** (starts, completions, retries, running count, duration, punctuality, and worker-side strikes) carry `docket.name`, `docket.worker`, and `docket.task`.
- **Producer metrics** (adds, replaces, schedules, and producer-side strikes) carry `docket.name` and `docket.task`; `docket_tasks_cancelled` from `cancel()` or `cancel_many()` carries `docket.name`.
- **System health metrics**: the depth gauges carry `docket.name`; `docket_redis_disruptions` carries `docket.name` and `docket.worker` on workers; `docket_strikes_in_effect` carries `docket.name` plus the strike rule's labels (`docket.task`, `docket.parameter`, `docket.operator`, and `docket.value` when set).

### Health Checks

Enable health check endpoints:

```bash
docket worker --healthcheck-port 8080
```

The health check endpoint (`/`) returns 200 OK when the worker is healthy and able to process tasks.

### OpenTelemetry Traces

Docket automatically creates OpenTelemetry spans for task execution:

- **Span name**: the name the task was registered under
- **Attributes**: docket name, worker name, task key, attempt number
- **Status**: ERROR with the exception when a task fails. OK when admission
  control blocks the task (such as `ConcurrencyLimit` or `Debounce`, whether it
  is rescheduled or dropped), when the task asks for a retry with
  `Retry.after()` or `Retry.at()` and the retry is scheduled or a newer run of
  the key replaces it, or when the task is cancelled with `docket.cancel()`. A
  requested retry is ERROR when no attempts remain or the task has no `Retry`.
- **Duration**: Complete task execution time
- **Trace**: each task's span starts a new trace with a span link back to the
  span that scheduled it. Pass `parent_task_spans=True` to `Worker` (or
  `--parent-task-spans` to `docket worker`) to make the task's span a child of
  the scheduling span instead, so the task appears inside the caller's trace.
  The link is kept either way. With parenting on, a retry becomes a child of
  the attempt that failed, and a perpetual task's later runs each start their
  own trace. A parent-based sampler also applies the scheduling trace's
  sampling decision to the task, so a task scheduled from an unsampled trace
  is not recorded.

Configure your OpenTelemetry exporter to send traces to your observability platform. See the [OpenTelemetry Python documentation](https://opentelemetry.io/docs/languages/python/) for configuration examples with various backends like Jaeger, Zipkin, or cloud providers.

### Structured Logging

Configure structured logging for production:

```bash
# JSON logs for log aggregation
docket worker --logging-format json --logging-level info

# Plain logs for simple deployments
docket worker --logging-format plain --logging-level warning
```

Log entries include:

- Task execution start/completion
- Error details with stack traces
- Worker lifecycle events
- Redis connection status
- Strike/restore operations

## Striking and Restoring Tasks

Striking temporarily disables tasks without redeploying code.

### Upgrading a docket that uses strikes

Upgrade **every producer and worker to 0.35 first**, including clients that
only schedule tasks, before deploying 0.36 or later. Earlier versions cannot
read strike snapshots. Once a writer has compacted the stream, rolling a client
back below 0.35 can cause it to miss a strike or keep blocking a restored task.

Starting in 0.36, after 100 strike or restore instructions, the writer
tries to replace the history with one snapshot of the active rules. This
happens automatically, including during `docket strikes --reset`. Even when
the last rule has been restored, the writer leaves an empty snapshot so a
disconnected worker can clear its old rules when it reconnects.

If another writer gets there first, Redis rejects the stale snapshot. If a
writer cannot read an entry, it leaves the history in place. Later strikes
and restores still take effect.

### Striking Entire Task Types

Disable all instances of a specific task:

```python
# Disable all order processing during maintenance
await docket.strike(process_order)

# Orders added during this time won't be processed
await docket.add(process_order)(order_id=12345)  # Won't run
await docket.add(process_order)(order_id=67890)  # Won't run

# Re-enable when ready
await docket.restore(process_order)
```

### Striking by Parameter Values

Disable tasks based on their arguments using comparison operators:

```python
# Block all tasks for a problematic customer
await docket.strike(None, "customer_id", "==", "12345")

# Block low-priority work during high load
await docket.strike(process_order, "priority", "<=", "low")

# Block all orders above a certain value during fraud investigation
await docket.strike(process_payment, "amount", ">", 10000)

# Block orders within an inclusive range
await docket.strike(process_payment, "amount", "between", (500, 1000))

# Later, restore them
await docket.restore(None, "customer_id", "==", "12345")
await docket.restore(process_order, "priority", "<=", "low")
```

Supported operators are `==`, `!=`, `<`, `<=`, `>`, `>=`, and `between` (inclusive `(low, high)` tuple).

### Striking Specific Task-Parameter Combinations

Target very specific scenarios:

```python
# Block one customer's orders, and every high-value order
await docket.strike(process_order, "customer_id", "==", "12345")
await docket.strike(process_order, "amount", ">", 1000)

# This order won't run (blocked customer)
await docket.add(process_order)(customer_id="12345", amount=500)

# This order won't run (high amount, from any customer)
await docket.add(process_order)(customer_id="67890", amount=2000)

# This order WILL run (different customer, low amount)
await docket.add(process_order)(customer_id="67890", amount=500)
```

Any one strike blocks a task. Strikes do not combine into a single condition, so you cannot strike only the orders that match both the customer and the amount.

A strike on the whole task stays in effect when you add or restore a
parameter rule. If you restore the whole task first, the parameter rules
still block matching calls.

### Striking from the CLI

You can also strike and restore tasks from the command line:

```bash
# Block problematic tasks immediately
docket strike problematic_function

# Block tasks for specific customers
docket strike process_order customer_id == "problematic-customer"

# Restore when issues are resolved
docket restore problematic_function

# Inspect all active rules on this docket
docket strikes

# Restore each rule on the list
docket strikes --reset
```

Both commands wait up to 10 seconds for the initial list to load. If that
times out, reset sends no restores.

Reset reads the list once and sends a restore for each rule. Other workers
can see those restores one at a time. A different rule added during the
reset stays in force. Reset leaves queued tasks in place. If it stops
partway through, run `docket strikes` to see what remains. Because reset writes
restore instructions, it can trigger automatic compaction on 0.36+; see
[Upgrading a docket that uses strikes](#upgrading-a-docket-that-uses-strikes)
before running it in a mixed-version fleet.

## Built-in Utility Tasks

Docket provides utility tasks for smoke-testing and debugging:

```python
from docket import tasks

# Simple trace logging
await docket.add(tasks.trace)("System startup completed")
await docket.add(tasks.trace)("Processing batch 123")

# Intentional failures for testing error handling
await docket.add(tasks.fail)("Testing error notification system")
```
