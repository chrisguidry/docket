# docket-rs

docket-rs runs functions on other machines, now or later, with Redis keeping
the queue.  It is the Rust implementation of
[docket](https://github.com/chrisguidry/docket): the same concepts, the same
task behaviors, and the same Redis data model as pydocket, in Rust's idioms.

docket-rs is a library.  Your application opens a docket, registers its
tasks, and runs a worker.

```sh
cargo add docket-rs
cargo add serde --features derive
cargo add tokio --features full
```

## A task, a worker, and a producer

```rust,no_run
use std::time::Duration;

use docket::{Docket, ExponentialRetry, Task, Worker};
use serde::{Deserialize, Serialize};

// The argument type names the task.  Producers need only this type.
#[derive(Serialize, Deserialize, Task)]
#[task(name = "charge", output = Receipt)]
pub struct Charge {
    pub customer: u64,
    pub cents: u64,
}

#[derive(Serialize, Deserialize)]
pub struct Receipt {
    pub id: String,
}

#[tokio::main]
async fn main() -> docket::Result<()> {
    let docket = Docket::connect("orders", "redis://localhost:6379/0").await?;

    // Workers register a handler, with the behaviors that change how it runs.
    docket
        .register(|ctx, args: Charge| async move {
            println!("charging {} on attempt {}", args.customer, ctx.attempt());
            Ok::<_, std::io::Error>(Receipt { id: format!("r-{}", args.customer) })
        })
        .with(ExponentialRetry::attempts(5).minimum_delay(Duration::from_secs(1)));

    // Producers add tasks, now or later.  A key makes the add idempotent.
    let execution = docket.add(Charge { customer: 7, cents: 1999 }).key("order-9").await?;

    Worker::new(docket.clone()).run_until_finished().await?;
    let receipt = execution.result().await?;
    assert_eq!(receipt.id, "r-7");
    Ok(())
}
```

## Inspecting a run

Inside a handler, `ctx.redelivered()` tells you whether another worker's
delivery was taken over. `ctx.retry()` gives the retry policy, including
the attempt limit and the delay for this attempt. Read the progress count,
total and message together with `ctx.progress().snapshot().await?`.

`docket.execution("order-9").await?` looks up the current arguments,
attempt, generation and result key. After a replacement,
`execution.is_superseded().await?` on that lookup and
`ctx.is_superseded().await?` in the older handler both return true.
A receipt from `add` has generation zero and can't detect replacement.
If the task fails, `result().await` returns `Error::TaskFailed` with the
message and, when available, the handler's declared error type name.

## Behaviors

| Behavior | What it does |
|---|---|
| `Retry`, `ExponentialRetry` | Runs a failed task again, after a fixed or a doubling delay.  A handler can return `ForcedRetry` to choose the delay. |
| `Timeout` | Stops a task that runs too long.  The task can extend its own deadline. |
| `Perpetual` | Runs a task again after each run.  `.automatic()` makes every worker add it at startup. |
| `Cron` | Runs a task on a cron schedule, in a time zone. |
| `ConcurrencyLimit` | Caps how many copies run at once, for the whole task or per value of an argument field. |
| `Debounce` | Runs a task once after its calls stop coming. |
| `Cooldown` | Drops calls that come too soon after the last run. |
| `RateLimit` | Caps runs per sliding window, waiting for room or dropping the excess. |

To give every task on one worker a deadline, use
`Worker::new(docket).with(Timeout::after(Duration::from_secs(30)))`.
Other workers keep their own settings. If a task already has a timeout,
that worker fails the run before calling the handler. Attaching two
runtime, failure or completion hooks to one registration or one worker
panics at the second `with`. The same applies to two concurrency limits
or two debounces. Use `try_with` for a configuration you need to validate.

Your own behaviors plug into the same four hooks: admission, runtime,
failure, and completion.  See `docket::behaviors`.

## Times

docket-rs's API gives times as `docket::Timestamp`, an instant to the
nanosecond.  A `Cron` schedule is read in a `docket::TimeZone`.  `.at()`,
`replace()`, and `ForcedRetry::at` take anything that converts into a
`Timestamp`, such as a `SystemTime`.

jiff 1's `Timestamp` and `tz::TimeZone` convert to and from docket's with
`From`, without a feature, so `.at()` and `Cron::timezone` take jiff's types
as they are.  These features add conversions for other crates' types:

| Feature | Converts |
|---|---|
| `chrono` | `chrono::DateTime` to `Timestamp`, and `Timestamp` to `DateTime<Utc>` |
| `chrono-tz` | `chrono_tz::Tz` to `TimeZone`, by its IANA name |

`TimeZone::get` and the `chrono-tz` conversion look zones up by name in the
system's time zone database, such as `/usr/share/zoneinfo`.  When the system
has no database, as on scratch images or Alpine images without `tzdata`, or
its database has no zone by that name, they read a copy built
into the binary by the `tzdb-bundle` feature.  The feature is on by default
and adds about 230 KB to a release build.  If you turn off default features,
add `tzdb-bundle` back unless every image you run on has a time zone
database.

```rust
use std::time::Duration;

use docket::{Cron, TimeZone, Timestamp};

# fn main() -> docket::Result<()> {
let in_an_hour = Timestamp::now() + Duration::from_secs(3600);
let standup = Cron::new("0 9 * * 1-5")?.timezone(TimeZone::get("America/Los_Angeles")?);
# let _ = (in_an_hour, standup);
# Ok(())
# }
```

## Redis

A docket URL is `redis://`, `rediss://`, `unix://`, `redis+cluster://`,
`redis+sentinel://host:port/service`, or `memory://`.  docket-rs is tested
with Redis 6.2 and 8.10, Redis 8.10 in cluster mode, with ACLs, and behind
Sentinel, and Valkey 8.0 and 9.1.

`rediss://`, `rediss+cluster://`, and `rediss+sentinel://` connect over TLS
through rustls.  The default `tls` feature brings rustls without a crypto
backend, so it uses the one your build already has.  rustls with its default
features brings `aws-lc-rs`.  If your build has no backend, turn on
`tls-ring`:

```sh
cargo add docket-rs --features tls-ring
```

For a standalone Redis signed by a private CA, give the worker a PEM
bundle such as `rediss://redis:6379/0?ssl_ca_certs=/etc/redis/ca.pem`.
Redis Cluster and Sentinel URLs reject this option. A
`rediss+sentinel://` URL uses TLS for both discovery and the primary.
`sentinel_username` and `sentinel_password` authenticate to the Sentinels
even when a credentials provider supplies the primary's credentials.
A URL with an unsupported option fails at connect and names that option.
Use the builder for timeouts and TCP keepalive.

With no backend, the first `rediss://` connect panics.  With two backends,
every rustls config in the process panics, the application's own included,
unless it calls `rustls::crypto::CryptoProvider::install_default` first.
Without TLS, turn off the default features, and keep the bundled time zone
database (see Times):

```sh
cargo add docket-rs --no-default-features --features tzdb-bundle
```

On a cluster, a subscription, such as a worker's cancellation listener, opens
on the primary that owns the docket's hash slot.  docket-rs remembers the
cluster's nodes, and reads them again after a subscription fails to open or
loses its connection.  Each read asks the remembered nodes and the URL's
address together, and uses the first reply that covers every hash slot and
comes from a node that the last complete reply listed.  Once any other reply
names the slot's primary, the read waits at most one more second for a better
one, and then uses the reply that covers the most slots.  If the docket knows
no other nodes yet, it asks only the URL's address.  When no read succeeds, or the
primary does not answer, the subscription opens on the URL's address.  Each new
`subscribe()`, and each `result()` that waits for its run to end, also checks
that the slot still has the same primary, unless another one confirmed that
within the last second, and opens again on the new primary if it does not.  A
`result()` reads the run's state and output while its subscription opens, and
when the run has already ended, it returns that outcome and drops the
subscription, so it neither checks the primary nor fails when subscriptions
fail.

The first connection for the docket's commands remembers peers even if the
producer never subscribes.  If a command fails with `CLUSTERDOWN`, the next
command opens a new connection.  It asks peers other than the last primary
which node owns the slot, because an isolated primary may still answer at the
URL's address.  When a complete slot map drops the old primary, the docket
also replaces its shared command connection.  Otherwise new connections try
the URL first and ask peers if that fails.  The docket cannot recover if
both the URL's address and all remembered nodes are gone.

A worker checks the cancellation listener's primary before it starts running
tasks and again at each heartbeat, every 2 seconds by default.  When the
listener is not subscribed on that primary, because another node has taken
over the slot or because the listener opened on the URL's address, it
subscribes there.  It keeps reading its old
subscription until a tenth of a second after the new one is open, because the
cluster bus can bring a cancel to the old node later than to the new one.  If
the old primary is removed from the cluster but keeps running, the worker
misses only the cancels sent between the removal and that move.

A `result()` or `subscribe()` that is already open checks the slot's primary
at the same interval, with an `EXISTS` on the run's key followed by `CLUSTER
SLOTS`, so that the node serving the docket's keys answers.  It skips the check
when another subscription or the worker confirmed the same primary within the
last second.  When the subscription is not on the primary, it subscribes there,
reads the run's state and progress again, and drops the old subscription.  The
stream then repeats the current state and progress, and can skip a change that
only the old subscription would have delivered.  If the new primary refuses the subscription, the old
one stays and the next check tries again.  The checks run only while the
caller polls the stream, as `result()` does while it waits; a stream that sits
unpolled checks when it is next polled.  A wait on a primary that is removed
from the cluster but keeps running hears the run end after its first check that
finds the move, an interval or a little more after it.

docket-rs does not follow a URL whose host name starts leading to another
cluster while the old cluster keeps running.  Connections that open after the
change, such as a worker's reader after a lost connection, reach the new
cluster.  The shared command connection stays on the old cluster until that
connection closes.  A worker's cancellation listener subscribes on the old
cluster again each time its subscription drops, for as long as the old cluster
answers, and moves to the new one only after the shared command connection
does.  Until then a worker can run tasks from the new cluster while it writes
heartbeats and results to the old one, and it hears no cancel published on the
new cluster.
Restart workers and producers after you point the URL at another cluster.

Every connection docket-rs opens to a Redis server gives up on a connect after
10 seconds, and uses TCP keepalive to find a Redis that vanished without
closing the connection.  As in pydocket, a command waits for Redis as long as
it takes, because some of docket's Lua scripts, such as clearing a large
docket, run for a long time.  Commands to a cluster retry up to 10 times,
waiting from 10 milliseconds to 1 second, so they survive the redirects of a
slot migration.  They wait about 5 seconds at most in all, less than a cluster
failover takes, so a command sent during a failover fails, and a worker
reconnects.

Opening a connection for commands to a cluster can take longer than 10 seconds
while a node does not answer, because it connects to every node and asks one of
them for the cluster's slots.  It gives up after 5 times the connection
timeout, 50 seconds by default.  Finding a primary through remembered peers
can take one connection timeout.  Opening the connection through that primary
gets its own five timeouts.  With a response timeout, that timeout limits
each of these commands instead, except for `docket.redis()`, which never has
one.

`Docket::builder` changes each of these, and sets a response timeout:

```rust,no_run
use std::time::Duration;

use docket::Docket;

#[tokio::main]
async fn main() -> docket::Result<()> {
    let docket = Docket::builder("orders", "redis+cluster://node-1:6379")
        .connection_timeout(Duration::from_secs(5))
        .response_timeout(Duration::from_secs(10))
        .retries(10)
        .retry_backoff(Duration::from_millis(10), Duration::from_secs(1))
        .tcp_keepalive(Duration::from_secs(30), Duration::from_secs(5), 3)
        .connect()
        .await?;
    Ok(())
}
```

With a response timeout, blocking reads, such as a worker's wait for new
tasks, block for at most half of it, so a short response timeout makes them
poll more often.  A Lua script that runs longer than the response timeout
fails with a timeout, though Redis still finishes it.

On `redis+sentinel://`, the timeouts reach the master but not the Sentinels.
redis-rs asks the Sentinels for the master, and checks the master's role, on
connections of its own that give up after 1 second to connect and 500
milliseconds to answer, and docket-rs cannot change those.  Only TCP keepalive
reaches the Sentinels themselves.

`memory://`, behind the `memory` feature, runs an in-process Redis, so your
own tests need no server.  Each `memory://` URL keeps its data for the life of
the process, as in pydocket, so a docket opened again on a URL finds what the
last one left there:

```sh
cargo add docket-rs --dev --features memory
```

An application that keeps keys of its own in the docket's Redis reaches them
with `Docket::redis`, which opens a redis-rs connection on any of these URLs,
`memory://` included.  As with pydocket's `docket.redis()`, commands on it
have no response timeout, whatever the docket's is.

A test can move a `memory://` docket's clock with `docket::testing::advance_time`,
or have idle workers skip ahead to the next scheduled task with
`docket::testing::skip_idle_time`, so that perpetual intervals and retry
delays take no real time.  Skipping assumes one worker per `memory://` URL,
because an idle worker moves the clock that busy workers share.

[`examples/testing.rs`](examples/testing.rs) is a small application with the
tests it writes for its tasks this way.

## Logs, metrics, and traces

docket-rs logs, counts, and traces the same things as pydocket, with the same
names, so one dashboard reads both.

- Logs go through `tracing`.  Each run logs when it starts and ends, inside a
  span with the docket, worker, task, key, and attempt.  A run's log lines
  show only the argument fields marked `#[task(logged)]`, or
  `#[task(logged(length_only))]` for a collection's length.
- Metrics and spans go through the `opentelemetry` API, and record nothing
  until you install a meter provider or a tracer provider.  A docket binds to
  the global providers when it connects, so install them first.
- Each message carries the trace context of the span that added it, and each
  run's span starts a new trace that links back to that span.  Install a text
  map propagator, such as `TraceContextPropagator`, for the links.  With
  `Worker::parent_task_spans(true)`, or `--parent-task-spans` on the command
  line, the run's span is a child of that span instead, so the run appears
  inside the trace that scheduled it.  The link is kept either way.
- The `prometheus` feature serves the metrics in the Prometheus text format,
  the way pydocket's `--metrics-port` does: see `docket::prometheus`.

## Command line

docket-rs ships no worker binary.  The `cli` feature gives your binary the
worker options of pydocket's `docket worker`, as a clap struct to flatten into
your own command line: see `docket::cli::WorkerArgs`.  It includes
`--metrics-port` and `--healthcheck-port`.

To use the worker's logging options, install the subscriber from
`cli.worker.logging_subscriber()` at startup. `--logging-level` and
`DOCKET_LOGGING_LEVEL` select `DEBUG`, `INFO` (the default), `WARNING`,
`ERROR`, or `CRITICAL`. Tracing treats the last two as errors.
`--logging-format` and `DOCKET_LOGGING_FORMAT` select `rich`, `plain`, or
`json`. The default is rich on a terminal and plain elsewhere. If your
application already installs a subscriber, it can use the parsed
settings directly. The worker leaves that subscriber in place.

It also gives your binary pydocket's commands for operating a docket:
`snapshot`, `workers ls`, `workers for-task`, `strike`, `strikes`, `restore`, `clear`,
and `watch`, as the clap subcommand `docket::cli::Command`.  pydocket's own
CLI can't serve a docket that docket-rs workers use, because it reads task
arguments and strike values as pickles, and docket-rs writes JSON.  Put the
commands under a subcommand of your worker binary, and an operator can run
them in a container that has no shell and no Python:

```rust,no_run
# #[cfg(feature = "cli")]
# mod example {
use clap::{Parser, Subcommand};

#[derive(Parser)]
struct Cli {
    #[command(flatten)]
    worker: docket::cli::WorkerArgs,
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// Inspect and manage the docket.
    #[command(subcommand)]
    Docket(docket::cli::Command),
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    let cli = Cli::parse();
    tracing::subscriber::set_global_default(cli.worker.logging_subscriber()).unwrap();
    let ran = match cli.worker.docket().await {
        Ok(docket) => match &cli.command {
            Some(Commands::Docket(command)) => command.run(&docket).await,
            None => {
                // Register your tasks here.
                cli.worker.run(&docket).await
            }
        },
        Err(error) => Err(error),
    };
    if let Err(error) = ran {
        eprintln!("Error: {error}");
        return std::process::ExitCode::FAILURE;
    }
    std::process::ExitCode::SUCCESS
}
# }
# fn main() {}
```

```bash
kubectl exec deploy/my-worker -- my-worker docket snapshot
kubectl exec deploy/my-worker -- my-worker docket strike charge customer == int:7
kubectl exec deploy/my-worker -- my-worker docket restore charge customer == int:7
```

The commands connect with the worker's `--docket` and `--url` options, or
`DOCKET_NAME` and `DOCKET_URL`, so they reach the same docket as the worker.
Those options come before the subcommand: `my-worker --docket orders docket
snapshot`.  The `cli` feature also builds a `docket-rs` binary with the same
commands. Install it with `cargo install docket-rs --features cli,tls-ring`
to use it with TLS.

The names, arguments, and output follow pydocket's, with these differences:

- The tables have no colors and don't wrap to the terminal.
- `snapshot` adds an `Arguments` column with each task's arguments as JSON,
  and has no `--tasks` option.
- `strikes` lists the active rules. `strikes --reset` sends a restore for
  each listed rule. Both commands stop if the initial list takes longer
  than 10 seconds to load. Workers can see restores one at a time.
- Upgrade all workers and producers to 0.35 before deploying 0.36. After
  100 strike or restore instructions, a writer tries to replace the
  history with a snapshot of active rules. An empty snapshot clears stale
  rules when a worker reconnects. Clients older than 0.35 cannot read a
  snapshot, so they can miss strikes or restores after compaction.
- A strike's value is JSON.  Text is a string, and `str:`, `int:`, `float:`,
  `bool:`, and `json:` prefixes give the type, such as `int:7`, or
  `json:[1,10]` for `between`.  pydocket takes any Python type there.
- A pydocket worker can't read a strike that these commands write, just as
  a docket-rs worker can't read one that pydocket's CLI writes.  Strike a
  docket from the CLI of the workers that run it.
- `watch` prints a line for each change in place of a live panel, and fails
  when the docket doesn't know the key.

## Working on docket-rs

Run the tests from `rust/`.  They use `memory://` unless `DOCKET_TEST_URL`
names another server, and `scripts/test-redis.sh` starts one in Docker:

```bash
cargo test --workspace --all-features
DOCKET_TEST_URL=$(scripts/test-redis.sh redis:8.10 cluster) cargo test --workspace --all-features
```

`scripts/test-backends.sh` runs them against several backends in turn, as CI
does, and starts and removes each backend's Redis around its run:

```bash
scripts/test-backends.sh memory redis-8 redis-8-cluster redis-8-sentinel
```

CI measures coverage on nightly across `memory://`, Redis, a cluster, and
Sentinel together, and requires 100% of lines, regions, and functions.
