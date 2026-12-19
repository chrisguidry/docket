//! What a stopping worker does with the read it is waiting in.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

use docket::{Docket, State};
use redis::AsyncCommands;
use redis::streams::{
    StreamInfoConsumersReply, StreamPendingCountReply, StreamPendingReply, StreamReadOptions,
    StreamReadReply,
};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::logs::Logs;
use crate::support::{Echo, Noop, docket, shared_url, within, worker};

const GROUP: &str = "docket-workers";

/// The prefix of the docket's keys, which is a hash tag on a cluster.
pub fn prefix(docket: &Docket, url: &str) -> String {
    if url.starts_with("redis+cluster://") {
        format!("{{{}}}", docket.name())
    } else {
        docket.name().to_owned()
    }
}

/// The suite's server in database 2 where the server has more than one, so
/// that CLIENT LIST can tell this test's connections from other tests'.
fn own_database(url: &str) -> String {
    match url.split_once("://") {
        Some(("redis+cluster", _)) => url.to_owned(),
        Some(("redis+sentinel", _)) => format!("{url}/2"),
        _ => format!("{}/2", url.rsplit_once('/').unwrap().0),
    }
}

/// Waits until a worker in the docket's database waits in a blocking read.
/// On a cluster, which has one database, it waits until `consumer` is in the
/// docket's group instead: Redis 7 and later add a consumer to its group in
/// the read that blocks, which Redis 6.2 does not.
async fn parked(docket: &Docket, url: &str, consumer: &str) {
    let stream = format!("{}:stream", prefix(docket, url));
    let mut redis = docket.redis().await.unwrap();
    let cluster = url.starts_with("redis+cluster://");
    within(10, async {
        loop {
            let waiting = if cluster {
                let reply: redis::RedisResult<StreamInfoConsumersReply> =
                    redis.xinfo_consumers(&stream, GROUP).await;
                reply.is_ok_and(|reply| reply.consumers.iter().any(|c| c.name == consumer))
            } else {
                let clients: String = redis::cmd("CLIENT")
                    .arg("LIST")
                    .query_async(&mut redis)
                    .await
                    .unwrap();
                clients.lines().any(blocked_in_xreadgroup_on_database_2)
            };
            if waiting {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// Whether a line of CLIENT LIST is a client of database 2 blocked in
/// XREADGROUP.
fn blocked_in_xreadgroup_on_database_2(client: &str) -> bool {
    let fields: Vec<&str> = client.split_whitespace().collect();
    fields.contains(&"db=2")
        && fields.contains(&"cmd=xreadgroup")
        && fields.iter().any(|field| {
            field
                .strip_prefix("flags=")
                .is_some_and(|flags| flags.contains('b'))
        })
}

/// Adds a task from another thread and waits for it there, so nothing on
/// this test's runtime runs until Redis has added it.
fn add_while_frozen(docket: &Docket, url: &str, key: &str) {
    let (name, url, key) = (docket.name().to_owned(), url.to_owned(), key.to_owned());
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let docket = Docket::connect(name, url).await.unwrap();
            docket.add(Noop).key(key).await.unwrap();
        });
    })
    .join()
    .unwrap();
}

/// How many deliveries the docket's workers took and have not acknowledged.
pub async fn pending(docket: &Docket, url: &str) -> usize {
    let stream = format!("{}:stream", prefix(docket, url));
    let mut redis = docket.redis().await.unwrap();
    let reply: StreamPendingReply = redis.xpending(stream, GROUP).await.unwrap();
    reply.count()
}

/// Redis serves a blocking read from the XADD that wakes it, even when the
/// worker has stopped waiting for the reply, and puts the entry in that
/// worker's pending list.  A stopping worker that walked away from its read
/// would leave the task there until the redelivery timeout.
///
/// memory:// serves a waiting read only when the read's session task runs,
/// on this test's runtime, and whether that comes before the worker closes
/// its connection is up to the scheduler.  src/worker/tests.rs adds the task
/// on the runtime's own thread to cover memory://.
#[tokio::test]
async fn a_task_added_as_a_waiting_worker_stops_goes_to_the_next_worker() {
    let suite = crate::support::url();
    if suite.starts_with("memory://") {
        return;
    }
    let url = own_database(&suite);
    let docket = Docket::connect(format!("docket-test-{}", uuid::Uuid::now_v7()), &url)
        .await
        .unwrap();
    let redelivered = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&redelivered);
    docket.register(move |ctx: docket::Context, _: Noop| {
        seen.store(ctx.redelivered(), Ordering::SeqCst);
        async { Ok::<_, std::io::Error>(()) }
    });
    // Another holder of the sweep's lease keeps the stopping worker from
    // sweeping, so its read is the first command that names it a consumer.
    let lease = format!("{}:leases:redelivery-sweep", prefix(&docket, &url));
    let mut redis = docket.redis().await.unwrap();
    let _: () = redis.set_ex(lease, "elsewhere", 600).await.unwrap();
    let shutdown = CancellationToken::new();
    let stopping = tokio::spawn(
        worker(&docket)
            .name("stopping")
            .minimum_check_interval(Duration::from_secs(30))
            .run_until(shutdown.clone().cancelled_owned()),
    );
    parked(&docket, &url, "stopping").await;

    shutdown.cancel();
    add_while_frozen(&docket, &url, "added-at-shutdown");
    within(10, stopping).await.unwrap().unwrap();

    assert_eq!(pending(&docket, &url).await, 0);
    within(10, worker(&docket).name("successor").run_until_finished())
        .await
        .unwrap();
    let execution = docket
        .execution("added-at-shutdown")
        .await
        .unwrap()
        .unwrap();
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(
        (status.state, status.worker.as_deref()),
        (State::Completed, Some("successor"))
    );
    // The stopping worker's read took the task and handed it back.
    assert!(redelivered.load(Ordering::SeqCst));
}

/// What a worker logs as it drops a stream entry that is not a task.
const NOT_A_TASK: &str = "dropping a stream entry that is not a task";

/// A shutdown that comes once the worker has logged dropping a junk entry.
/// A sweep logs that partway through taking deliveries over, and `run_until`
/// polls its shutdown future each time the worker wakes, so the shutdown
/// comes after the sweep has taken every delivery before the junk entry and
/// before the worker does anything with them.
pub fn on_junk(logs: Logs) -> impl Future<Output = ()> + Send {
    std::future::poll_fn(move |_| {
        if logs.contains(NOT_A_TASK) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
}

/// How long a dead worker's deliveries sit before a stopping worker's sweep
/// takes them, which is that worker's redelivery timeout.  The deliveries are
/// backdated by this much, and the memory engine panics on Windows when that
/// reaches back past the machine's boot, so it stays short instead of the
/// default five minutes.
pub const SWEEP_AFTER: Duration = Duration::from_secs(10);

/// Adds a junk entry, and gives everything on the stream and every pending
/// delivery to a worker that died `SWEEP_AFTER` ago, so the next sweep of a
/// worker with that redelivery timeout takes them over, the junk entry last.
pub async fn abandon_with_junk(docket: &Docket, url: &str) {
    let stream = format!("{}:stream", prefix(docket, url));
    let mut redis = docket.redis().await.unwrap();
    let _: String = redis.xadd(&stream, "*", &[("junk", "1")]).await.unwrap();
    let _: redis::RedisResult<()> = redis.xgroup_create(&stream, GROUP, "0").await;
    let options = StreamReadOptions::default().group(GROUP, "dead");
    let _: StreamReadReply = redis
        .xread_options(&[&stream], &[">"], &options)
        .await
        .unwrap();
    let pending: StreamPendingCountReply = redis
        .xpending_count(&stream, GROUP, "-", "+", 10)
        .await
        .unwrap();
    let ids: Vec<String> = pending.ids.into_iter().map(|entry| entry.id).collect();
    let _: Vec<String> = redis::cmd("XCLAIM")
        .arg(&stream)
        .arg(GROUP)
        .arg("dead")
        .arg(0)
        .arg(&ids)
        .arg("IDLE")
        .arg(SWEEP_AFTER.as_millis())
        .arg("JUSTID")
        .query_async(&mut redis)
        .await
        .unwrap();
    expire_sweep_lease(docket, url).await;
}

/// Ends the sweep lease of whichever worker swept last, as a quarter of the
/// redelivery timeout would, so the next worker sweeps at once.
pub async fn expire_sweep_lease(docket: &Docket, url: &str) {
    let lease = format!("{}:leases:redelivery-sweep", prefix(docket, url));
    let _: () = docket.redis().await.unwrap().del(lease).await.unwrap();
}

/// Every pending delivery on the docket's stream.
async fn left_pending(docket: &Docket, url: &str) -> Vec<redis::streams::StreamPendingId> {
    let stream = format!("{}:stream", prefix(docket, url));
    let reply: StreamPendingCountReply = docket
        .redis()
        .await
        .unwrap()
        .xpending_count(&stream, GROUP, "-", "+", 10)
        .await
        .unwrap();
    reply.ids
}

/// Starts the task with key `running` on a worker that then dies.
async fn start_and_die(docket: &Docket) {
    let doomed = Docket::connect(docket.name(), shared_url(docket))
        .await
        .unwrap();
    let started = Arc::new(Notify::new());
    let signal = Arc::clone(&started);
    doomed.register(move |_ctx, _: Echo| {
        signal.notify_one();
        std::future::pending::<Result<String, std::io::Error>>()
    });
    docket
        .add(Echo::new("running"))
        .key("running")
        .await
        .unwrap();
    let run = tokio::spawn(worker(&doomed).name("doomed").run_forever());
    within(10, started.notified()).await;
    run.abort();
}

/// A stopping worker starts none of what its sweep took over.  It hands a
/// delivery nobody started back to the stream.  requeue.lua refuses a run
/// that the dead worker started, so the stopping worker gives that delivery
/// back its idle time, and the next sweep takes it instead of one a
/// redelivery timeout later.
#[tokio::test]
async fn deliveries_the_sweep_took_as_its_worker_stops_go_to_the_next_worker() {
    let (logs, _guard) = Logs::capture();
    let docket = docket().await;
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    start_and_die(&docket).await;
    docket.add(Echo::new("queued")).key("queued").await.unwrap();
    abandon_with_junk(&docket, &shared_url(&docket)).await;

    within(
        10,
        worker(&docket)
            .name("stopping")
            .redelivery_timeout(SWEEP_AFTER)
            .run_until(on_junk(logs.clone())),
    )
    .await
    .unwrap();

    // Only the run that the dead worker started is left, with the idle time
    // of a whole redelivery timeout, so the next sweep takes it however soon
    // it comes.
    let left = left_pending(&docket, &shared_url(&docket)).await;
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].consumer, "stopping");
    assert!(u128::try_from(left[0].last_delivered_ms).unwrap() >= SWEEP_AFTER.as_millis());
    assert!(logs.contains("Task \"running\" could not go back on the stream"));

    // The fleet sweeps once per sweep lease, a quarter of the timeout.  The
    // successor shares the stopping worker's redelivery timeout, as workers
    // in one fleet do, so the idle time it was given is enough.
    expire_sweep_lease(&docket, &shared_url(&docket)).await;
    let successor = worker(&docket)
        .name("successor")
        .redelivery_timeout(SWEEP_AFTER);
    within(10, successor.run_until_finished()).await.unwrap();

    for key in ["running", "queued"] {
        let execution = docket.execution(key).await.unwrap().unwrap();
        let status = execution.status().await.unwrap().unwrap();
        assert_eq!(
            (key, status.state, status.worker.as_deref()),
            (key, State::Completed, Some("successor"))
        );
    }
    assert_eq!(pending(&docket, &shared_url(&docket)).await, 0);
}
