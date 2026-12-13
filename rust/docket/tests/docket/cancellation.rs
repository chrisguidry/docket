//! Cancelling tasks that a worker holds: parked on a concurrency limit, or
//! running while Redis comes and goes.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use docket::{ConcurrencyLimit, Docket, Execution, State};
use redis::AsyncCommands;
use redis::streams::StreamRangeReply;
use tokio::sync::Notify;

use crate::cluster::running;
use crate::logs::Logs;
use crate::support::proxy::Proxy;
use crate::support::{Echo, Noop, docket, docket_through, proxy, within, worker};
use crate::undecodable::{PICKLED, docket_key};

/// Whether the docket has a safeguard scheduled for a parked task.
async fn safeguard_scheduled(docket: &Docket) -> bool {
    let snapshot = docket.snapshot().await.unwrap();
    snapshot
        .future
        .iter()
        .any(|task| task.key.starts_with("__safeguard__:"))
}

/// Records each run and holds the slot until the test lets it go.
#[derive(Default)]
struct Held {
    ran: Mutex<Vec<String>>,
    started: Notify,
    release: Notify,
}

fn register_held(docket: &Docket) -> Arc<Held> {
    let held = Arc::new(Held::default());
    let recorded = Arc::clone(&held);
    docket
        .register(move |_ctx, args: Echo| {
            let held = Arc::clone(&recorded);
            async move {
                held.ran.lock().unwrap().push(args.text.clone());
                held.started.notify_one();
                held.release.notified().await;
                Ok::<_, std::io::Error>(args.text)
            }
        })
        .with(ConcurrencyLimit::new(1));
    held
}

/// Adds a task that runs and one that parks behind it, and waits until the
/// second is parked.
async fn park_one(docket: &Docket, held: &Held) -> Execution<String> {
    docket.add(Echo::new("first")).await.unwrap();
    // Concurrent admissions can take the slot in either order.
    within(10, held.started.notified()).await;
    let parked = docket.add(Echo::new("second")).await.unwrap();
    within(10, async {
        while !safeguard_scheduled(docket).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    parked
}

#[tokio::test]
async fn cancelling_a_parked_task_takes_it_out_of_line() {
    let docket = docket().await;
    let held = register_held(&docket);
    let run = tokio::spawn(worker(&docket).concurrency(2).run_until_finished());
    let parked = park_one(&docket, &held).await;

    docket.cancel(parked.key()).await.unwrap();
    within(10, async {
        while safeguard_scheduled(&docket).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    held.release.notify_one();
    within(10, run).await.unwrap().unwrap();

    assert_eq!(*held.ran.lock().unwrap(), ["first"]);
    assert_eq!(
        parked.status().await.unwrap().unwrap().state,
        State::Cancelled
    );
}

/// A task that pydocket added has pickled arguments in its runs hash, which
/// the worker reads to find the task's place in line.
#[tokio::test]
async fn cancelling_a_parked_task_with_pickled_arguments_takes_it_out_of_line() {
    let (logs, _guard) = Logs::capture();
    let docket = docket().await;
    let held = register_held(&docket);
    let run = tokio::spawn(worker(&docket).concurrency(2).run_until_finished());
    let parked = park_one(&docket, &held).await;
    let runs = docket_key(&docket, &format!("runs:{}", parked.key()));
    let mut redis = docket.redis().await.unwrap();
    let () = redis.hset(&runs, "kwargs", PICKLED).await.unwrap();
    let waiters: String = redis.hget(&runs, "waiter_stream").await.unwrap();
    let entry: String = redis.hget(&runs, "waiter_entry_id").await.unwrap();

    docket.cancel(parked.key()).await.unwrap();
    within(10, async {
        while safeguard_scheduled(&docket).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    held.release.notify_one();
    within(10, run).await.unwrap().unwrap();

    let line: StreamRangeReply = redis.xrange(&waiters, &entry, &entry).await.unwrap();
    assert_eq!(line.ids.len(), 0);
    assert!(!logs.contains("cleaning up a cancelled waiter failed"));
}

/// A parked task's runs hash with a value outside its arguments that is not
/// UTF-8 text cannot be read, so the worker logs the cleanup it skipped.
#[tokio::test]
async fn a_worker_logs_a_parked_task_whose_runs_hash_cannot_be_read() {
    let (logs, _guard) = Logs::capture();
    let docket = docket().await;
    let held = register_held(&docket);
    let run = tokio::spawn(worker(&docket).concurrency(2).run_until_finished());
    let parked = park_one(&docket, &held).await;
    let runs = docket_key(&docket, &format!("runs:{}", parked.key()));
    let mut redis = docket.redis().await.unwrap();
    let () = redis.hset(&runs, "worker", PICKLED).await.unwrap();

    docket.cancel(parked.key()).await.unwrap();
    within(10, logs.wait_for("cleaning up a cancelled waiter failed")).await;
    held.release.notify_one();
    within(10, run).await.unwrap().unwrap();

    assert!(logs.contains("field is not UTF-8 text"));
}

#[rstest::rstest]
#[case::reading_the_run(|proxy: &Proxy| proxy.fail("HGETALL", 1))]
#[case::leaving_the_line(
    |proxy: &Proxy| proxy.fail_script(include_str!("../../lua/cancel_cleanup.lua"), 1)
)]
#[tokio::test]
async fn a_worker_logs_a_parked_task_it_could_not_take_out_of_line(#[case] arm: fn(&Proxy)) {
    let Some(proxy) = proxy().await else { return };
    let (logs, _guard) = Logs::capture();
    let docket = docket_through(&proxy).await;
    let held = register_held(&docket);
    let logged = logs.clone();
    let run = tokio::spawn(worker(&docket).concurrency(2).run_until(async move {
        logged
            .wait_for("cleaning up a cancelled waiter failed")
            .await;
    }));
    let parked = park_one(&docket, &held).await;

    arm(&proxy);
    docket.cancel(parked.key()).await.unwrap();
    logs.wait_for("cleaning up a cancelled waiter failed").await;
    held.release.notify_one();

    within(20, run).await.unwrap().unwrap();
    assert!(logs.contains("injected failure"));
}

#[tokio::test]
async fn the_cancel_listener_skips_a_message_that_is_not_text() {
    let docket = docket().await;
    let (execution, run) = running(&docket).await;

    let mut redis = docket.redis().await.unwrap();
    let channel = docket_key(&docket, "cancel:unknown");
    let _: () = redis.publish(channel, PICKLED).await.unwrap();
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(status.state, State::Cancelled);
}

#[tokio::test]
async fn the_cancel_listener_listens_again_after_redis_drops_it() {
    let (logs, _guard) = Logs::capture();
    let Some(proxy) = proxy().await else { return };
    let docket = docket_through(&proxy).await;
    let started = Arc::new(Notify::new());
    let signal = Arc::clone(&started);
    docket.register(move |_ctx, _: Noop| {
        signal.notify_one();
        std::future::pending::<Result<(), std::io::Error>>()
    });
    let execution = docket.add(Noop).await.unwrap();
    let run = tokio::spawn(
        worker(&docket)
            .reconnection_delay(Duration::from_millis(50))
            .run_until_finished(),
    );
    within(10, started.notified()).await;

    // The listener waits a second after Redis drops it, and another after
    // its next attempt fails while Redis is still away.
    proxy.cut();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    proxy.heal();
    within(20, async {
        while !run.is_finished() {
            let _ = docket.cancel(execution.key()).await;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await;

    within(10, run).await.unwrap().unwrap();
    assert_eq!(
        execution.status().await.unwrap().unwrap().state,
        State::Cancelled
    );
    assert!(logs.contains("reconnecting... error=the subscription ended"));
}

/// An ACL that leaves out the cancel pattern refuses the subscription on
/// every attempt, and only Redis's error names the missing permission.
#[tokio::test]
async fn the_cancel_listener_logs_why_redis_refused_it() {
    let (logs, _guard) = Logs::capture();
    let Some(proxy) = proxy().await else { return };
    let docket = docket_through(&proxy).await;
    proxy.always_fail_with("PSUBSCRIBE", "NOPERM no access to the channel");

    let running = tokio::spawn(worker(&docket).run_forever());

    logs.wait_for("Redis error in cancellation listener, reconnecting... error=")
        .await;
    assert!(logs.contains("no access to the channel"));
    running.abort();
}
