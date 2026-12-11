//! Running a task once after its calls settle, on a worker.

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use docket::{Debounce, Docket, Execution, State, Task, Worker};
use serde::{Deserialize, Serialize};

use crate::support::{Noop, docket, within, worker};

/// Registers `Noop` with a debounce of `settle`, counting its runs.
fn counted(docket: &Docket, settle: Duration) -> Arc<AtomicU32> {
    let runs = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&runs);
    docket
        .register(move |_ctx, _: Noop| {
            counter.fetch_add(1, Ordering::SeqCst);
            async { Ok::<_, std::io::Error>(()) }
        })
        .with(Debounce::new(settle));
    runs
}

#[tokio::test]
async fn debounce_runs_once_after_calls_settle() {
    let docket = docket().await;
    let runs = counted(&docket, Duration::from_millis(200));
    for _ in 0..3 {
        docket.add(Noop).await.unwrap();
    }

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "numbered")]
struct Numbered {
    n: u32,
}

/// A worker moves due tasks every 250 ms by default, so a call that waits
/// 25 ms to settle comes back up to 250 ms later, after ten settles have
/// passed.  Its keys have to last until it does.
#[tokio::test]
async fn a_short_settle_runs_on_a_worker_with_default_intervals() {
    let docket = docket().await;
    let runs = counted(&docket, Duration::from_millis(25));
    docket.add(Noop).await.unwrap();

    within(6, Worker::new(docket.clone()).run_until_finished())
        .await
        .unwrap();

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

/// Waits until the debounce has put `execution` back on the queue to wait
/// out its settle.
async fn rescheduled<T>(execution: &Execution<T>) {
    within(10, async {
        while execution.status().await.unwrap().unwrap().state != State::Scheduled {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

/// The first call becomes the winner, and the calls after it are dropped.
/// The later calls are added once the first is waiting out its settle,
/// because a worker admits the calls it reads in one batch concurrently.
#[tokio::test]
async fn a_burst_runs_once_as_its_first_call() {
    let docket = docket().await;
    let ran = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&ran);
    docket
        .register(move |_ctx, task: Numbered| {
            record.lock().unwrap().push(task.n);
            async { Ok::<_, std::io::Error>(()) }
        })
        .with(Debounce::new(Duration::from_secs(1)));

    let first = docket.add(Numbered { n: 1 }).await.unwrap();
    let running = tokio::spawn(worker(&docket).run_until_finished());
    rescheduled(&first).await;
    for n in 2..=3 {
        docket.add(Numbered { n }).await.unwrap();
    }
    within(10, running).await.unwrap().unwrap();

    assert_eq!(*ran.lock().unwrap(), vec![1]);
}

/// Cancels `execution` once the debounce has rescheduled it to wait out its
/// settle, and lets the worker finish.
async fn cancel_once_rescheduled(docket: &Docket, execution: &Execution<()>) {
    let running = tokio::spawn(worker(docket).run_until_finished());
    rescheduled(execution).await;
    docket.cancel(execution.key()).await.unwrap();
    within(10, running).await.unwrap().unwrap();
}

/// A cancelled winner never comes back.  After ten settles with no call, the
/// next call takes the scope over and runs after its own settle.
#[tokio::test]
async fn a_call_after_a_cancelled_winner_and_a_quiet_spell_runs() {
    let docket = docket().await;
    let runs = counted(&docket, Duration::from_millis(200));
    let winner = docket.add(Noop).await.unwrap();
    cancel_once_rescheduled(&docket, &winner).await;

    tokio::time::sleep(Duration::from_secs(3)).await;
    docket.add(Noop).await.unwrap();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

/// Once a cancelled winner's keys expire, a call under its key is a new
/// call: it waits out a settle, and the call after it in the same burst is
/// dropped.
#[tokio::test]
async fn a_burst_after_a_cancelled_winner_reuses_its_key_and_runs_once() {
    let docket = docket().await;
    let runs = counted(&docket, Duration::from_millis(200));
    let winner = docket.add(Noop).key("customer-1").await.unwrap();
    cancel_once_rescheduled(&docket, &winner).await;

    tokio::time::sleep(Duration::from_secs(3)).await;
    docket.add(Noop).key("customer-1").await.unwrap();
    docket.add(Noop).key("customer-1-again").await.unwrap();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

/// A key that is cancelled, added again after a quiet spell, and cancelled
/// again leaves nothing behind: a lone call ten settles later runs.
#[tokio::test]
async fn a_lone_call_after_a_winner_cancelled_twice_runs() {
    let docket = docket().await;
    let runs = counted(&docket, Duration::from_millis(200));
    for _ in 0..2 {
        let winner = docket.add(Noop).key("customer-1").await.unwrap();
        cancel_once_rescheduled(&docket, &winner).await;
        tokio::time::sleep(Duration::from_secs(3)).await;
    }

    docket.add(Noop).key("later-call").await.unwrap();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

/// With 1 s scheduler passes, ten 200 ms settles still cover the winner's
/// trip, so the keys last 2 s and a lone call 3 s after the cancel runs.
#[tokio::test]
async fn a_lone_call_after_a_cancelled_winner_runs_on_a_slow_scheduler() {
    let docket = docket().await;
    let runs = counted(&docket, Duration::from_millis(200));
    let slow = || worker(&docket).scheduling_resolution(Duration::from_secs(1));
    let winner = docket.add(Noop).key("cancelled").await.unwrap();
    let running = tokio::spawn(slow().run_until_finished());
    within(10, async {
        while winner.status().await.unwrap().unwrap().state != State::Scheduled {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    docket.cancel(winner.key()).await.unwrap();
    within(10, running).await.unwrap().unwrap();

    tokio::time::sleep(Duration::from_secs(3)).await;
    docket.add(Noop).key("lone-call").await.unwrap();
    within(10, slow().run_until_finished()).await.unwrap();

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}
