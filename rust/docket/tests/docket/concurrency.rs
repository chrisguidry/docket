use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use docket::behaviors::{Admission, Admitted, Behavior, Hooks, NotAdmitted};
use docket::{ConcurrencyLimit, Context, Docket, State, Task, Timestamp};
use serde::{Deserialize, Serialize};

use crate::support::{Echo, Noop, docket, within, worker};

/// Counts how many handlers run at once, and the most that ever did.
#[derive(Default)]
struct Overlap {
    running: AtomicU32,
    most: AtomicU32,
}

impl Overlap {
    async fn hold(&self, duration: Duration) {
        let now = self.running.fetch_add(1, Ordering::SeqCst) + 1;
        self.most.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(duration).await;
        self.running.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Registers a task that holds its slot for `duration`, under `limit`.
fn overlapping<T: Task<Output = ()>>(
    docket: &Docket,
    limit: ConcurrencyLimit,
    duration: Duration,
) -> Arc<Overlap> {
    let overlap = Arc::new(Overlap::default());
    let held = Arc::clone(&overlap);
    docket
        .register(move |_ctx, _: T| {
            let held = Arc::clone(&held);
            async move {
                held.hold(duration).await;
                Ok::<_, std::io::Error>(())
            }
        })
        .with(limit);
    overlap
}

#[tokio::test]
async fn a_concurrency_limit_caps_the_task() {
    let docket = docket().await;
    let overlap = overlapping::<Noop>(&docket, ConcurrencyLimit::new(2), Duration::from_millis(50));
    for _ in 0..6 {
        docket.add(Noop).await.unwrap();
    }

    within(30, worker(&docket).concurrency(6).run_until_finished())
        .await
        .unwrap();

    assert_eq!(overlap.most.load(Ordering::SeqCst), 2);
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "per-customer")]
struct PerCustomer {
    customer: u32,
}

#[tokio::test]
async fn a_per_field_limit_counts_each_value_apart() {
    let docket = docket().await;
    let overlap = overlapping::<PerCustomer>(
        &docket,
        ConcurrencyLimit::per_field("customer", 1).scope("tests"),
        Duration::from_millis(50),
    );
    for customer in [1, 1, 2, 2] {
        docket.add(PerCustomer { customer }).await.unwrap();
    }

    within(30, worker(&docket).concurrency(4).run_until_finished())
        .await
        .unwrap();

    assert_eq!(overlap.most.load(Ordering::SeqCst), 2);
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "per-account")]
struct PerAccount {
    account: String,
}

#[tokio::test]
async fn a_per_field_limit_counts_string_values() {
    let docket = docket().await;
    let overlap = overlapping::<PerAccount>(
        &docket,
        ConcurrencyLimit::per_field("account", 1),
        Duration::from_millis(50),
    );
    for account in ["acme", "acme", "initech"] {
        docket
            .add(PerAccount {
                account: account.to_owned(),
            })
            .await
            .unwrap();
    }

    within(30, worker(&docket).concurrency(3).run_until_finished())
        .await
        .unwrap();

    assert_eq!(overlap.most.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_limit_on_a_missing_field_fails_the_task() {
    let docket = docket().await;
    docket
        .register(|_ctx, _: Noop| async { Ok::<_, std::io::Error>(()) })
        .with(ConcurrencyLimit::per_field("customer", 1));
    let execution = docket.add(Noop).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(
        (status.state, status.error.as_deref()),
        (
            State::Failed,
            Some("the noop task's arguments have no customer field to limit by")
        )
    );
}

#[tokio::test]
async fn a_task_renews_its_slot_while_it_runs() {
    let docket = docket().await;
    // Each run lasts longer than the redelivery timeout, so only renewal
    // keeps its slot from looking abandoned to the waiter's safeguard.
    let overlap = overlapping::<Noop>(
        &docket,
        ConcurrencyLimit::new(1),
        Duration::from_millis(600),
    );
    for _ in 0..2 {
        docket.add(Noop).await.unwrap();
    }

    within(
        30,
        worker(&docket)
            .concurrency(4)
            .redelivery_timeout(Duration::from_millis(200))
            .run_until_finished(),
    )
    .await
    .unwrap();

    assert_eq!(overlap.most.load(Ordering::SeqCst), 1);
}

/// Whether the docket has a safeguard scheduled for a parked task.
async fn safeguard_scheduled(docket: &Docket) -> bool {
    let snapshot = docket.snapshot().await.unwrap();
    snapshot
        .future
        .iter()
        .any(|task| task.key.starts_with("__safeguard__:"))
}

#[tokio::test]
async fn the_safeguard_wakes_a_waiter_after_its_slot_holder_dies() {
    let docket = docket().await;
    let hang = Arc::new(AtomicBool::new(true));
    let hanging = Arc::clone(&hang);
    docket
        .register(move |_ctx, _: Noop| {
            let hang = hanging.swap(false, Ordering::SeqCst);
            async move {
                if hang {
                    std::future::pending::<()>().await;
                }
                Ok::<_, std::io::Error>(())
            }
        })
        .with(ConcurrencyLimit::new(1));
    let holder = docket.add(Noop).await.unwrap();
    let waiter = docket.add(Noop).await.unwrap();

    let dying = tokio::spawn(
        worker(&docket)
            .concurrency(2)
            .redelivery_timeout(Duration::from_millis(300))
            .run_forever(),
    );
    within(10, async {
        while !safeguard_scheduled(&docket).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    dying.abort();

    within(
        30,
        worker(&docket)
            .redelivery_timeout(Duration::from_millis(300))
            .run_until_finished(),
    )
    .await
    .unwrap();

    assert_eq!(
        holder.status().await.unwrap().unwrap().state,
        State::Completed
    );
    assert_eq!(
        waiter.status().await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn a_parked_task_has_no_worker_or_start_time() {
    let docket = docket().await;
    let started = Arc::new(tokio::sync::Notify::new());
    let starting = Arc::clone(&started);
    docket
        .register(move |_ctx, _: Noop| {
            starting.notify_one();
            async {
                std::future::pending::<()>().await;
                Ok::<_, std::io::Error>(())
            }
        })
        .with(ConcurrencyLimit::new(1));
    // The waiter goes in only after the holder has its slot, because the
    // worker may start either of two tasks it reads together.
    docket.add(Noop).await.unwrap();
    let running = tokio::spawn(worker(&docket).concurrency(2).run_forever());
    within(10, started.notified()).await;
    let waiter = docket.add(Noop).await.unwrap();
    within(10, async {
        while !safeguard_scheduled(&docket).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let status = waiter.status().await.unwrap().unwrap();
    running.abort();

    assert_eq!(
        (status.state, status.worker, status.started_at),
        (State::Scheduled, None, None)
    );
}

/// Replaces its own task's key the first time it runs, as when a caller's
/// replace lands between a worker's claim and the concurrency check.
struct ReplacedOnce(Arc<AtomicBool>);

impl Admission for ReplacedOnce {
    async fn admit(&self, ctx: &Context) -> Result<Admitted, NotAdmitted> {
        if self.0.swap(false, Ordering::SeqCst) {
            ctx.docket()
                .replace(Echo::new("new"), ctx.key(), Timestamp::now())
                .await
                .unwrap();
        }
        Ok(Admitted::now())
    }
}

impl<T: Task> Behavior<T> for ReplacedOnce {
    fn attach(self, hooks: &mut Hooks<'_, T>) {
        hooks.admission(self);
    }
}

/// The delivery that the replace superseded never runs and leaves the
/// stream at once, without waiting for a redelivery, and the replacement
/// runs once.
#[tokio::test]
async fn a_delivery_replaced_before_its_concurrency_check_does_not_run() {
    let docket = docket().await;
    let ran = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&ran);
    docket
        .register(move |_ctx, args: Echo| {
            recorded.lock().unwrap().push(args.text.clone());
            async { Ok::<_, std::io::Error>(args.text) }
        })
        .with(ReplacedOnce(Arc::new(AtomicBool::new(true))))
        .with(ConcurrencyLimit::new(1));
    docket.add(Echo::new("old")).key("k").await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(*ran.lock().unwrap(), ["new"]);
    assert_eq!(docket.snapshot().await.unwrap().total_tasks, 0);
}
