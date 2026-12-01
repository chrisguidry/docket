//! Admission checks that Redis runs twice, as when a client sends a command
//! again after its connection dropped before the reply, though Redis had
//! already run it.  These tests need a plain Redis behind the fault proxy, so
//! they do nothing on the in-process engine or a cluster.

use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use docket::{ConcurrencyLimit, Cooldown, Docket, RateLimit};
use redis::AsyncCommands;

use crate::support::{Noop, docket_through, proxy, within, worker};

const COOLDOWN: &str = include_str!("../../lua/cooldown.lua");
const RATELIMIT: &str = include_str!("../../lua/ratelimit.lua");
const ACQUIRE_OR_PARK: &str = include_str!("../../lua/acquire_or_park.lua");

/// Loads a script into Redis, so that a repeated `EVALSHA` of it runs both
/// times instead of failing with `NOSCRIPT`.
async fn load(docket: &Docket, source: &str) {
    let mut redis = docket.redis().await.unwrap();
    let _: String = redis::cmd("SCRIPT")
        .arg("LOAD")
        .arg(source)
        .query_async(&mut redis)
        .await
        .unwrap();
}

/// Registers `Noop` with one behavior, counting its runs.
fn counted<B: docket::behaviors::Behavior<Noop> + 'static>(
    docket: &Docket,
    behavior: B,
) -> Arc<AtomicU32> {
    let runs = Arc::new(AtomicU32::new(0));
    let counter = Arc::clone(&runs);
    docket
        .register(move |_ctx, _: Noop| {
            counter.fetch_add(1, Ordering::SeqCst);
            async { Ok::<_, std::io::Error>(()) }
        })
        .with(behavior);
    runs
}

/// Adds one task and runs the worker until the docket is empty.
async fn run_one(docket: &Docket) {
    docket.add(Noop).await.unwrap();
    within(10, worker(docket).run_until_finished())
        .await
        .unwrap();
}

#[tokio::test]
async fn a_repeated_cooldown_admits_the_task_and_still_drops_the_next() {
    let Some(proxy) = proxy().await else { return };
    let docket = docket_through(&proxy).await;
    let runs = counted(&docket, Cooldown::new(Duration::from_secs(60)));
    load(&docket, COOLDOWN).await;
    proxy.repeat_script(COOLDOWN);

    run_one(&docket).await;
    run_one(&docket).await;

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_repeated_rate_limit_admits_the_task_and_still_holds() {
    let Some(proxy) = proxy().await else { return };
    let docket = docket_through(&proxy).await;
    let limit = RateLimit::new(1).per(Duration::from_secs(60)).drop_excess();
    let runs = counted(&docket, limit);
    load(&docket, RATELIMIT).await;
    proxy.repeat_script(RATELIMIT);

    run_one(&docket).await;
    run_one(&docket).await;

    assert_eq!(runs.load(Ordering::SeqCst), 1);
}

/// How many concurrency slots the docket's tasks hold.
async fn held_slots(docket: &Docket) -> u64 {
    let mut redis = docket.redis().await.unwrap();
    let pattern = format!("*{}*:concurrency:noop", docket.name());
    let keys: Vec<String> = redis.keys(pattern).await.unwrap();
    let mut held = 0;
    for key in keys {
        held += redis.zcard::<_, u64>(key).await.unwrap();
    }
    held
}

/// The slot that the first run took belongs to the task, so the repeat
/// admits it at once instead of parking it until the slot goes stale.
#[tokio::test]
async fn a_repeated_concurrency_check_runs_the_task_once_and_frees_its_slot() {
    let Some(proxy) = proxy().await else { return };
    let docket = docket_through(&proxy).await;
    let runs = counted(&docket, ConcurrencyLimit::new(1));
    load(&docket, ACQUIRE_OR_PARK).await;
    proxy.repeat_script(ACQUIRE_OR_PARK);

    run_one(&docket).await;

    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert_eq!(held_slots(&docket).await, 0);
}
