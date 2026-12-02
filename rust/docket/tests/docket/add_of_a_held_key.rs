//! A second add of a key the docket already holds changes nothing, whether the
//! first run is queued, scheduled for later, parked behind a concurrency
//! limit, or running: it reports `AlreadyScheduled`, and the first run's
//! arguments run.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use docket::{ConcurrencyLimit, Disposition, Docket, Task};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;

use crate::support::{docket, within, worker};
use crate::undecodable::docket_key;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "limited")]
struct Limited {
    customer: u32,
    value: String,
}

fn limited(value: &str) -> Limited {
    Limited {
        customer: 1,
        value: value.to_owned(),
    }
}

/// A docket whose task is limited to one run per customer.  A run with the
/// value "holder" holds its slot until `hold` is notified.
struct Held {
    docket: Docket,
    ran: Arc<Mutex<Vec<String>>>,
    started: Arc<Notify>,
    hold: Arc<Notify>,
}

impl Held {
    async fn new() -> Self {
        let docket = docket().await;
        let ran = Arc::new(Mutex::new(Vec::new()));
        let started = Arc::new(Notify::new());
        let hold = Arc::new(Notify::new());

        let (recorded, starting, holding) =
            (Arc::clone(&ran), Arc::clone(&started), Arc::clone(&hold));
        docket
            .register(move |_ctx, args: Limited| {
                recorded.lock().unwrap().push(args.value.clone());
                let gate = (args.value == "holder").then(|| {
                    starting.notify_one();
                    Arc::clone(&holding)
                });
                async move {
                    if let Some(gate) = gate {
                        gate.notified().await;
                    }
                    Ok::<_, std::io::Error>(())
                }
            })
            .with(ConcurrencyLimit::per_field("customer", 1));

        Self {
            docket,
            ran,
            started,
            hold,
        }
    }

    async fn add(&self, key: &str, value: &str) -> Disposition {
        let execution = self.docket.add(limited(value)).key(key).await.unwrap();
        execution.disposition().clone()
    }

    async fn wait_for_waiters(&self, length: usize) {
        let stream = docket_key(&self.docket, "concurrency:customer:1:waiters");
        within(10, async {
            let mut redis = self.docket.redis().await.unwrap();
            while redis.xlen::<_, usize>(&stream).await.unwrap() != length {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }

    fn ran(&self) -> Vec<String> {
        self.ran.lock().unwrap().clone()
    }
}

#[tokio::test]
async fn an_add_of_a_queued_key_changes_nothing() {
    let held = Held::new().await;
    held.add("k", "first").await;

    let second = held.add("k", "second").await;
    within(10, worker(&held.docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(second, Disposition::AlreadyScheduled);
    assert_eq!(held.ran(), ["first"]);
}

#[tokio::test]
async fn an_add_of_a_key_scheduled_for_later_changes_nothing() {
    let held = Held::new().await;
    held.docket
        .add(limited("first"))
        .key("k")
        .after(Duration::from_millis(100))
        .await
        .unwrap();

    let second = held.add("k", "second").await;
    within(10, worker(&held.docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(second, Disposition::AlreadyScheduled);
    assert_eq!(held.ran(), ["first"]);
}

#[tokio::test]
async fn an_add_of_a_parked_key_changes_nothing() {
    let held = Held::new().await;
    held.add("holder", "holder").await;
    let run = tokio::spawn(worker(&held.docket).concurrency(4).run_until_finished());
    within(10, held.started.notified()).await;
    held.add("k", "first").await;
    held.wait_for_waiters(1).await;

    let second = held.add("k", "second").await;
    held.hold.notify_one();
    within(10, run).await.unwrap().unwrap();

    assert_eq!(second, Disposition::AlreadyScheduled);
    assert_eq!(held.ran(), ["holder", "first"]);
}

#[tokio::test]
async fn an_add_of_a_running_key_changes_nothing() {
    let held = Held::new().await;
    held.add("k", "holder").await;
    let run = tokio::spawn(worker(&held.docket).run_until_finished());
    within(10, held.started.notified()).await;

    let second = held.add("k", "second").await;
    held.hold.notify_one();
    within(10, run).await.unwrap().unwrap();

    assert_eq!(second, Disposition::AlreadyScheduled);
    assert_eq!(held.ran(), ["holder"]);
}
