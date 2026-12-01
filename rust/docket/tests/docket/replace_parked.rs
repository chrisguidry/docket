//! Replacing a task that waits behind a concurrency limit runs the
//! replacement's arguments, and a waiter entry that no longer belongs to its
//! key's current run never runs.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use docket::{ConcurrencyLimit, Docket, Task, Timestamp};
use redis::AsyncCommands;
use rstest::rstest;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::support::{docket, within, worker};
use crate::undecodable::docket_key;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "limited")]
struct Limited {
    customer: u32,
    value: String,
}

fn limited(customer: u32, value: &str) -> Limited {
    Limited {
        customer,
        value: value.to_owned(),
    }
}

/// A docket whose holder runs and holds the only slot for customer 1, and
/// whose key `parked` waits behind it with the value "old".
struct Parked {
    docket: Docket,
    ran: Arc<Mutex<Vec<String>>>,
    /// The values whose runs hold their slot until their gate is opened.
    gates: HashMap<&'static str, Arc<Notify>>,
    run: JoinHandle<docket::Result<()>>,
}

impl Parked {
    async fn new() -> Self {
        let docket = docket().await;
        let ran = Arc::new(Mutex::new(Vec::new()));
        let gates: HashMap<&'static str, Arc<Notify>> = ["holder", "other"]
            .into_iter()
            .map(|value| (value, Arc::new(Notify::new())))
            .collect();
        let started = Arc::new(Notify::new());

        let (recorded, held, starting) = (Arc::clone(&ran), gates.clone(), Arc::clone(&started));
        docket
            .register(move |_ctx, args: Limited| {
                recorded.lock().unwrap().push(args.value.clone());
                if args.value == "holder" {
                    starting.notify_one();
                }
                let gate = held.get(args.value.as_str()).cloned();
                async move {
                    if let Some(gate) = gate {
                        gate.notified().await;
                    }
                    Ok::<_, std::io::Error>(())
                }
            })
            .with(ConcurrencyLimit::per_field("customer", 1));

        docket
            .add(limited(1, "holder"))
            .key("holder")
            .await
            .unwrap();
        let run = tokio::spawn(worker(&docket).concurrency(4).run_until_finished());
        within(10, started.notified()).await;
        docket.add(limited(1, "old")).key("parked").await.unwrap();
        let parked = Self {
            docket,
            ran,
            gates,
            run,
        };
        parked.wait_for_entry(None).await;
        parked
    }

    fn open(&self, value: &str) {
        self.gates[value].notify_one();
    }

    /// Opens the holder's gate and waits for the worker to finish.
    async fn finish(self) -> Vec<String> {
        self.open("holder");
        within(10, self.run).await.unwrap().unwrap();
        self.ran.lock().unwrap().clone()
    }

    async fn record(&self, field: &str) -> Option<String> {
        self.record_of("parked", field).await
    }

    async fn record_of(&self, key: &str, field: &str) -> Option<String> {
        let mut redis = self.docket.redis().await.unwrap();
        redis.hget(self.runs(key), field).await.unwrap()
    }

    async fn progress_exists(&self, key: &str) -> bool {
        let mut redis = self.docket.redis().await.unwrap();
        redis
            .exists(docket_key(&self.docket, &format!("progress:{key}")))
            .await
            .unwrap()
    }

    fn runs(&self, key: &str) -> String {
        docket_key(&self.docket, &format!("runs:{key}"))
    }

    /// Waits until the record of `parked` names a waiter entry other than
    /// `previous`, which happens each time it parks.
    async fn wait_for_entry(&self, previous: Option<&str>) -> String {
        within(10, async {
            loop {
                let entry = self.record("waiter_entry_id").await;
                if let Some(entry) = entry.filter(|entry| Some(entry.as_str()) != previous) {
                    return entry;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
    }

    async fn waiters(&self) -> String {
        self.record("waiter_stream").await.unwrap()
    }

    async fn wait_for_length(&self, stream: &str, length: usize) {
        within(10, async {
            let mut redis = self.docket.redis().await.unwrap();
            while redis.xlen::<_, usize>(stream).await.unwrap() != length {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
    }

    /// Marks `parked` cancelled the way `cancel_task.lua` does, without the
    /// publish that the cancel subscriber acts on, so its waiter entry stays.
    async fn cancel_without_its_publish(&self) {
        let mut redis = self.docket.redis().await.unwrap();
        let _: i64 = redis
            .hset(self.runs("parked"), "state", "cancelled")
            .await
            .unwrap();
    }

    /// Removes the record of `parked` the way a cancel with no execution TTL
    /// does, without the publish that the cancel subscriber acts on.
    async fn delete_the_record_without_its_publish(&self) {
        let mut redis = self.docket.redis().await.unwrap();
        let _: i64 = redis.del(self.runs("parked")).await.unwrap();
    }

    /// Moves `parked` to a newer run the way a producer that does not remove
    /// waiter entries would, leaving the old run's entry on its stream.
    async fn supersede_without_removing_the_entry(&self) {
        let mut redis = self.docket.redis().await.unwrap();
        let _: i64 = redis
            .hincr(self.runs("parked"), "generation", 1)
            .await
            .unwrap();
    }
}

fn soon() -> Timestamp {
    Timestamp::now() + Duration::from_millis(500)
}

#[tokio::test]
async fn replacing_a_parked_task_with_a_later_time_runs_the_new_arguments() {
    let parked = Parked::new().await;

    parked
        .docket
        .replace(limited(1, "new"), "parked", soon())
        .await
        .unwrap();

    assert_eq!(parked.finish().await, ["holder", "new"]);
}

#[tokio::test]
async fn replacing_a_parked_task_to_run_now_runs_the_new_arguments() {
    let parked = Parked::new().await;
    let first = parked.record("waiter_entry_id").await;

    parked
        .docket
        .replace(limited(1, "new"), "parked", Timestamp::now())
        .await
        .unwrap();
    parked.wait_for_entry(first.as_deref()).await;

    assert_eq!(parked.finish().await, ["holder", "new"]);
}

#[tokio::test]
async fn replacing_a_parked_task_onto_another_limit_runs_the_new_arguments() {
    let parked = Parked::new().await;

    parked
        .docket
        .replace(limited(2, "new"), "parked", soon())
        .await
        .unwrap();

    assert_eq!(parked.finish().await, ["holder", "new"]);
}

#[tokio::test]
async fn replacing_a_parked_task_removes_its_progress() {
    let parked = Parked::new().await;

    parked
        .docket
        .replace(limited(1, "new"), "parked", soon())
        .await
        .unwrap();
    let exists = parked.progress_exists("parked").await;

    parked.finish().await;
    assert!(!exists);
}

/// With `stale`, the holder's record names a waiter entry the way a producer
/// that does not remove waiter entries leaves it when it replaces a parked
/// run.
#[rstest]
#[case::record_untouched(false)]
#[case::record_names_an_old_entry(true)]
#[tokio::test]
async fn replacing_a_running_task_keeps_its_progress(#[case] stale: bool) {
    let parked = Parked::new().await;
    if stale {
        let waiters = parked.waiters().await;
        let mut redis = parked.docket.redis().await.unwrap();
        for (field, value) in [
            ("waiter_stream", waiters.as_str()),
            ("waiter_entry_id", "0-1"),
        ] {
            let _: i64 = redis
                .hset(parked.runs("holder"), field, value)
                .await
                .unwrap();
        }
    }

    parked
        .docket
        .replace(limited(1, "later"), "holder", soon())
        .await
        .unwrap();
    let exists = parked.progress_exists("holder").await;

    parked.finish().await;
    assert!(exists);
}

#[tokio::test]
async fn replacing_a_parked_task_takes_it_off_the_parked_counts() {
    let parked = Parked::new().await;
    let waiters = parked.waiters().await;
    let index = docket_key(&parked.docket, "indexes:concurrency-waiters");

    parked
        .docket
        .replace(limited(1, "new"), "parked", soon())
        .await
        .unwrap();
    let mut redis = parked.docket.redis().await.unwrap();
    let counts: (usize, Option<f64>, Option<String>) = (
        redis.xlen(&waiters).await.unwrap(),
        redis.zscore(&index, &waiters).await.unwrap(),
        redis.get(format!("{index}:total")).await.unwrap(),
    );

    parked.finish().await;
    assert_eq!(counts, (0, None, None));
}

#[rstest]
#[case::cancelled(false)]
#[case::superseded(true)]
#[tokio::test]
async fn one_release_wakes_the_waiter_behind_a_stale_entry(#[case] superseded: bool) {
    let parked = Parked::new().await;
    let waiters = parked.waiters().await;
    parked.open("other");
    parked
        .docket
        .add(limited(1, "other"))
        .key("other")
        .await
        .unwrap();
    parked.wait_for_length(&waiters, 2).await;
    if superseded {
        parked.supersede_without_removing_the_entry().await;
    } else {
        parked.cancel_without_its_publish().await;
    }

    assert_eq!(parked.finish().await, ["holder", "other"]);
}

#[rstest]
#[case::record_kept(false)]
#[case::record_deleted(true)]
#[tokio::test]
async fn replacing_a_cancelled_parked_task_runs_the_new_arguments(#[case] deleted: bool) {
    let parked = Parked::new().await;
    let first = parked.record("waiter_entry_id").await;
    if deleted {
        parked.delete_the_record_without_its_publish().await;
    } else {
        parked.cancel_without_its_publish().await;
    }

    parked
        .docket
        .replace(limited(1, "new"), "parked", Timestamp::now())
        .await
        .unwrap();
    parked.wait_for_entry(first.as_deref()).await;

    assert_eq!(parked.finish().await, ["holder", "new"]);
}

/// The cancel listener handles the cancel of `parked` only after its
/// replacement has parked, so the record names the replacement's entry.  The
/// listener handles its messages in order, so once the cancel of `other`
/// has taken its entry off, the late cancel of `parked` has been handled.
#[tokio::test]
async fn a_late_cancel_cleanup_leaves_the_replacement_parked() {
    let parked = Parked::new().await;
    let waiters = parked.waiters().await;
    let first = parked.record("waiter_entry_id").await;
    parked.cancel_without_its_publish().await;
    parked
        .docket
        .replace(limited(1, "new"), "parked", Timestamp::now())
        .await
        .unwrap();
    parked.wait_for_entry(first.as_deref()).await;
    parked
        .docket
        .add(limited(1, "other"))
        .key("other")
        .await
        .unwrap();
    parked.wait_for_length(&waiters, 2).await;

    let mut redis = parked.docket.redis().await.unwrap();
    let cancel = docket_key(&parked.docket, "cancel:parked");
    let _: i64 = redis.publish(cancel, "parked").await.unwrap();
    parked.docket.cancel("other").await.unwrap();
    within(10, async {
        while parked.record_of("other", "waiter_entry_id").await.is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;

    assert_eq!(parked.finish().await, ["holder", "new"]);
}

/// The stream holds the stale entry of `parked`, then `other`, then the
/// entry of the replacement of `parked`.  The holder's release drops the
/// stale entry and wakes `other`, and the replacement keeps waiting with its
/// safeguard, which has the same name as the stale entry's.
#[tokio::test]
async fn dropping_a_stale_entry_keeps_the_live_waiters_safeguard() {
    let parked = Parked::new().await;
    let waiters = parked.waiters().await;
    let first = parked.record("waiter_entry_id").await;
    parked
        .docket
        .add(limited(1, "other"))
        .key("other")
        .await
        .unwrap();
    parked.wait_for_length(&waiters, 2).await;
    parked.delete_the_record_without_its_publish().await;
    parked
        .docket
        .replace(limited(1, "new"), "parked", Timestamp::now())
        .await
        .unwrap();
    parked.wait_for_entry(first.as_deref()).await;
    parked.wait_for_length(&waiters, 3).await;

    parked.open("holder");
    parked.wait_for_length(&waiters, 1).await;
    let mut redis = parked.docket.redis().await.unwrap();
    let queue = docket_key(&parked.docket, "queue");
    let safeguard: Option<f64> = redis.zscore(&queue, "__safeguard__:parked").await.unwrap();

    parked.open("other");
    assert!(safeguard.is_some());
    assert_eq!(parked.finish().await, ["holder", "other", "new"]);
}
