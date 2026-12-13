//! A `subscribe()` or `result()` that is open on the docket's primary when the
//! cluster replaces that primary and takes it out of the cluster, while the
//! old primary keeps running.  The events check the slot's primary on each
//! heartbeat interval, and move to the new one.

use std::time::Duration;

use docket::{Docket, Event, Events, Execution, State};
use futures::StreamExt;

use crate::logs::Logs;
use crate::support::cluster::Cluster;
use crate::support::{Echo, within, worker};

/// What the events log when they could not move to the new primary, once for
/// each primary.
const NOT_MOVED: &str =
    "A subscription to a run's events could not move to the docket's new primary";

/// A docket whose open events check the slot's primary every 50
/// milliseconds.
async fn checking(cluster: &Cluster) -> Docket {
    let docket = cluster
        .docket_with(|builder| builder.heartbeat_interval(Duration::from_millis(50)))
        .await;
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    docket
}

async fn completes(events: Events) {
    let completed = events.any(async |event| {
        matches!(event.unwrap(), Event::State(state) if state.state == State::Completed)
    });
    assert!(completed.await);
}

/// Waits until a worker has run `execution`'s task, then stops the worker.
async fn run_to_completion(docket: &Docket, execution: &Execution<String>) {
    let run = tokio::spawn(worker(docket).run_forever());
    let ran = async {
        while execution.status().await.unwrap().unwrap().state != State::Completed {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    within(10, ran).await;
    run.abort();
}

#[tokio::test]
async fn an_open_subscription_hears_the_run_after_its_primary_is_removed() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = checking(&cluster).await;
    let execution = docket.add(Echo::new("hello")).await.unwrap();
    let events = execution.subscribe().await.unwrap();

    let _old = cluster.replace_owner(&docket).await;
    run_to_completion(&docket, &execution).await;

    within(10, completes(events)).await;
}

#[tokio::test]
async fn a_waiting_result_returns_after_its_primary_is_removed() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = checking(&cluster).await;
    let execution = docket.add(Echo::new("hello")).await.unwrap();

    let waiting = async { within(20, execution.result()).await.unwrap() };
    let replacing = async {
        // The wait has subscribed once the docket's primary has a subscriber.
        crate::cluster::until(|| cluster.owner(&docket).count("SUBSCRIBE") >= 1).await;
        let old = cluster.replace_owner(&docket).await;
        run_to_completion(&docket, &execution).await;
        old
    };
    let (output, _old) = tokio::join!(waiting, replacing);

    assert_eq!(output, "hello");
}

#[tokio::test]
async fn events_move_after_the_new_primary_refused_them_twice() {
    let (logs, _guard) = Logs::capture();
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = checking(&cluster).await;
    let execution = docket.add(Echo::new("hello")).await.unwrap();
    let events = execution.subscribe().await.unwrap();

    let _old = cluster.replace_owner(&docket).await;
    cluster.owner(&docket).fail("SUBSCRIBE", 2);
    let following = tokio::spawn(completes(events));
    let owner = cluster.owner(&docket);
    crate::cluster::until(|| owner.count("SUBSCRIBE") >= 2).await;
    run_to_completion(&docket, &execution).await;

    within(10, following).await.unwrap();
    assert_eq!(logs.count(NOT_MOVED), 1);
}

/// With no worker to confirm the primary, the events check it themselves
/// once the confirmation from their own open is a second old, and stay.
#[tokio::test]
async fn open_events_stay_while_their_primary_keeps_the_slot() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = checking(&cluster).await;
    let execution = docket.add(Echo::new("hello")).await.unwrap();
    let events = execution.subscribe().await.unwrap();
    let owner = cluster.owner(&docket);
    let (checks, subscriptions) = (owner.count("CLUSTER"), owner.count("SUBSCRIBE"));

    let following = tokio::spawn(completes(events));
    crate::cluster::until(|| owner.count("CLUSTER") >= checks + 3).await;
    assert_eq!(owner.count("SUBSCRIBE"), subscriptions);
    run_to_completion(&docket, &execution).await;

    within(10, following).await.unwrap();
}
