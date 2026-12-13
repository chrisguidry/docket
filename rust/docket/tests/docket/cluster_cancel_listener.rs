//! A worker's cancellation listener on a cluster, which each heartbeat moves
//! to the docket's primary when it is not subscribed there: after another node
//! took over the docket's hash slot, or after it opened on the URL's address.
//! pydocket's tests of the same moves are in `test_cluster_changed_owners.py`.

use std::time::Duration;

use docket::{Docket, State};

use crate::cluster::{NO_TOPOLOGY, running, until};
use crate::logs::Logs;
use crate::support::cluster::Cluster;
use crate::support::{proxy, within};

/// What the cancellation listener logs once it has moved to a new primary.
const MOVED: &str = "The cancellation listener moved to the docket's new primary";

/// A docket whose workers send a heartbeat, and so check the slot's owner,
/// every 50 milliseconds.
async fn beating(cluster: &Cluster) -> Docket {
    cluster
        .docket_with(|builder| builder.heartbeat_interval(Duration::from_millis(50)))
        .await
}

#[tokio::test]
async fn worker_hears_cancels_after_its_old_primary_is_removed() {
    let (logs, _guard) = Logs::capture();
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (execution, run) = running(&docket).await;

    let _old = cluster.replace_owner(&docket).await;
    logs.wait_for(MOVED).await;
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(status.state, State::Cancelled);
}

#[tokio::test]
async fn the_cancellation_listener_moves_once_after_a_failover() {
    let (logs, _guard) = Logs::capture();
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (execution, run) = running(&docket).await;

    let _old = cluster.fail_over(&docket).await;
    logs.wait_for(MOVED).await;
    let new = cluster.owner(&docket);
    let checks = new.count("CLUSTER");
    until(|| new.count("CLUSTER") >= checks + 5).await;
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
    assert_eq!(logs.count(MOVED), 1);
    assert!(!logs.contains("reconnecting"));
}

/// The old primary still relays messages, and the new one doesn't confirm the
/// listener's subscription during the test.
#[tokio::test]
async fn no_message_is_missed_while_a_subscription_moves() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket_with(|builder| {
        builder
            .heartbeat_interval(Duration::from_millis(50))
            .response_timeout(Duration::from_secs(60))
    });
    let docket = docket.await;
    let (execution, run) = running(&docket).await;

    let _old = cluster.fail_over(&docket).await;
    let new = cluster.owner(&docket);
    new.hold("PSUBSCRIBE");
    until(|| new.count("PSUBSCRIBE") == 1).await;
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
}

#[tokio::test]
async fn the_cancellation_listener_moves_after_the_new_primary_refused_it() {
    let (logs, _guard) = Logs::capture();
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (execution, run) = running(&docket).await;

    let _old = cluster.replace_owner(&docket).await;
    let refusal = "ERR unknown command 'HELLO', with args beginning with: 'a-password'";
    cluster.owner(&docket).fail_with("PSUBSCRIBE", 1, refusal);
    logs.wait_for(MOVED).await;
    assert!(logs.contains("unknown command 'HELLO'"));
    assert!(!logs.contains("a-password"));
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
}

/// On a real cluster the old primary gets a PUBLISH over the cluster bus, after
/// the new primary has handled it, so a cancel published as the listener moves
/// can reach only the old subscription, and after the new one is confirmed.
/// The worker stops once the task does, so the listener may not get to log
/// its move.
#[tokio::test]
async fn a_cancel_that_reaches_the_old_primary_late_is_heard() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket_with(|builder| {
        builder
            .heartbeat_interval(Duration::from_millis(50))
            .response_timeout(Duration::from_secs(60))
    });
    let docket = docket.await;
    let (execution, run) = running(&docket).await;

    let old = cluster.fail_over(&docket).await;
    let new = cluster.owner(&docket);
    new.hold("PSUBSCRIBE");
    until(|| new.count("PSUBSCRIBE") == 1).await;
    old.delay_messages(20);
    docket.cancel(execution.key()).await.unwrap();
    new.release();

    within(10, run).await.unwrap().unwrap();
}

/// The listener's first topology read times out, so it opens on the URL's
/// address with no owner to compare.  Then another node takes over the
/// docket's slot, and the URL's node leaves the cluster but keeps running.
#[tokio::test]
async fn a_listener_that_never_learned_the_owner_moves_to_it() {
    let (logs, _guard) = Logs::capture();
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (execution, run) = running(&docket).await;
    let on_url = cluster.url.count("PSUBSCRIBE");
    cluster.announce_after(Duration::from_millis(1500));
    cluster.owner(&docket).drop_subscribers();
    until(|| cluster.url.count("PSUBSCRIBE") > on_url).await;
    cluster.announce();

    let _old = cluster.fail_over(&docket).await;
    let new = cluster.owner(&docket);
    let checks = new.count("CLUSTER");
    until(|| new.count("CLUSTER") >= checks + 10).await;
    cluster.url.leave_cluster();
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
    // One move to the slot's first owner, and one to the new one.
    assert!((1..=2).contains(&logs.count(MOVED)));
}

/// What the cancellation listener logs when it could not move.
const NOT_MOVED: &str = "The cancellation listener could not move to the docket's new primary";

#[tokio::test]
async fn a_failed_move_warns_once_for_each_new_primary() {
    let (logs, _guard) = Logs::capture();
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (execution, run) = running(&docket).await;

    let _old = cluster.replace_owner(&docket).await;
    let new = cluster.owner(&docket);
    new.fail("PSUBSCRIBE", 3);
    logs.wait_for(MOVED).await;
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
    assert_eq!(logs.count(NOT_MOVED), 1);
    assert_eq!(logs.count(MOVED), 1);
}

/// A `CLUSTER SLOTS` reply that names one new primary, at `port`, for every
/// slot.
fn new_primary_at(port: u16) -> Vec<u8> {
    let node = format!("*3\r\n$9\r\n127.0.0.1\r\n:{port}\r\n+new-primary\r\n");
    format!("*1\r\n*3\r\n:0\r\n:16383\r\n{node}").into_bytes()
}

/// A subscription opens on the URL's address when the primary accepts no
/// connection, but the listener must not leave a primary that still relays
/// messages for a node that may not.
#[tokio::test]
async fn a_subscription_stays_until_the_new_primary_answers() {
    let (logs, _guard) = Logs::capture();
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (execution, run) = running(&docket).await;
    let owner = cluster.owner(&docket);

    cluster.url.leave_cluster();
    owner.answer_slots(&new_primary_at(1));
    logs.wait_for(NOT_MOVED).await;
    assert!(!logs.contains(MOVED));
    owner.answer_slots(&new_primary_at(owner.address().port()));
    logs.wait_for(MOVED).await;
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
}

/// Each heartbeat tries the new primary again, and only the new primary.
#[tokio::test]
async fn a_move_tries_only_the_new_primary() {
    let (logs, _guard) = Logs::capture();
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (execution, run) = running(&docket).await;
    let owner = cluster.owner(&docket);
    let on_url = cluster.url.count("PSUBSCRIBE");

    owner.answer_slots(&new_primary_at(1));
    logs.wait_for(NOT_MOVED).await;
    let checks = owner.count("CLUSTER");
    until(|| owner.count("CLUSTER") >= checks + 10).await;

    assert_eq!(cluster.url.count("PSUBSCRIBE"), on_url);
    owner.answer_slots(&new_primary_at(owner.address().port()));
    logs.wait_for(MOVED).await;
    docket.cancel(execution.key()).await.unwrap();
    within(10, run).await.unwrap().unwrap();
}

#[tokio::test]
async fn a_heartbeat_succeeds_when_the_node_refuses_to_list_the_slots() {
    let (logs, _guard) = Logs::capture();
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = beating(&cluster).await;
    let (_execution, run) = running(&docket).await;

    cluster.answer_slots(NO_TOPOLOGY);
    let owner = cluster.owner(&docket);
    let checks = owner.count("CLUSTER");
    until(|| owner.count("CLUSTER") >= checks + 3).await;

    assert!(!logs.contains("Error sending worker heartbeat"));
    run.abort();
}

#[tokio::test]
async fn a_worker_on_one_server_does_not_ask_for_the_slots() {
    let Some(proxy) = proxy().await else { return };
    let name = format!("docket-test-{}", uuid::Uuid::now_v7());
    let docket = Docket::builder(name, proxy.url()).heartbeat_interval(Duration::from_millis(50));
    let (_execution, run) = running(&docket.connect().await.unwrap()).await;

    until(|| proxy.batches("ZCOUNT") >= 3).await;

    assert_eq!(proxy.count("CLUSTER"), 0);
    run.abort();
}

/// The old primary came back claiming all its slots. Only its reply covers
/// the whole cluster. The first heartbeat fails before it can move the listener.
#[tokio::test]
async fn a_worker_hears_a_cancel_before_its_first_heartbeat() {
    use crate::support::Echo;
    use futures::StreamExt;

    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Echo::new("hello")).await.unwrap();
    let mut earlier = execution.subscribe().await.unwrap();
    docket.cancel(execution.key()).await.unwrap();
    let old = cluster.replace_owner(&docket).await;
    cluster.unassign_a_slot(&docket, &old);
    old.drop_subscribers();
    within(10, async { while earlier.next().await.is_some() {} }).await;
    cluster
        .owner(&docket)
        .always_fail_with("ZREMRANGEBYSCORE", "ERR heartbeat refused");

    let (execution, run) = running(&docket).await;
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
    assert_eq!(
        execution.status().await.unwrap().unwrap().state,
        State::Cancelled
    );
}
