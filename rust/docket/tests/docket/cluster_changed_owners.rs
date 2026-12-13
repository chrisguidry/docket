//! Dockets on a cluster after another node took over the docket's hash slot,
//! or after the URL's node left.  An old primary that left the cluster but runs
//! on relays no published messages, so a subscription that opens there hears
//! nothing.  pydocket's tests of the same failures are in
//! `test_cluster_changed_owners.py`.

use std::time::Duration;

use docket::{BasicAuth, Docket, Event, Events, Execution, State, Timestamp};
use futures::StreamExt;
use futures::future::{join_all, try_join_all};

use crate::credentials::{allow, nodes};
use crate::support::cluster::Cluster;
use crate::support::{Echo, proxy, url, within, worker};

/// Waits until `events` reports a run completed.
async fn completes(events: Events) {
    let completed = events.any(async |event| {
        matches!(event.unwrap(), Event::State(state) if state.state == State::Completed)
    });
    assert!(completed.await);
}

async fn until(condition: impl Fn() -> bool) {
    within(10, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// Runs the docket's tasks, and waits until each of `subscriptions` reports
/// one completed.
async fn hear_the_run(docket: &Docket, subscriptions: Vec<Events>) {
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let run = tokio::spawn(worker(docket).run_forever());
    within(10, join_all(subscriptions.into_iter().map(completes))).await;
    run.abort();
}

/// A task, and an earlier subscription to it, from which the docket remembers
/// the slot's owner.
async fn subscribed(docket: &Docket) -> (Execution<String>, Events) {
    let execution = docket.add(Echo::new("hello")).await.unwrap();
    let events = execution.subscribe().await.unwrap();
    (execution, events)
}

/// The same, once the earlier subscription's check of the slot's owner no
/// longer counts for the next one.
async fn subscribed_a_while_ago(docket: &Docket) -> (Execution<String>, Events) {
    let subscribed = subscribed(docket).await;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    subscribed
}

#[tokio::test]
async fn a_subscription_follows_a_failover_that_a_command_found() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, _earlier) = subscribed_a_while_ago(&docket).await;
    let _old = cluster.replace_owner(&docket).await;
    execution.status().await.unwrap();

    let events = execution.subscribe().await.unwrap();

    hear_the_run(&docket, vec![events]).await;
}

/// The subscription's own read of the run is the first command that the old
/// primary redirects.
#[tokio::test]
async fn a_subscription_follows_a_failover_that_it_finds_itself() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, _earlier) = subscribed_a_while_ago(&docket).await;
    let _old = cluster.replace_owner(&docket).await;

    let events = execution.subscribe().await.unwrap();

    hear_the_run(&docket, vec![events]).await;
}

/// They are all open on the old primary before the first one learns that the
/// slot has moved.
#[tokio::test]
async fn subscriptions_that_open_on_the_old_primary_together_all_follow_the_failover() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, _earlier) = subscribed_a_while_ago(&docket).await;
    let old = cluster.replace_owner(&docket).await;
    let new = cluster.owner(&docket);
    new.hold("HGETALL");

    let subscribing = try_join_all((0..5).map(|_| execution.subscribe()));
    let all_opened = async {
        until(|| old.count("SUBSCRIBE") == 6).await;
        new.release();
    };
    let (events, ()) = tokio::join!(subscribing, all_opened);

    hear_the_run(&docket, events.unwrap()).await;
}

/// The subscription on the old primary is open and the one on the new primary
/// is not, so no event of the run reaches either.
#[tokio::test]
async fn a_run_that_ends_while_its_subscription_moves_is_reported() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, _earlier) = subscribed_a_while_ago(&docket).await;
    let _old = cluster.replace_owner(&docket).await;
    let new = cluster.owner(&docket);
    new.hold("SUBSCRIBE");
    let subscribing = tokio::spawn(async move { execution.subscribe().await });
    until(|| new.count("SUBSCRIBE") == 1).await;

    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    worker(&docket).run_until_finished().await.unwrap();
    new.release();

    let events = subscribing.await.unwrap().unwrap();
    within(10, completes(events)).await;
}

/// The old primary answers first, and names itself the owner.
#[tokio::test]
async fn a_subscription_opens_in_the_cluster_after_its_primary_is_cut_off() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, mut earlier) = subscribed(&docket).await;
    let old = cluster.replace_owner(&docket).await;
    cluster.announce_after(Duration::from_millis(200));
    old.drop_subscribers();
    within(10, async { while earlier.next().await.is_some() {} }).await;

    let _events = execution.subscribe().await.unwrap();

    assert_eq!(old.count("SUBSCRIBE"), 1);
    assert_eq!(cluster.owner(&docket).count("SUBSCRIBE"), 1);
}

/// The cluster has no complete reply to give, and the old primary's reply is
/// out of date but complete.
#[tokio::test]
async fn a_subscription_follows_the_cluster_when_only_the_old_primary_covers_every_slot() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, mut earlier) = subscribed(&docket).await;
    let old = cluster.replace_owner(&docket).await;
    cluster.unassign_a_slot(&docket, &old);
    old.drop_subscribers();
    within(10, async { while earlier.next().await.is_some() {} }).await;

    let events = execution.subscribe().await.unwrap();

    hear_the_run(&docket, vec![events]).await;
}

#[tokio::test]
async fn an_add_waits_out_clusterdown_after_the_urls_node_left() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket_with(|builder| builder.retries(10)).await;
    let later = Timestamp::now() + Duration::from_hours(1);
    docket.add(Echo::new("before")).at(later).await.unwrap();

    cluster.url.cut();
    let owner = cluster.owner(&docket);
    owner.fail_with("EVALSHA", 3, "CLUSTERDOWN The cluster is down");
    docket.add(Echo::new("during")).at(later).await.unwrap();

    assert_eq!(docket.snapshot().await.unwrap().future.len(), 2);
}

/// A user can lose `CLUSTER SLOTS` after its docket connected.  New command
/// connections need it, so the worker has another user.
#[tokio::test]
async fn a_result_arrives_when_the_user_may_no_longer_ask_for_the_slots() {
    let suite = url();
    if !suite.starts_with("redis+cluster://") {
        return;
    }
    let name = format!("docket-test-{}", uuid::Uuid::now_v7());
    let user = BasicAuth::new(name.clone(), "pw".to_owned());
    let mut nodes = nodes(&suite).await;
    join_all(nodes.iter_mut().map(|node| allow(node, &user))).await;
    let as_user = suite.replacen("://", &format!("://{name}:pw@"), 1);
    let docket = Docket::connect(name.clone(), as_user).await.unwrap();
    let others = Docket::connect(name.clone(), suite).await.unwrap();
    let (execution, _earlier) = subscribed(&docket).await;

    for node in &mut nodes {
        let mut forbid = redis::cmd("ACL");
        forbid.arg(&["SETUSER", &name, "-cluster|slots"]);
        forbid.query_async::<()>(node).await.unwrap();
    }
    let events = execution.subscribe().await.unwrap();

    hear_the_run(&others, vec![events]).await;
    assert_eq!(within(10, execution.result()).await.unwrap(), "hello");
}

#[tokio::test]
async fn a_subscription_soon_after_a_confirmed_one_does_not_ask_for_the_slots() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, _earlier) = subscribed_a_while_ago(&docket).await;
    let owner = cluster.owner(&docket);
    let before = owner.count("CLUSTER");

    let _confirmed = execution.subscribe().await.unwrap();
    let _soon_after = execution.subscribe().await.unwrap();

    assert_eq!(owner.count("CLUSTER") - before, 1);
}

#[tokio::test]
async fn a_subscription_to_one_server_does_not_ask_for_the_slots() {
    let Some(proxy) = proxy().await else { return };
    let docket = Docket::connect(format!("docket-test-{}", uuid::Uuid::now_v7()), proxy.url());
    let (_execution, _events) = subscribed(&docket.await.unwrap()).await;

    assert_eq!(proxy.count("HGETALL"), 2);
    assert_eq!(proxy.count("CLUSTER"), 0);
}

/// The old primary still answers commands, but no longer hears from its peers.
/// It sees no new owner to redirect commands to.
#[tokio::test]
async fn commands_reach_the_new_primary_after_the_old_one_is_cut_off() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let later = Timestamp::now() + Duration::from_hours(1);
    docket.add(Echo::new("before")).at(later).await.unwrap();

    cluster
        .owner(&docket)
        .always_fail_with("EVALSHA", "CLUSTERDOWN The cluster is down");
    let _old = cluster.fail_over(&docket).await;
    let refused = docket.add(Echo::new("during")).at(later).await;
    assert!(refused.is_err());

    docket.add(Echo::new("after")).at(later).await.unwrap();
    assert_eq!(docket.snapshot().await.unwrap().future.len(), 2);
}

/// Even the address in the URL leads to the cut-off primary. The old
/// primary names itself as the owner of every slot.
#[tokio::test]
async fn a_cut_off_url_does_not_take_commands_back_to_the_old_primary() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Echo::new("before")).await.unwrap();
    let owner = cluster.owner(&docket);
    owner.always_fail_with("HGETALL", "CLUSTERDOWN The cluster is down");
    let port = owner.address().port();
    let old = cluster.fail_over(&docket).await;
    let stale = single_owner(port, 0, 16383);
    cluster.url.answer_slots(&stale);
    old.answer_slots(&stale);

    assert!(execution.status().await.is_err());
    assert!(execution.status().await.unwrap().is_some());
}

fn single_owner(port: u16, first: u16, last: u16) -> Vec<u8> {
    format!("*1\r\n*3\r\n:{first}\r\n:{last}\r\n*3\r\n$9\r\n127.0.0.1\r\n:{port}\r\n+{port}\r\n")
        .into_bytes()
}

/// The last complete reply listed a node that has since been removed. The
/// newest reply is partial, so we still remember the removed node.
#[tokio::test]
async fn a_new_command_connection_does_not_wait_for_a_silent_removed_node() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster
        .docket_without_a_response_timeout(Duration::from_secs(10))
        .await;
    let (execution, mut earlier) = subscribed(&docket).await;
    let owner = cluster.owner(&docket);
    let slot = cluster.slot(&docket);
    cluster.answer_slots(&single_owner(owner.address().port(), slot, slot));
    cluster.bystanders(&docket).next().unwrap().freeze();
    owner.drop_subscribers();
    within(10, async { while earlier.next().await.is_some() {} }).await;
    cluster.url.cut();
    let _events = within(15, execution.subscribe()).await.unwrap();

    within(3, docket.redis()).await.unwrap();
}

#[tokio::test]
async fn tryagain_leaves_the_command_connection_in_use() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket_with(|builder| builder.retries(0)).await;
    let execution = docket.add(Echo::new("before")).await.unwrap();
    let connections = cluster.url.count("PING");
    cluster
        .owner(&docket)
        .fail_with("HGETALL", 1, "TRYAGAIN Slot is migrating");

    assert!(execution.status().await.is_err());
    assert!(execution.status().await.unwrap().is_some());
    assert_eq!(cluster.url.count("PING"), connections);
}

#[tokio::test]
async fn a_late_error_cannot_forget_the_new_command_connection() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Echo::new("before")).await.unwrap();
    let owner = cluster.owner(&docket);
    owner.always_fail_with("HGETALL", "CLUSTERDOWN The cluster is down");
    owner.always_fail_with("EVALSHA", "CLUSTERDOWN The cluster is down");
    let mut reading = Box::pin(execution.status());
    assert!(futures::poll!(reading.as_mut()).is_pending());
    until(|| owner.count("HGETALL") > 0).await;
    let _old = cluster.fail_over(&docket).await;
    assert!(docket.add(Echo::new("during")).await.is_err());
    let after = docket.add(Echo::new("after")).await.unwrap();

    assert!(within(5, reading).await.is_err());
    // Only the connection that already knows the new owner can reach it.
    cluster.url.cut();
    assert!(after.status().await.unwrap().is_some());
}

#[tokio::test]
async fn a_worker_moves_its_reader_away_from_a_cut_off_url() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let run = crate::cluster::echoing(&docket).await;
    let owner = cluster.owner(&docket);
    owner.always_fail_with("XREADGROUP", "CLUSTERDOWN The cluster is down");
    let stale = single_owner(owner.address().port(), 0, 16383);
    let old = cluster.fail_over(&docket).await;
    cluster.url.answer_slots(&stale);
    old.answer_slots(&stale);

    until(|| cluster.owner(&docket).count("XREADGROUP") > 0).await;
    let execution = docket.add(Echo::new("after")).await.unwrap();
    assert_eq!(within(10, execution.result()).await.unwrap(), "after");
    run.abort();
}

/// The old node disappeared from a complete slot map. When it returns with
/// its old configuration, it accepts commands again without redirecting them.
#[tokio::test]
async fn commands_leave_a_primary_missing_from_the_new_slot_map() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, mut earlier) = subscribed(&docket).await;
    let owner = cluster.owner(&docket);
    owner.always_fail_with("HGETALL", "ERR removed node");
    let old = cluster.replace_owner(&docket).await;
    old.drop_subscribers();
    within(10, async { while earlier.next().await.is_some() {} }).await;

    let events = execution.subscribe().await.unwrap();
    assert!(execution.status().await.unwrap().is_some());
    hear_the_run(&docket, vec![events]).await;
}

#[tokio::test]
async fn a_producer_keeps_following_strikes_after_the_urls_primary_was_cut_off() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    within(5, docket.strikes_loaded()).await;
    docket.add(Echo::new("before")).await.unwrap();
    let owner = cluster.owner(&docket);
    owner.always_fail_with("XREAD", "CLUSTERDOWN The cluster is down");
    let stale = single_owner(owner.address().port(), 0, 16383);
    let old = cluster.fail_over(&docket).await;
    cluster.url.answer_slots(&stale);
    old.answer_slots(&stale);

    let other = Docket::connect(docket.name(), url()).await.unwrap();
    other.strike(docket::Strike::task::<Echo>()).await.unwrap();

    until(|| cluster.owner(&docket).count("XREAD") >= 2).await;
    let execution = docket.add(Echo::new("after")).await.unwrap();
    assert_eq!(execution.disposition(), &docket::Disposition::Struck);
}

/// Only the URL can answer while the cluster replaces its other nodes.
#[tokio::test]
async fn a_producer_reconnects_through_the_url_when_no_peer_answers() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Echo::new("before")).await.unwrap();
    cluster
        .owner(&docket)
        .always_fail_with("HGETALL", "CLUSTERDOWN The cluster is down");
    let _old = cluster.fail_over(&docket).await;
    cluster
        .bystanders(&docket)
        .for_each(|node| node.answer_slots(crate::cluster::NO_TOPOLOGY));

    assert!(execution.status().await.is_err());
    assert!(execution.status().await.unwrap().is_some());
}

/// A node can refuse the extra CLUSTER SLOTS on an open data connection.
#[tokio::test]
async fn a_producer_can_add_when_only_the_url_gives_the_topology() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    cluster
        .nodes()
        .for_each(|node| node.answer_slots(crate::cluster::NO_TOPOLOGY));
    let docket = cluster.docket().await;

    let execution = docket.add(Echo::new("hello")).await.unwrap();

    assert!(execution.status().await.unwrap().is_some());
}
