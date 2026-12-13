//! What docket does when nodes of a Redis Cluster leave, are replaced, or
//! stop answering.  Each test returns at once on any other backend.

use std::sync::Arc;
use std::time::Duration;

use docket::{Docket, Events, Execution, State};
use futures::StreamExt;
use futures::future::{join_all, try_join_all};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::logs::Logs;
use crate::support::cluster::Cluster;
use crate::support::proxy::Proxy;
use crate::support::{Echo, Noop, within, worker};

/// How a node that owns no slots, and knows no node that does, answers
/// `CLUSTER SLOTS`.
const NO_SLOTS: &[u8] = b"*0\r\n";

/// How an address that cannot give the topology answers `CLUSTER SLOTS`.
pub const NO_TOPOLOGY: &[u8] = b"-ERR no topology\r\n";

pub async fn until(condition: impl Fn() -> bool) {
    within(20, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// A worker that runs a task which ends only when someone cancels it.
pub async fn running(docket: &Docket) -> (Execution<()>, JoinHandle<docket::Result<()>>) {
    let started = Arc::new(Notify::new());
    let signal = Arc::clone(&started);
    docket.register(move |_ctx, _: Noop| {
        signal.notify_one();
        std::future::pending::<Result<(), std::io::Error>>()
    });
    let execution = docket.add(Noop).await.unwrap();
    let run = tokio::spawn(
        worker(docket)
            .reconnection_delay(Duration::from_millis(50))
            .run_until_finished(),
    );
    within(10, started.notified()).await;
    (execution, run)
}

#[tokio::test]
async fn the_cancel_listener_subscribes_again_after_the_urls_node_leaves() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (execution, run) = running(&docket).await;
    let owner = cluster.owner(&docket);

    cluster.url.cut();
    owner.drop_subscribers();
    until(|| owner.count("PSUBSCRIBE") == 2).await;
    docket.cancel(execution.key()).await.unwrap();

    within(10, run).await.unwrap().unwrap();
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(status.state, State::Cancelled);
}

/// The worker's reader fails, so its next session opens a new connection.
#[tokio::test]
async fn a_worker_opens_a_new_session_after_the_urls_node_leaves() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let run = echoing(&docket).await;

    cluster.url.cut();
    cluster.owner(&docket).fail("XREADGROUP", 1);
    until(|| cluster.owner(&docket).count("PSUBSCRIBE") == 2).await;

    let execution = docket.add(Echo::new("after")).await.unwrap();
    assert_eq!(within(10, execution.result()).await.unwrap(), "after");
    run.abort();
}

/// `CLUSTER RESET` leaves a removed node running with no slots.  It can be
/// the node in the URL and one of the remembered nodes at once.
#[tokio::test]
async fn a_worker_opens_a_new_session_after_the_urls_node_is_reset() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let run = echoing(&docket).await;

    cluster.url.answer_slots(NO_SLOTS);
    let reset = cluster.bystanders(&docket).next().unwrap();
    reset.answer_slots(NO_SLOTS);
    cluster.owner(&docket).fail("XREADGROUP", 1);
    until(|| cluster.owner(&docket).count("PSUBSCRIBE") == 2).await;

    let execution = docket.add(Echo::new("after")).await.unwrap();
    assert_eq!(within(10, execution.result()).await.unwrap(), "after");
    run.abort();
}

/// A node that restarts answers while it loads its data.  Each connection
/// checks one node at random, so enough of them open to check that one.
#[tokio::test]
async fn connections_open_while_another_node_loads_its_data() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket_with(|builder| builder.retries(0)).await;
    let loading = cluster.bystanders(&docket).next().unwrap();
    loading.always_fail_with("PING", "LOADING Redis is loading the dataset in memory");

    let opened = join_all((0..40).map(|_| docket.redis())).await;

    assert_eq!(opened.iter().filter(|opened| opened.is_err()).count(), 0);
}

/// Losing every node at once sends the docket's open command connection back
/// to the URL's address, which names no nodes.  With docket's default number
/// of retries, redis-rs does that before the command fails.
#[tokio::test]
async fn commands_recover_from_an_outage_after_the_urls_node_is_reset() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket_with(|builder| builder.retries(10)).await;
    let execution = docket.add(Noop).await.unwrap();
    let _events = execution.subscribe().await.unwrap();

    cluster.url.answer_slots(NO_SLOTS);
    cluster.nodes().for_each(Proxy::cut);
    execution.status().await.unwrap_err();
    cluster.nodes().for_each(Proxy::heal);

    within(20, async {
        while execution.status().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
}

/// A worker that has run one task and waits for more.
pub async fn echoing(docket: &Docket) -> JoinHandle<docket::Result<()>> {
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let run = tokio::spawn(
        worker(docket)
            .reconnection_delay(Duration::from_millis(50))
            .run_forever(),
    );
    let execution = docket.add(Echo::new("before")).await.unwrap();
    assert_eq!(within(10, execution.result()).await.unwrap(), "before");
    run
}

/// The docket's command connections also lead to the replaced nodes, so the
/// first attempts fail until the docket opens new ones.
#[tokio::test]
async fn a_subscription_opens_again_after_every_node_is_replaced_behind_the_url() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Noop).await.unwrap();
    let _events = execution.subscribe().await.unwrap();

    cluster.replace_nodes().await;

    within(30, async {
        while execution.subscribe().await.is_err() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await;
    assert_eq!(cluster.owner(&docket).count("SUBSCRIBE"), 1);
}

/// Only the slot's owner still answers, so a read that waited for another
/// address first would run out of time.
#[tokio::test]
async fn the_cancel_listener_subscribes_again_while_the_other_addresses_never_answer() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (_execution, run) = running(&docket).await;
    let owner = cluster.owner(&docket);

    cluster.url.freeze();
    cluster.bystanders(&docket).for_each(Proxy::freeze);
    owner.drop_subscribers();

    until(|| owner.count("PSUBSCRIBE") == 2).await;
    run.abort();
}

#[tokio::test]
async fn a_subscription_opens_on_the_urls_address_while_the_slots_owner_never_answers() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let (_execution, run) = running(&docket).await;
    let owner = cluster.owner(&docket);

    owner.freeze();
    owner.drop_subscribers();

    until(|| cluster.url.count("PSUBSCRIBE") == 1).await;
    run.abort();
}

#[tokio::test]
async fn a_subscription_opens_on_the_urls_address_when_no_topology_read_succeeds() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Noop).await.unwrap();

    cluster.answer_slots(NO_TOPOLOGY);
    execution.subscribe().await.unwrap();

    assert_eq!(cluster.url.count("SUBSCRIBE"), 1);
}

/// The URL's node leaves after a read that failed, so the next read can ask
/// only the nodes that an earlier one found.
#[tokio::test]
async fn a_failed_read_keeps_the_remembered_nodes() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Noop).await.unwrap();
    let events = execution.subscribe().await.unwrap();
    cluster.answer_slots(NO_TOPOLOGY);
    cluster.owner(&docket).drop_subscribers();
    within(10, ended(events)).await;
    execution.subscribe().await.unwrap();
    assert_eq!(cluster.url.count("SUBSCRIBE"), 1);

    cluster.announce();
    cluster.url.cut();
    execution.subscribe().await.unwrap();

    assert_eq!(cluster.owner(&docket).count("SUBSCRIBE"), 2);
}

#[tokio::test]
async fn a_worker_waits_for_a_replacement_node_that_owns_no_slots_yet() {
    let (logs, _guard) = Logs::capture();
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let run = echoing(&docket).await;

    cluster.answer_slots(NO_SLOTS);
    cluster.nodes().for_each(Proxy::cut);
    logs.wait_for("Redis is unavailable, retrying in").await;
    until(|| cluster.url.count("CLUSTER") > 5).await;
    assert!(!run.is_finished());
    cluster.replace_nodes().await;

    let execution = within(30, async {
        loop {
            match docket.add(Echo::new("after")).await {
                Ok(execution) => break execution,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await;
    within(30, async { while execution.result().await.is_err() {} }).await;
    run.abort();
}

/// Waits until Redis drops the subscription.
async fn ended(mut events: Events) {
    while events.next().await.is_some() {}
}

/// Only the URL's address can answer a read, so each read asks it once.
#[rstest::rstest]
#[case::that_succeeds(|_: &Cluster| ())]
#[case::that_fails(|cluster: &Cluster| cluster.url.answer_slots(NO_TOPOLOGY))]
#[tokio::test]
async fn subscriptions_that_fail_together_share_one_read(#[case] prepare: fn(&Cluster)) {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Noop).await.unwrap();
    let subscribing = || (0..5).map(|_| execution.subscribe());
    let events = try_join_all(subscribing()).await.unwrap();
    cluster
        .nodes()
        .for_each(|node| node.answer_slots(NO_TOPOLOGY));
    prepare(&cluster);
    let before = cluster.url.count("CLUSTER");

    cluster.owner(&docket).drop_subscribers();
    within(10, join_all(events.into_iter().map(ended))).await;
    try_join_all(subscribing()).await.unwrap();

    assert_eq!(cluster.url.count("CLUSTER") - before, 1);
}

/// A read asks every node.  A subscription asks only the slot's owner, along
/// with its commands.
#[tokio::test]
async fn a_healthy_subscription_causes_no_read() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Noop).await.unwrap();
    let reads = || {
        let others = cluster.bystanders(&docket).chain([&cluster.url]);
        others.map(|node| node.count("CLUSTER")).sum::<usize>()
    };
    drop(execution.subscribe().await.unwrap());
    let before = reads();

    let _events = execution.subscribe().await.unwrap();

    assert_eq!(reads(), before);
    assert_eq!(cluster.owner(&docket).count("SUBSCRIBE"), 2);
}

/// A `result()` of a run that has ended drops the subscription it opened
/// alongside its read, and that drop says nothing about the nodes, so the
/// next subscription reads no topology.
#[tokio::test]
async fn the_result_of_an_ended_run_causes_no_read() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let finished = docket.add(Echo::new("done")).await.unwrap();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();
    let execution = docket.add(Noop).await.unwrap();
    let reads = || {
        let others = cluster.bystanders(&docket).chain([&cluster.url]);
        others.map(|node| node.count("CLUSTER")).sum::<usize>()
    };
    drop(execution.subscribe().await.unwrap());
    // The SUBSCRIBE waits, so the read finds the end first.
    cluster.owner(&docket).hold("SUBSCRIBE");
    assert_eq!(within(10, finished.result()).await.unwrap(), "done");
    cluster.owner(&docket).release();
    let before = reads();

    let _events = execution.subscribe().await.unwrap();

    assert_eq!(reads(), before);
}

/// The owner gets a third of the connection timeout, 3.3 seconds, which is
/// longer than this caller waits.
#[tokio::test]
async fn a_caller_that_gives_up_early_does_not_keep_a_lost_owner() {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster
        .docket_with(|builder| builder.connection_timeout(Duration::from_secs(10)))
        .await;
    let execution = docket.add(Noop).await.unwrap();
    drop(execution.subscribe().await.unwrap());
    cluster.replace_nodes().await;
    within(30, async { while execution.status().await.is_err() {} }).await;

    let impatient = || tokio::time::timeout(Duration::from_secs(2), execution.subscribe());
    assert!(impatient().await.is_err());

    impatient().await.unwrap().unwrap();
}

/// The owner accepts the connection, and the subscription fails at the
/// SUBSCRIBE or its caller gives up on it.
#[rstest::rstest]
#[case::refused(|owner: &Proxy| owner.fail("SUBSCRIBE", 1))]
#[case::unanswered(|owner: &Proxy| owner.silence_after("SUBSCRIBE", 0))]
#[tokio::test]
async fn a_subscribe_that_fails_makes_the_next_one_read_the_topology(#[case] lose: fn(&Proxy)) {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Noop).await.unwrap();
    drop(execution.subscribe().await.unwrap());
    cluster
        .nodes()
        .for_each(|node| node.answer_slots(NO_TOPOLOGY));
    let before = cluster.url.count("CLUSTER");

    lose(cluster.owner(&docket));
    let impatient = || tokio::time::timeout(Duration::from_millis(500), execution.subscribe());
    assert!(!matches!(impatient().await, Ok(Ok(_))));
    cluster.owner(&docket).heal();
    impatient().await.unwrap().unwrap();

    assert_eq!(cluster.url.count("CLUSTER") - before, 1);
}

/// A caller can hold a future that it has stopped polling, for example in a
/// `select!` loop, while that future reads the topology.
#[tokio::test]
async fn a_subscribe_that_nobody_polls_does_not_stop_the_others() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster.docket().await;
    let execution = docket.add(Noop).await.unwrap();
    let mut unpolled = Box::pin(execution.subscribe());
    assert!(futures::poll!(unpolled.as_mut()).is_pending());

    execution.subscribe().await.unwrap();
}
