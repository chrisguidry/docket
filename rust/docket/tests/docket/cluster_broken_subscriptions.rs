//! A subscription that breaks disturbs none of the connections that run
//! commands on a Redis Cluster, though docket reads the topology again.
//! pydocket's tests of the same names are in `test_cluster_nodes.py`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use docket::{BasicAuth, Docket, Events, Execution, RedisConnection, TaskSummary, Timestamp};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use tokio::sync::watch;
use tokio::task::{AbortHandle, JoinHandle};

use crate::credentials::{Rotating, allow, connected_as, nodes, settle};
use crate::logs::Logs;
use crate::support::cluster::Cluster;
use crate::support::proxy::Proxy;
use crate::support::{Echo, url, within, worker};

async fn until(condition: impl Fn() -> bool) {
    within(20, async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}

/// How many commands named `command` reached the URL's address or any node.
/// docket asks all of them for the topology at once, and redis-rs can send a
/// command again to another node than the one it lost.
fn sent(cluster: &Cluster, command: &str) -> usize {
    let nodes = cluster.nodes().chain([&cluster.url]);
    nodes.map(|node| node.count(command)).sum()
}

/// Breaks `events` as a lost connection does, and subscribes again, which
/// makes docket read the topology.  The new subscription opens, and then reads
/// the run's state behind whatever the proxy holds, so this doesn't wait for
/// that read.
async fn break_the_subscription(
    cluster: &Cluster,
    docket: &Docket,
    execution: Arc<Execution<String>>,
    mut events: Events,
) -> JoinHandle<docket::Result<Events>> {
    let owner = cluster.owner(docket);
    let (reads, subscriptions) = (sent(cluster, "CLUSTER"), owner.count("SUBSCRIBE"));
    owner.drop_subscribers();
    within(10, async { while events.next().await.is_some() {} }).await;
    let subscribing = tokio::spawn(async move { execution.subscribe().await });
    until(|| owner.count("SUBSCRIBE") > subscriptions).await;
    assert!(sent(cluster, "CLUSTER") > reads);
    subscribing
}

fn later() -> Timestamp {
    Timestamp::now() + Duration::from_hours(1)
}

type Work = fn(Docket) -> BoxFuture<'static, docket::Result<()>>;

fn add_one(docket: Docket) -> BoxFuture<'static, docket::Result<()>> {
    let adding = async move {
        let new = docket.add(Echo::new("after")).key("new").at(later());
        new.await.map(drop)
    };
    adding.boxed()
}

fn add_new(docket: Docket) -> BoxFuture<'static, docket::Result<()>> {
    let adding = async move {
        let new = docket.call(Echo::new("after")).key("new").at(later());
        docket.add_many([new]).await.map(drop)
    };
    adding.boxed()
}

fn replace_existing(docket: Docket) -> BoxFuture<'static, docket::Result<()>> {
    let replacing = async move {
        let existing = docket.call(Echo::new("after")).key("existing");
        let batch = docket.replace_many([existing.at(later())]);
        batch.await.map(drop)
    };
    replacing.boxed()
}

fn cancel_existing(docket: Docket) -> BoxFuture<'static, docket::Result<()>> {
    async move { docket.cancel_many(["existing"]).await }.boxed()
}

/// The key and the argument of each of the docket's scheduled tasks.
async fn scheduled(docket: &Docket) -> BTreeSet<(String, String)> {
    let snapshot = docket.snapshot().await.unwrap();
    let text = |task: &TaskSummary| task.args["text"].as_str().unwrap().to_owned();
    let tasks = snapshot.future.iter();
    tasks.map(|task| (task.key.clone(), text(task))).collect()
}

const BEFORE: (&str, &str) = ("existing", "before");
const REPLACED: (&str, &str) = ("existing", "after");
const NEW: (&str, &str) = ("new", "after");

/// Checks that `work`, which `command` carries, completes when a subscription
/// breaks while it is on its way to the docket's primary.  redis-rs sends a
/// command again when it loses the connection, so one that was sent once kept
/// its connection.
async fn completes_while_a_subscription_breaks(
    command: &str,
    work: Work,
    expected: &[(&str, &str)],
) {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster
        .docket_without_a_response_timeout(Duration::from_secs(3))
        .await;
    let existing = docket.add(Echo::new("before")).key("existing").at(later());
    let existing = Arc::new(existing.await.unwrap());
    let events = existing.subscribe().await.unwrap();
    let owner = cluster.owner(&docket);
    let before = sent(&cluster, command);

    owner.hold(command);
    let working = tokio::spawn(work(docket.clone()));
    until(|| sent(&cluster, command) > before).await;
    let subscribing = break_the_subscription(&cluster, &docket, existing, events).await;
    owner.release();

    within(10, working).await.unwrap().unwrap();
    within(10, subscribing).await.unwrap().unwrap();
    let expected = expected.iter();
    let expected = expected.map(|(key, text)| ((*key).to_owned(), (*text).to_owned()));
    assert_eq!(scheduled(&docket).await, expected.collect());
    assert_eq!(sent(&cluster, command), before + 1);
}

#[rstest::rstest]
#[case::add_many(add_new, &[BEFORE, NEW])]
#[case::replace_many(replace_existing, &[REPLACED])]
#[case::cancel_many(cancel_existing, &[])]
#[tokio::test]
async fn a_batch_completes_while_a_subscription_breaks(
    #[case] batch: Work,
    #[case] expected: &[(&str, &str)],
) {
    completes_while_a_subscription_breaks("EVAL", batch, expected).await;
}

#[tokio::test]
async fn a_command_completes_while_a_subscription_breaks() {
    completes_while_a_subscription_breaks("EVALSHA", add_one, &[BEFORE, NEW]).await;
}

#[tokio::test]
async fn a_blocking_read_completes_while_a_subscription_breaks() {
    let (logs, _guard) = Logs::capture();
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster
        .docket_without_a_response_timeout(Duration::from_secs(3))
        .await;
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let running = tokio::spawn(worker(&docket).run_forever());
    let owner = cluster.owner(&docket);
    until(|| owner.count("XREADGROUP") > 0).await;

    owner.hold("XREADGROUP");
    let before = owner.count("XREADGROUP");
    until(|| owner.count("XREADGROUP") > before).await;
    let reads = sent(&cluster, "CLUSTER");
    owner.drop_subscribers();
    until(|| owner.count("PSUBSCRIBE") == 2).await;
    assert!(sent(&cluster, "CLUSTER") > reads);
    assert_eq!(owner.count("XREADGROUP"), before + 1);
    owner.release();

    let execution = docket.add(Echo::new("after")).await.unwrap();
    assert_eq!(within(10, execution.result()).await.unwrap(), "after");
    assert!(!logs.contains("Redis is unavailable"));
    running.abort();
}

/// The other shard's primary stops answering, or is gone, and the topology
/// that docket reads next no longer names it.
#[rstest::rstest]
#[case::never_answers(Proxy::freeze)]
#[case::refuses_connections(Proxy::cut)]
#[tokio::test]
async fn a_batch_completes_while_another_shards_primary_leaves(#[case] leave: fn(&Proxy)) {
    let Some(mut cluster) = Cluster::start().await else {
        return;
    };
    let docket = cluster
        .docket_without_a_response_timeout(Duration::from_secs(3))
        .await;
    let existing = docket.add(Echo::new("before")).key("existing").at(later());
    let existing = Arc::new(existing.await.unwrap());
    let events = existing.subscribe().await.unwrap();

    cluster.owner(&docket).hold("EVAL");
    let batch = tokio::spawn(add_new(docket.clone()));
    until(|| cluster.owner(&docket).count("EVAL") == 1).await;
    let left = cluster.remove_bystander(&docket);
    leave(&left);
    let subscribing = break_the_subscription(&cluster, &docket, existing, events).await;
    cluster.owner(&docket).release();

    within(10, batch).await.unwrap().unwrap();
    within(10, subscribing).await.unwrap().unwrap();
    let expected = [BEFORE, NEW].map(|(key, text)| (key.to_owned(), text.to_owned()));
    assert_eq!(scheduled(&docket).await, expected.into());
    assert_eq!(sent(&cluster, "EVAL"), 1);
}

/// Two users of the test's own on the cluster's nodes, and the connections
/// that can list who is connected.
async fn users() -> (Vec<RedisConnection>, [BasicAuth; 2]) {
    let mut nodes = nodes(&url()).await;
    let test = uuid::Uuid::now_v7();
    let users =
        ["before", "after"].map(|when| BasicAuth::new(format!("{test}-{when}"), "pw".into()));
    for node in &mut nodes {
        allow(node, &users[0]).await;
        allow(node, &users[1]).await;
    }
    (nodes, users)
}

/// A docket whose worker waits for tasks, with its credentials from a provider
/// that the returned sender rotates, after one of its subscriptions broke and
/// another opened.
async fn after_a_broken_subscription(
    cluster: &Cluster,
    user: &BasicAuth,
) -> (Docket, Events, AbortHandle, watch::Sender<BasicAuth>) {
    let (rotations, _) = watch::channel(user.clone());
    let provider = Rotating(rotations.clone());
    let docket = cluster
        .docket_with(|builder| builder.credentials_provider(provider))
        .await;
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let execution = docket.add(Echo::new("before")).key("existing").at(later());
    let execution = Arc::new(execution.await.unwrap());
    let events = execution.subscribe().await.unwrap();
    let subscribing = break_the_subscription(cluster, &docket, execution, events).await;
    let events = within(10, subscribing).await.unwrap().unwrap();
    let running = tokio::spawn(worker(&docket).run_forever());
    let first = docket.add(Echo::new("first")).await.unwrap();
    assert_eq!(within(10, first.result()).await.unwrap(), "first");
    (docket, events, running.abort_handle(), rotations)
}

#[tokio::test]
async fn a_rotation_reaches_every_connection_after_a_subscription_breaks() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let (mut nodes, users) = users().await;
    let [before, after] = &users;
    let (docket, _events, running, rotations) = after_a_broken_subscription(&cluster, before).await;

    rotations.send_replace(after.clone());

    settle(&mut nodes, &users, after).await;
    let second = docket.add(Echo::new("second")).await.unwrap();
    assert_eq!(within(10, second.result()).await.unwrap(), "second");
    running.abort();
}

#[tokio::test]
async fn dropping_closes_every_connection_after_a_subscription_breaks() {
    let Some(cluster) = Cluster::start().await else {
        return;
    };
    let (mut nodes, users) = users().await;
    let (docket, events, running, _rotations) =
        after_a_broken_subscription(&cluster, &users[0]).await;
    assert!(!connected_as(&mut nodes, &users).await.is_empty());

    running.abort();
    drop((docket, events));

    within(10, async {
        while !connected_as(&mut nodes, &users).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
}
