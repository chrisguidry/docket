//! Which reply to `CLUSTER SLOTS` a topology read uses, and that the read
//! closes its connections.  pydocket's tests of the same rules are in
//! `test_redis_cluster_topology.py`.
//!
//! The nodes here are servers of the tests' own, so these run without a
//! cluster.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use redis::Client;
use redis::cluster_routing::Slot;
use rstest::rstest;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{sleep, timeout};

use super::super::{COMPLETE_REPLY_WAIT, Known, SHARES, SLOTS, Topology};
use super::address;
use crate::telemetry::tests::Logs;

/// A key in slot 0.
const KEY: &str = "06S";

const NEVER: Duration = Duration::from_secs(60);

/// The slots that a node names itself the primary of, and how long it takes
/// to say so.
type Answer = (u16, u16, Duration);

struct Node {
    client: Client,
    /// How many connections have opened.
    opened: Arc<AtomicUsize>,
    /// How many of them are still open.
    open: Arc<AtomicUsize>,
}

async fn node(answer: Answer) -> Node {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let (opened, open) = (Arc::<AtomicUsize>::default(), Arc::<AtomicUsize>::default());
    let counts = (Arc::clone(&opened), Arc::clone(&open));
    tokio::spawn(async move {
        while let Ok((client, _)) = listener.accept().await {
            counts.0.fetch_add(1, Ordering::SeqCst);
            counts.1.fetch_add(1, Ordering::SeqCst);
            let open = Arc::clone(&counts.1);
            tokio::spawn(async move {
                serve(client, port, answer).await;
                open.fetch_sub(1, Ordering::SeqCst);
            });
        }
    });
    let client = Client::open(format!("redis://127.0.0.1:{port}")).unwrap();
    Node {
        client,
        opened,
        open,
    }
}

/// Completes redis-rs's handshake and answers `CLUSTER SLOTS`, until the
/// client closes the connection.
async fn serve(mut client: TcpStream, port: u16, (first, last, after): Answer) {
    // An empty host means the node that answers.
    let topology = format!("*1\r\n*3\r\n:{first}\r\n:{last}\r\n*2\r\n$0\r\n\r\n:{port}\r\n");
    let (mut requests, mut replies) = client.split();
    let mut chunk = [0; 1024];
    let mut asked = false;
    loop {
        tokio::select! {
            read = requests.read(&mut chunk) => {
                let Ok(read @ 1..) = read else { return };
                let commands = String::from_utf8_lossy(&chunk[..read]);
                let handshake = "+OK\r\n".repeat(commands.matches("SETINFO").count());
                let _ = replies.write_all(handshake.as_bytes()).await;
                asked |= commands.contains("SLOTS");
            }
            () = sleep(after), if asked => {
                let _ = replies.write_all(topology.as_bytes()).await;
                asked = false;
            }
        }
    }
}

/// A topology with `url` in its URL that remembers `others` and has to read.
fn remembering(url: &Node, others: &[&Node], share: Duration) -> Topology {
    let topology = Topology::new(url.client.clone(), share * SHARES);
    let mut state = topology.state();
    state.finish(Some(Known {
        slot: Slot::for_key(KEY),
        owner: None,
        owner_id: None,
        covered: SLOTS,
        nodes: others.iter().map(|node| node.client.clone()).collect(),
    }));
    state.current = false;
    drop(state);
    topology
}

const SOON: Duration = Duration::ZERO;
const LATER: Duration = Duration::from_millis(200);

#[rstest]
#[case::complete((0, 5460, SOON), (0, 16383, LATER))]
#[case::the_one_with_the_most_slots((0, 99, SOON), (0, 5460, LATER))]
#[case::the_first_of_equals((0, 5460, LATER), (0, 5460, SOON))]
#[case::one_that_names_a_primary_for_the_slot((1, 16383, SOON), (0, 99, LATER))]
#[case::not_silent((0, 16383, NEVER), (0, 99, SOON))]
#[tokio::test]
async fn a_topology_read_prefers_the_reply_that_is(
    #[case] unused: Answer,
    #[case] used: Answer,
    #[values(false, true)] used_is_in_the_url: bool,
) {
    let (unused, used) = (node(unused).await, node(used).await);
    let (url, other) = if used_is_in_the_url {
        (&used, &unused)
    } else {
        (&unused, &used)
    };
    let topology = remembering(url, &[other], Duration::from_secs(1));

    let owner = topology.route(KEY, None).await.owner.unwrap();

    assert_eq!(address(&owner), address(&used.client));
    let remembered: Vec<_> = topology.remembered().iter().map(address).collect();
    assert!(remembered.contains(&address(&used.client)));
}

/// The URL can name a primary that was cut off from the cluster and still
/// covers every slot, or a discovery endpoint that no topology lists.
#[rstest]
#[case::complete_one_from_a_listed_node((0, 16383, LATER), true)]
#[case::partial_one((0, 5460, LATER), false)]
#[case::silent_one((0, 16383, NEVER), false)]
#[tokio::test]
async fn a_complete_reply_from_an_unlisted_node_loses_only_to_a(
    #[case] listed: Answer,
    #[case] uses_listed: bool,
) {
    let (listed, unlisted) = (node(listed).await, node((0, 16383, SOON)).await);
    let topology = remembering(&unlisted, &[&listed], NEVER);

    let route = timeout(Duration::from_secs(5), topology.route(KEY, None)).await;

    let used = if uses_listed { &listed } else { &unlisted };
    let owner = route.unwrap().owner.unwrap();
    assert_eq!(address(&owner), address(&used.client));
}

/// Nothing is listed yet, and no other node could give a better reply.
#[tokio::test]
async fn the_first_read_does_not_wait_after_the_urls_reply() {
    let url = node((0, 16383, SOON)).await;
    let topology = Topology::new(url.client.clone(), NEVER);

    let route = timeout(COMPLETE_REPLY_WAIT, topology.route(KEY, None)).await;

    assert!(route.unwrap().owner.is_some());
}

/// The last topology lists the URL's node by its IP address, so the read asks
/// it under both names.
#[tokio::test]
async fn a_url_with_a_host_name_does_not_hold_up_a_read() {
    let url = node((0, 16383, SOON)).await;
    let silent = node((0, 16383, NEVER)).await;
    let name = address(&url.client).replace("127.0.0.1", "localhost");
    let named = Node {
        client: Client::open(format!("redis://{name}")).unwrap(),
        opened: Arc::clone(&url.opened),
        open: Arc::clone(&url.open),
    };
    let topology = remembering(&named, &[&url, &silent], NEVER);

    let route = timeout(COMPLETE_REPLY_WAIT, topology.route(KEY, None)).await;

    assert!(route.unwrap().owner.is_some());
}

/// The remembered nodes are the way back to the rest of the cluster after a
/// moment in which only a node that was cut off from it answers.
#[tokio::test]
async fn a_partial_reply_leaves_the_nodes_of_the_last_complete_one_remembered() {
    let (cut_off, silent) = (node((0, 99, SOON)).await, node((0, 16383, NEVER)).await);
    let topology = remembering(&cut_off, &[&silent], LATER);

    topology.route(KEY, None).await;

    let remembered: Vec<_> = topology.remembered().iter().map(address).collect();
    assert!(remembered.contains(&address(&silent.client)));
}

#[tokio::test]
async fn a_silent_node_does_not_hold_up_a_complete_reply() {
    let (silent, complete) = (node((0, 16383, NEVER)).await, node((0, 16383, SOON)).await);
    let topology = remembering(&silent, &[&complete], NEVER);

    let route = timeout(Duration::from_secs(5), topology.route(KEY, None)).await;

    assert!(route.unwrap().owner.is_some());
}

/// A cluster that leaves slots unassigned has no complete reply to give.
#[tokio::test]
async fn a_silent_node_does_not_hold_up_a_partial_reply_for_long() {
    let (silent, partial) = (node((0, 16383, NEVER)).await, node((0, 99, SOON)).await);
    let topology = remembering(&silent, &[&partial], NEVER);

    let route = timeout(Duration::from_secs(5), topology.route(KEY, None)).await;

    let owner = route.unwrap().owner.unwrap();
    assert_eq!(address(&owner), address(&partial.client));
}

#[tokio::test]
async fn a_topology_read_fails_when_no_reply_names_a_primary_for_the_slot() {
    let (other, silent) = (node((1, 16383, SOON)).await, node((0, 16383, NEVER)).await);
    let topology = remembering(&other, &[&silent], Duration::from_millis(500));

    let route = timeout(Duration::from_secs(5), topology.route(KEY, None)).await;

    assert!(route.unwrap().owner.is_none());
}

/// tracing decides whether a log statement is on when a thread first reaches it,
/// and that can be the thread of another test, which captures nothing.  Starting
/// a capture decides again for every statement reached so far.  So the first
/// capture has a read reach the statement, and the second turns it on.
#[tokio::test]
async fn a_topology_read_logs_why_a_node_gave_no_topology() {
    let other = node((1, 16383, SOON)).await;
    let topology = Topology::new(other.client.clone(), NEVER);
    let (_, _reaching) = Logs::capture();
    topology.route(KEY, None).await;
    let (logs, _guard) = Logs::capture();

    topology.route(KEY, None).await;

    assert!(logs.contains("a cluster node gave no topology"));
}

/// Waits until `nodes` have no open connections, after each had one.
async fn all_closed(nodes: &[&Node]) {
    let closed = async {
        while nodes
            .iter()
            .any(|node| node.open.load(Ordering::SeqCst) > 0)
        {
            sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(5), closed).await.unwrap();
    assert!(
        nodes
            .iter()
            .all(|node| node.opened.load(Ordering::SeqCst) == 1)
    );
}

#[tokio::test]
async fn topology_reads_close_their_connections() {
    let (silent, complete) = (node((0, 16383, NEVER)).await, node((0, 16383, LATER)).await);
    let topology = remembering(&silent, &[&complete], NEVER);

    topology.route(KEY, None).await;

    all_closed(&[&silent, &complete]).await;
}

#[tokio::test]
async fn a_topology_read_whose_caller_is_dropped_closes_its_connections() {
    let (silent, partial) = (node((0, 16383, NEVER)).await, node((0, 99, SOON)).await);
    let topology = remembering(&silent, &[&partial], NEVER);

    let route = timeout(LATER, topology.route(KEY, None)).await;

    assert!(route.is_err());
    all_closed(&[&silent, &partial]).await;
}
