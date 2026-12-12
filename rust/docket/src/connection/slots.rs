//! Moves a slot between the nodes of the test cluster, the way a cluster
//! operator rebalances one, so tests can see what docket does when its
//! connections still route by the old slot map.

use redis::aio::MultiplexedConnection;
use redis::{AsyncConnectionConfig, Client, cmd};
use std::time::Duration;
use tokio::sync::Mutex;

/// Moves one slot at a time.  Moves that overlapped left a node redirecting
/// to the slot's old owner now and then, likely because each move bumps the
/// nodes' config epochs and the nodes settle colliding epochs by gossip.
static MOVING: Mutex<()> = Mutex::const_new(());

/// The test suite's cluster URL, or `None` when the suite runs against
/// anything else.
pub(crate) fn cluster_url() -> Option<String> {
    std::env::var("DOCKET_TEST_URL")
        .ok()
        .filter(|url| url.starts_with("redis+cluster://"))
}

/// One node of the cluster, from a line of `CLUSTER NODES`.
struct Node {
    id: String,
    address: String,
    slots: Vec<(u16, u16)>,
}

impl Node {
    fn parse(line: &str) -> Self {
        let fields: Vec<&str> = line.split_whitespace().collect();
        let address = fields[1].split('@').next().unwrap_or_default().to_owned();
        // A slot in the middle of a move shows up as `[slot->-id]`.
        let slots = fields[8..]
            .iter()
            .filter(|range| !range.starts_with('['))
            .map(|range| {
                let (first, last) = range.split_once('-').unwrap_or((range, range));
                (first.parse().unwrap(), last.parse().unwrap())
            })
            .collect();
        Self {
            id: fields[0].to_owned(),
            address,
            slots,
        }
    }

    fn owns(&self, slot: u16) -> bool {
        self.slots
            .iter()
            .any(|(first, last)| (*first..=*last).contains(&slot))
    }

    async fn connect(&self) -> MultiplexedConnection {
        connect(&format!("redis://{}", self.address)).await
    }
}

/// Connects to one node with a reply timeout long enough for `CLUSTER
/// SETSLOT`, which saves the node's configuration to disk before it answers.
/// On a busy machine that takes longer than redis-rs's default of 500ms.
async fn connect(url: &str) -> MultiplexedConnection {
    let config = AsyncConnectionConfig::new().set_response_timeout(Some(Duration::from_secs(10)));
    Client::open(url)
        .unwrap()
        .get_multiplexed_async_connection_with_config(&config)
        .await
        .unwrap()
}

/// Moves the slot of `key`, with any keys in it, from the node that owns it
/// to another node.
pub(crate) async fn move_slot(cluster_url: &str, key: &str) {
    start_moving(cluster_url, key).await.finish().await;
}

/// A slot in the middle of a move: the source answers for the keys it still
/// has and sends `ASK` for the rest, and the target takes the moved ones.
pub(crate) struct Moving {
    _one_at_a_time: tokio::sync::MutexGuard<'static, ()>,
    slot: u16,
    nodes: Vec<Node>,
    target: usize,
    from: MultiplexedConnection,
}

/// Starts moving the slot of `key` to another node, and moves no keys yet.
pub(crate) async fn start_moving(cluster_url: &str, key: &str) -> Moving {
    let moving = MOVING.lock().await;
    let seed = cluster_url.replacen("redis+cluster://", "redis://", 1);
    let mut seed = connect(&seed).await;
    let slot: u16 = cmd("CLUSTER")
        .arg("KEYSLOT")
        .arg(key)
        .query_async(&mut seed)
        .await
        .unwrap();
    let listing: String = cmd("CLUSTER")
        .arg("NODES")
        .query_async(&mut seed)
        .await
        .unwrap();
    let nodes: Vec<Node> = listing.lines().map(Node::parse).collect();
    let source = nodes.iter().position(|node| node.owns(slot)).unwrap();
    let target = nodes.iter().position(|node| !node.owns(slot)).unwrap();
    let mut from = nodes[source].connect().await;
    let mut to = nodes[target].connect().await;
    let () = setslot(slot, "IMPORTING", &nodes[source])
        .query_async(&mut to)
        .await
        .unwrap();
    let () = setslot(slot, "MIGRATING", &nodes[target])
        .query_async(&mut from)
        .await
        .unwrap();
    Moving {
        _one_at_a_time: moving,
        slot,
        nodes,
        target,
        from,
    }
}

fn setslot(slot: u16, state: &str, node: &Node) -> redis::Cmd {
    let mut command = cmd("CLUSTER");
    command.arg("SETSLOT").arg(slot).arg(state).arg(&node.id);
    command
}

impl Moving {
    /// Moves `keys` to the target.
    pub(crate) async fn migrate(&mut self, keys: &[String]) {
        let target = &self.nodes[self.target];
        let (host, port) = target.address.rsplit_once(':').unwrap();
        let () = cmd("MIGRATE")
            .arg(host)
            .arg(port)
            .arg("")
            .arg(0)
            .arg(5000)
            .arg("KEYS")
            .arg(keys)
            .query_async(&mut self.from)
            .await
            .unwrap();
    }

    /// Moves the rest of the slot's keys and gives the slot to the target.
    pub(crate) async fn finish(mut self) {
        loop {
            let keys: Vec<String> = cmd("CLUSTER")
                .arg("GETKEYSINSLOT")
                .arg(self.slot)
                .arg(100)
                .query_async(&mut self.from)
                .await
                .unwrap();
            if keys.is_empty() {
                break;
            }
            self.migrate(&keys).await;
        }
        // The target learns that it owns the slot before anyone else, so that
        // a redirect never points at a node that refuses the slot.
        let target = &self.nodes[self.target];
        let others = self.nodes.iter().filter(|node| node.id != target.id);
        for node in std::iter::once(target).chain(others) {
            let () = setslot(self.slot, "NODE", target)
                .query_async(&mut node.connect().await)
                .await
                .unwrap();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_node_connection_waits_for_a_slow_reply() {
        let Some(url) = cluster_url() else {
            return;
        };
        let seed = url.replacen("redis+cluster://", "redis://", 1);
        let mut connection = connect(&seed).await;

        // No cluster has 100 replicas, so WAIT holds its reply for 600ms.
        let acknowledged: i64 = cmd("WAIT")
            .arg(100)
            .arg(600)
            .query_async(&mut connection)
            .await
            .unwrap();

        assert!(acknowledged < 100);
    }
}
