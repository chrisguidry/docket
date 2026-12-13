//! The test cluster behind fault proxies: one in front of the URL's
//! address, and one in front of each node.  Every `CLUSTER SLOTS` reply
//! names the nodes' proxies, so docket reaches each node only through its
//! own, and a test can lose the URL's address, one node, or all of them.

use std::collections::BTreeMap;
use std::fmt::Write;
use std::time::Duration;

use docket::{Docket, DocketBuilder};
use redis::cluster_routing::Slot;

use super::proxy::Proxy;

/// A range of slots, and the address of the node that owns it.
type Range = (u16, u16, String);

pub struct Cluster {
    /// The address in the docket's URL.
    pub url: Proxy,
    /// The proxy in front of each node, by the node's own address.
    nodes: BTreeMap<String, Proxy>,
    ranges: Vec<Range>,
}

impl Cluster {
    /// `None` when the tests run against anything but a cluster.
    pub async fn start() -> Option<Self> {
        let url = std::env::var("DOCKET_TEST_URL").ok()?;
        let seed = url.strip_prefix("redis+cluster://")?.split('/').next()?;
        let ranges = read_ranges(seed).await;
        let cluster = Self {
            url: Proxy::start(seed.to_owned(), None).await,
            nodes: proxies(&ranges).await,
            ranges,
        };
        cluster.announce();
        Some(cluster)
    }

    /// Replaces every node's proxy with one at a new address, which only the
    /// URL's address and the new proxies name.  The old ones pass nothing
    /// from then on and close nothing.
    pub async fn replace_nodes(&mut self) {
        self.nodes.values().for_each(Proxy::freeze);
        self.nodes = proxies(&self.ranges).await;
        self.announce();
    }

    /// Takes a node that does not own the docket's slot out of the cluster,
    /// and returns its proxy.  Another node that does not own the docket's
    /// slot gets its slots.
    pub fn remove_bystander(&mut self, docket: &Docket) -> Proxy {
        let owner = self.owner_address(docket).clone();
        let mut others = self.nodes.keys().filter(|node| **node != owner).cloned();
        let (left, heir) = (others.next().unwrap(), others.next().unwrap());
        for (_, _, node) in &mut self.ranges {
            if *node == left {
                node.clone_from(&heir);
            }
        }
        let proxy = self.nodes.remove(&left).unwrap();
        self.announce();
        proxy
    }

    /// Fails the docket's slot over to a node at a new address.  The old
    /// primary stays in the cluster without slots, redirects commands, and
    /// relays published messages.  Returns its proxy.
    pub async fn fail_over(&mut self, docket: &Docket) -> Proxy {
        let owner = self.owner_address(docket).clone();
        let new = Proxy::start(owner.clone(), None).await;
        let address = new.address();
        let old = self.nodes.insert(owner, new).unwrap();
        old.hand_over(self.slot(docket), address);
        self.announce();
        old
    }

    /// Fails the docket's slot over as `fail_over` does, and takes the old
    /// primary out of the cluster.  The old primary runs on, and knows only
    /// the slots it had, as its own.  Returns its proxy.
    pub async fn replace_owner(&mut self, docket: &Docket) -> Proxy {
        let old = self.fail_over(docket).await;
        let owner = self.owner_address(docket);
        let had = self.ranges.iter().filter(|(_, _, node)| node == owner);
        old.answer_slots(&slots_reply(had.map(|range| (range, &old))));
        old.leave_cluster();
        old
    }

    /// Leaves one slot of the cluster unassigned.  `old`, the docket's primary
    /// before `replace_owner`, comes back with its old configuration, in which
    /// it still owns its slots and every slot has an owner.
    pub fn unassign_a_slot(&mut self, docket: &Docket, old: &Proxy) {
        let owner = self.owner_address(docket).clone();
        let before = self.ranges.iter().map(|range| match &range.2 {
            node if *node == owner => (range, old),
            node => (range, &self.nodes[node]),
        });
        old.answer_slots(&slots_reply(before));
        let mut others = self.ranges.iter_mut().filter(|range| range.2 != owner);
        others.next().unwrap().1 -= 1;
        self.announce();
    }

    /// Answers every `CLUSTER SLOTS` with the nodes' proxies.
    pub fn announce(&self) {
        self.announce_after(Duration::ZERO);
    }

    /// Answers every `CLUSTER SLOTS` with the nodes' proxies once `delay` has
    /// passed.
    pub fn announce_after(&self, delay: Duration) {
        let ranges = self.ranges.iter();
        let reply = slots_reply(ranges.map(|range| (range, &self.nodes[&range.2])));
        self.url.answer_slots_after(&reply, delay);
        self.nodes()
            .for_each(|node| node.answer_slots_after(&reply, delay));
    }

    /// Answers every `CLUSTER SLOTS` with `reply`, a RESP reply.
    pub fn answer_slots(&self, reply: &[u8]) {
        self.url.answer_slots(reply);
        self.nodes().for_each(|node| node.answer_slots(reply));
    }

    pub fn nodes(&self) -> impl Iterator<Item = &Proxy> {
        self.nodes.values()
    }

    /// The node that owns the docket's slot.
    pub fn owner(&self, docket: &Docket) -> &Proxy {
        &self.nodes[self.owner_address(docket)]
    }

    /// The nodes that do not own the docket's slot.
    pub fn bystanders(&self, docket: &Docket) -> impl Iterator<Item = &Proxy> {
        let owner = self.owner_address(docket);
        let others = self
            .nodes
            .iter()
            .filter(move |(address, _)| *address != owner);
        others.map(|(_, node)| node)
    }

    fn owner_address(&self, docket: &Docket) -> &String {
        let slot = self.slot(docket);
        let owns = |range: &&Range| (range.0..=range.1).contains(&slot);
        &self.ranges.iter().find(owns).unwrap().2
    }

    /// The number of the docket's slot, which redis-rs compares and doesn't
    /// give.
    pub fn slot(&self, docket: &Docket) -> u16 {
        let slot = Some(Slot::for_key(format!("{{{}}}", docket.name())));
        let mut numbers = self.ranges.iter().flat_map(|range| range.0..=range.1);
        numbers.find(|number| Slot::new(*number) == slot).unwrap()
    }

    /// A docket of the test's own on the cluster.  Its short timeouts let a
    /// test wait out a node that never answers.
    pub async fn docket(&self) -> Docket {
        self.docket_with(|builder| builder).await
    }

    /// A docket of the test's own on the cluster with no response timeout, as
    /// by default.
    pub async fn docket_without_a_response_timeout(&self, connection_timeout: Duration) -> Docket {
        let url = format!("redis+cluster://{}", self.url.address());
        Docket::builder(format!("docket-test-{}", uuid::Uuid::now_v7()), url)
            .connection_timeout(connection_timeout)
            .connect()
            .await
            .unwrap()
    }

    /// A docket of the test's own on the cluster, with the settings
    /// `configure` chooses.
    pub async fn docket_with(
        &self,
        configure: impl FnOnce(DocketBuilder) -> DocketBuilder,
    ) -> Docket {
        super::telemetry::install();
        let name = format!("docket-test-{}", uuid::Uuid::now_v7());
        let url = format!("redis+cluster://{}", self.url.address());
        let builder = Docket::builder(name, url)
            .connection_timeout(Duration::from_secs(3))
            .response_timeout(Duration::from_secs(1))
            .retries(2);
        configure(builder).connect().await.unwrap()
    }
}

/// A reply to `CLUSTER SLOTS` that names each range's proxy as its primary,
/// with the proxy's port as its node ID.
fn slots_reply<'a>(ranges: impl Iterator<Item = (&'a Range, &'a Proxy)>) -> Vec<u8> {
    let (mut count, mut entries) = (0, String::new());
    for ((first, last, _), proxy) in ranges {
        count += 1;
        let port = proxy.address().port();
        let _ = write!(
            entries,
            "*3\r\n:{first}\r\n:{last}\r\n*3\r\n$9\r\n127.0.0.1\r\n:{port}\r\n+{port}\r\n"
        );
    }
    format!("*{count}\r\n{entries}").into_bytes()
}

async fn proxies(ranges: &[Range]) -> BTreeMap<String, Proxy> {
    let mut proxies = BTreeMap::new();
    for (_, _, node) in ranges {
        if !proxies.contains_key(node) {
            proxies.insert(node.clone(), Proxy::start(node.clone(), None).await);
        }
    }
    proxies
}

/// A node as `CLUSTER SLOTS` lists it: host, port, ID, and metadata.
type Node = (String, u16, redis::Value, redis::Value);

async fn read_ranges(seed: &str) -> Vec<Range> {
    let client = redis::Client::open(format!("redis://{seed}")).unwrap();
    let mut seed = client.get_multiplexed_async_connection().await.unwrap();
    let ranges: Vec<(u16, u16, Node)> = redis::cmd("CLUSTER")
        .arg("SLOTS")
        .query_async(&mut seed)
        .await
        .unwrap();
    ranges
        .into_iter()
        .map(|(first, last, (host, port, _, _))| (first, last, format!("{host}:{port}")))
        .collect()
}
