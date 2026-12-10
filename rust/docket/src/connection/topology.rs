//! Finds the node that a cluster subscription opens on.
//!
//! Every node of a cluster relays every published message, so a
//! subscription works on any node that is up.  It opens on the primary that
//! owns the docket's hash slot, because the docket's data needs that node
//! too.
//!
//! Docket remembers the last `CLUSTER SLOTS` reply, and reads it again only
//! after a subscription fails to open or loses its connection.  A read asks
//! every remembered node and the URL's address at once and takes the first
//! usable reply, so a node that is gone or never answers holds nothing up.
//! Either the URL's address or all of the remembered nodes can be gone.
//! Each read opens connections of its own and closes them, because one kept
//! from an earlier read can lead to a node that vanished without closing it.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures::future::{FutureExt, select_ok};
use redis::cluster_routing::Slot;
use redis::{Client, ErrorKind, RedisError, RedisResult, Value, cmd};
use tokio::time::timeout_at;

use super::credentials::{self, Checked};
use super::within;
use reply::{Range, primary_of, ranges};

mod reply;
#[cfg(test)]
mod tests;

/// How many equal shares a subscription's connection timeout has: one to
/// read the topology, one to open on the slot's owner, and one to open on
/// the URL's address when the first two run out.
const SHARES: u32 = 3;

/// How long a finished read counts for other subscriptions that the same
/// event broke.
const RECENT: Duration = Duration::from_secs(1);

pub(crate) struct Topology {
    /// The URL's address, with the credentials, TLS, and TCP settings that
    /// the connections to the other nodes use too.
    url: Client,
    /// How long one read, or one open on the slot's owner, may take.
    share: Duration,
    state: Mutex<State>,
    /// Held during a read, so that callers that need one at the same time
    /// share it.
    reading: tokio::sync::Mutex<()>,
}

#[derive(Default)]
struct State {
    /// What the last successful read found.  A failed read leaves it, so
    /// the next read asks the same nodes again.
    known: Option<Known>,
    /// Whether subscriptions can use `known` without another read.
    current: bool,
    /// How many reads have finished, whether they succeeded or failed.
    reads: u64,
    /// When the last read finished.
    read_at: Option<Instant>,
}

/// What one node's `CLUSTER SLOTS` reply says.
#[derive(Clone)]
struct Known {
    slot: Slot,
    /// The primary that owns `slot`, or `None` when the reply gives it no
    /// address.
    owner: Option<Client>,
    /// Every node in the reply.
    nodes: Vec<Client>,
}

/// Where a subscription opens.
pub(super) struct Route {
    /// The slot's owner, or `None` when no read found its address.
    pub owner: Option<Client>,
    /// The number of reads that had finished, for [`Topology::expire`].
    pub reads: u64,
}

impl Topology {
    pub fn new(url: Client, connection_timeout: Duration) -> Self {
        Self {
            url,
            share: connection_timeout / SHARES,
            state: Mutex::default(),
            reading: tokio::sync::Mutex::default(),
        }
    }

    pub fn url(&self) -> &Client {
        &self.url
    }

    pub fn share(&self) -> Duration {
        self.share
    }

    /// Where a subscription to `key` opens, from the remembered topology,
    /// or from a read when there is none to use.
    pub async fn route(&self, key: &str, credentials: Option<&Checked>) -> Route {
        let slot = Slot::for_key(key);
        let reads = self.state().reads;
        if self.current(slot).is_none() {
            self.read(slot, reads, credentials).await;
        }
        Route {
            owner: self.current(slot).and_then(|known| known.owner),
            reads: self.state().reads,
        }
    }

    /// Makes the next subscription read the topology, after a subscription
    /// whose route had this count of `reads` failed or lost its connection.
    ///
    /// A read that finished just now, after that route, stands: it was for
    /// another subscription that the same event broke.  An older one
    /// doesn't, because a subscription can outlive many reads.
    pub fn expire(&self, reads: u64) {
        let mut state = self.state();
        let shared = state.reads != reads
            && state
                .read_at
                .is_some_and(|read_at| read_at.elapsed() < RECENT);
        if !shared {
            state.current = false;
        }
    }

    /// The nodes that the last successful read found.
    pub fn remembered(&self) -> Vec<Client> {
        let state = self.state();
        state.known.iter().flat_map(|k| k.nodes.clone()).collect()
    }

    /// The servers to check new credentials against, in order: the URL's
    /// address, then the slot's last known owner.
    pub fn checking(&self) -> Vec<Client> {
        let owner = self.state().known.as_ref().and_then(|k| k.owner.clone());
        [self.url.clone()].into_iter().chain(owner).collect()
    }

    /// Reads the topology, unless another caller's read finishes first,
    /// after the `reads` that this caller saw.
    ///
    /// One share bounds the wait for another caller's read and this read
    /// together.  Nothing else bounds that wait: the other caller can stop
    /// polling its future in the middle of a read.
    async fn read(&self, slot: Slot, reads: u64, credentials: Option<&Checked>) {
        let deadline = tokio::time::Instant::now() + self.share;
        let Ok(_reading) = timeout_at(deadline, self.reading.lock()).await else {
            return;
        };
        if self.state().reads != reads {
            return;
        }
        let asking = [self.url.clone()]
            .into_iter()
            .chain(self.remembered())
            .map(|node| ask(node, slot, credentials).boxed());
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let answer = within(Some(left), select_ok(asking)).await;
        let mut state = self.state();
        state.reads += 1;
        state.read_at = Some(Instant::now());
        match answer {
            Ok((known, _)) => {
                state.known = Some(known);
                state.current = true;
            }
            Err(error) => tracing::debug!(%error, "no cluster node gave its topology"),
        }
    }

    fn current(&self, slot: Slot) -> Option<Known> {
        let state = self.state();
        let known = state.known.as_ref().filter(|known| known.slot == slot);
        known.filter(|_| state.current).cloned()
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Asks `node` for the topology, over a connection that closes afterwards.
/// A reply that names no primary for `slot` is an error, because a node
/// that has just joined answers before it learns who owns the slots.
async fn ask(node: Client, slot: Slot, credentials: Option<&Checked>) -> RedisResult<Known> {
    let client = credentials::signed_in(&node, credentials).await?;
    let mut connection = client
        .get_multiplexed_async_connection_with_config(&credentials::untimed())
        .await?;
    cmd("CLUSTER")
        .arg("SLOTS")
        .query_async(&mut connection)
        .await
        .and_then(|reply| learn(&node, slot, reply))
}

fn learn(answered: &Client, slot: Slot, reply: Value) -> RedisResult<Known> {
    let ranges: Vec<Range> = ranges(reply, answered)?;
    let owner = primary_of(&ranges, slot).ok_or_else(|| {
        RedisError::from((
            ErrorKind::ClusterConnectionNotFound,
            "the node names no primary for the docket's slot",
        ))
    })?;
    let mut nodes: Vec<Client> = Vec::new();
    for node in ranges.iter().flat_map(|range| range.nodes.iter().flatten()) {
        let address = node.get_connection_info().addr();
        if !nodes
            .iter()
            .any(|known| known.get_connection_info().addr() == address)
        {
            nodes.push(node.clone());
        }
    }
    Ok(Known {
        slot,
        owner: owner.clone(),
        nodes,
    })
}
