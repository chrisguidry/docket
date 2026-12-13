//! Finds a cluster node for a subscription or a new command connection.
//!
//! Every node of a cluster relays every published message, so a
//! subscription works on any node that is up.  It opens on the primary that
//! owns the docket's hash slot, because the docket's data needs that node
//! too.
//!
//! Docket remembers peers from the first shared command connection, so a
//! producer can reconnect even if it never subscribes. A subscription reads
//! the topology on first use and after losing a connection. A read asks
//! every remembered node and the URL's address at once, because either the
//! URL's address or all of the remembered nodes can be gone.  It takes the
//! first reply that covers every slot and comes from a node that the last
//! complete reply listed, so a node that is gone or never answers doesn't hold
//! up such a reply.
//!
//! A node that was cut off from the cluster still names itself the primary of
//! its slots after another node takes them over.  It can know only its own
//! slots, or still cover all of them, and then the URL can be what leads to
//! it.  So a read uses any other reply only when no listed node gives a
//! complete one within [`COMPLETE_REPLY_WAIT`] of the first reply.
//!
//! redis-rs follows the redirects that commands get, and doesn't report them.
//! So [`Topology::moved`] takes a reply that came back with a command on the
//! docket's keys, from the node that serves them now.
//!
//! Each read opens connections of its own and closes them, because one kept
//! from an earlier read can lead to a node that vanished without closing it.

use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use futures::stream::{FuturesUnordered, StreamExt};
use redis::aio::ConnectionLike;
use redis::cluster_routing::Slot;
use redis::{
    Client, ErrorKind, FromRedisValue, Pipeline, RedisError, RedisResult, Value, cmd,
    from_redis_value,
};
use tokio::time::timeout_at;

use super::credentials::{self, Checked};
use reply::{Node, Range, covered, primary_of, ranges};

mod reply;
#[cfg(test)]
mod tests;

/// How many equal shares a subscription's connection timeout has: one to
/// read the topology, one to open on the slot's owner, and one to open on
/// the URL's address when the first two run out.
const SHARES: u32 = 3;

/// How many hash slots a cluster has.
const SLOTS: usize = 16384;

/// How long a read waits for a complete reply from a listed node once another
/// reply names the slot's primary.  A cluster that leaves slots unassigned has
/// no complete reply to give, so without this limit one node that never answers
/// would make every read of that cluster last until its deadline.
const COMPLETE_REPLY_WAIT: Duration = Duration::from_secs(1);

/// How long a finished read counts for other subscriptions that the same
/// event broke.
const RECENT: Duration = Duration::from_secs(1);

/// How long one subscription's check of the slot's owner, by
/// [`Topology::moved`], counts for the others that open on that owner or are
/// open there.
///
/// Without it, every `result()` would cost the owner a `CLUSTER SLOTS` when
/// it opens, and again at each heartbeat interval while it waits.  It gives up
/// little: a `result()` that skips a check is in the same position as the
/// subscription that confirmed the owner, and moves at its next check after
/// this has passed.  A worker's cancellation listener checks every heartbeat
/// reply.
const CONFIRMED: Duration = Duration::from_secs(1);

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
    /// What the last usable reply said.  A failed read leaves it, so
    /// the next read asks the same nodes again.
    known: Option<Known>,
    /// The nodes in the last complete reply.  When `known` is partial, they
    /// are the way back to the rest of the cluster.
    complete: Vec<Client>,
    /// How many complete replies have dropped the last known owner.
    removals: u64,
    /// Whether subscriptions can use `known` without another read.
    current: bool,
    /// How many reads have finished, whether they succeeded or failed, and
    /// how many replies [`Topology::moved`] took.
    reads: u64,
    /// When the last of those was.
    read_at: Option<Instant>,
    /// The last check that found the same owner, unless one of those came
    /// after it.
    confirmed: Option<Confirmed>,
}

/// That the node with the ID `owner_id` still owned `slot`.
struct Confirmed {
    slot: Slot,
    owner_id: String,
    at: Instant,
}

/// What one node's `CLUSTER SLOTS` reply says.
#[derive(Clone)]
struct Known {
    slot: Slot,
    /// The primary that owns `slot`, or `None` when the reply gives it no
    /// address.
    owner: Option<Client>,
    owner_id: Option<String>,
    /// Every node in the reply.
    nodes: Vec<Client>,
    /// How many slots the reply covers.
    covered: usize,
}

impl Known {
    /// What the reply with these `ranges`, from `answered`, says.  It builds a
    /// client for every node.
    fn new(answered: &Client, slot: Slot, owner: &Node, ranges: &[Range]) -> Self {
        let named = ranges.iter().flat_map(|range| &range.nodes);
        Self {
            slot,
            owner: owner.client(answered),
            owner_id: owner.id.clone(),
            nodes: distinct(named.filter_map(|node| node.client(answered))),
            covered: covered(ranges),
        }
    }

    fn is_complete(&self) -> bool {
        self.covered == SLOTS
    }
}

/// Where a subscription opens.
#[derive(Default)]
pub(super) struct Route {
    /// The slot's owner, or `None` when no read found its address.
    pub owner: Option<Client>,
    /// The owner's node ID, or `None` when no read found it.
    pub owner_id: Option<String>,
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
        let known = self.current(slot);
        Route {
            owner_id: known.as_ref().and_then(|known| known.owner_id.clone()),
            owner: known.and_then(|known| known.owner),
            reads: self.state().reads,
        }
    }

    /// The ID of `key`'s owner when it is another node than `owner_id`, or
    /// any node when `owner_id` is `None`, by `reply`, the `CLUSTER SLOTS`
    /// reply of the node that serves `key`.
    ///
    /// If so, the next subscription uses `reply`, even a partial one.  A read
    /// could end with the old owner's reply again, because a node that left the
    /// cluster can give a complete reply that is out of date.  If `reply` names
    /// `owner_id`, that counts as a check for [`Topology::confirmed`].
    pub fn moved(&self, key: &str, owner_id: Option<&str>, reply: Value) -> Option<String> {
        let slot = Slot::for_key(key);
        let ranges = ranges(reply).unwrap_or_default();
        let owner = primary_of(&ranges, slot)?;
        let id = owner.id.as_deref()?;
        if owner_id == Some(id) {
            self.state().confirmed = Some(Confirmed {
                slot,
                owner_id: id.to_owned(),
                at: Instant::now(),
            });
            return None;
        }
        let id = id.to_owned();
        // redis-rs doesn't say which node answered.  A reply that leaves out
        // the hosts comes from nodes that share one, which is the URL's.
        let known = Known::new(&self.url, slot, owner, &ranges);
        self.state().finish(Some(known));
        Some(id)
    }

    /// Whether [`Topology::moved`] found within the last [`CONFIRMED`] that
    /// `key`'s slot still belongs to `owner_id`.
    pub fn confirmed(&self, key: &str, owner_id: &str) -> bool {
        let slot = Slot::for_key(key);
        self.state().confirmed.as_ref().is_some_and(|confirmed| {
            confirmed.slot == slot
                && confirmed.owner_id == owner_id
                && confirmed.at.elapsed() < CONFIRMED
        })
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

    /// The nodes in the last complete reply, and in a partial one since.
    pub fn remembered(&self) -> Vec<Client> {
        let state = self.state();
        let known = state.known.iter().flat_map(|known| &known.nodes);
        distinct(state.complete.iter().chain(known).cloned())
    }

    pub fn removals(&self) -> u64 {
        self.state().removals
    }

    /// An add-only producer may never open a subscription. Keep peers for
    /// its first reconnect, without changing how subscriptions choose a node.
    pub async fn remember(&self, slot: Slot, connection: &mut impl ConnectionLike) {
        if self.state().known.is_some() {
            return;
        }
        let mut slots = cmd("CLUSTER");
        slots.arg("SLOTS");
        let reply = tokio::time::timeout(self.share, slots.query_async(connection)).await;
        if let Ok(Ok(reply)) = reply
            && let Ok(known) = learn(&self.url, slot, reply)
        {
            // A concurrent subscription's own reply takes precedence.
            self.state().known.get_or_insert(known);
        }
    }

    fn old_owner(&self) -> Option<Client> {
        self.state()
            .known
            .as_ref()
            .and_then(|known| known.owner.clone())
    }

    /// A primary to connect through, from a fresh reply by a remembered
    /// peer. After CLUSTERDOWN the old owner may still name itself.
    pub async fn owner_from_peers(
        &self,
        credentials: Option<&Checked>,
        skip_owner: bool,
    ) -> Option<Client> {
        let slot = self.state().known.as_ref()?.slot;
        let old = self.old_owner();
        let peers = self
            .remembered()
            .into_iter()
            .filter(|node| !skip_owner || !includes(old.as_slice(), node));
        let asking =
            peers.map(|node| async move { Ok((ask(node, slot, credentials).await?, true)) });
        let deadline = tokio::time::Instant::now() + self.share * SHARES;
        most_complete(asking.collect(), deadline).await?.owner
    }

    /// The servers to check new credentials against, in order: the URL's
    /// address, then the slot's last known owner.
    pub fn checking(&self) -> Vec<Client> {
        let owner = self.old_owner();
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
        let complete = self.state().complete.clone();
        let nodes = [self.url.clone()].into_iter().chain(self.remembered());
        let asking = nodes.map(|node| {
            let listed = includes(&complete, &node);
            async move { Ok((ask(node, slot, credentials).await?, listed)) }
        });
        let known = most_complete(asking.collect(), deadline).await;
        self.state().finish(known);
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

impl State {
    /// Counts a read, and has subscriptions use what it found.
    fn finish(&mut self, found: Option<Known>) {
        self.reads += 1;
        self.read_at = Some(Instant::now());
        self.confirmed = None;
        if let Some(found) = found {
            if found.is_complete() {
                // While a node is down, redis-rs can reach the new owner
                // by chance without a MOVED. It then returns to the old
                // primary as soon as that node accepts connections again.
                if let Some(old) = self.known.as_ref().and_then(|known| known.owner.as_ref())
                    && !includes(&found.nodes, old)
                {
                    self.removals += 1;
                }
                self.complete.clone_from(&found.nodes);
            }
            self.known = Some(found);
            self.current = true;
        }
    }
}

/// The first answer that covers every slot and comes from a listed node, which
/// each answer says.  If none has come by `deadline`, or
/// [`COMPLETE_REPLY_WAIT`] after the first answer, or every node has answered
/// or failed, the one that covers the most, and the earliest of equals.
/// Returning drops the other requests, which closes their connections.
///
/// Without any remembered peers, the URL's answer ends the read.
async fn most_complete(
    mut asking: FuturesUnordered<impl Future<Output = RedisResult<(Known, bool)>>>,
    mut deadline: tokio::time::Instant,
) -> Option<Known> {
    let mut best: Option<Known> = None;
    while let Ok(Some(answer)) = timeout_at(deadline, asking.next()).await {
        match answer {
            Ok((known, true)) if known.is_complete() => return Some(known),
            Ok((known, _)) => {
                if best.is_none() {
                    deadline = deadline.min(tokio::time::Instant::now() + COMPLETE_REPLY_WAIT);
                }
                let most = best.as_ref().map_or(0, |best| best.covered);
                best = Some(known).filter(|known| known.covered > most).or(best);
            }
            Err(error) => {
                let error = super::without_repeated_arguments(error);
                tracing::debug!(%error, "a cluster node gave no topology");
            }
        }
    }
    best
}

/// Sends `pipeline`, whose commands are on one docket's keys, and when `ask`,
/// `CLUSTER SLOTS` after them, so that the node which serves the keys answers
/// it.  Returns their replies, and the reply for [`Topology::moved`], which can
/// be an error: a node that refuses `CLUSTER SLOTS` fails nothing.
pub(crate) async fn with_slots<T: FromRedisValue>(
    mut pipeline: Pipeline,
    connection: &mut impl ConnectionLike,
    ask: bool,
) -> RedisResult<(T, Option<Value>)> {
    if ask {
        pipeline.cmd("CLUSTER").arg("SLOTS");
    }
    let replies = pipeline.ignore_errors();
    let mut replies: Vec<Value> = replies.query_async(connection).await?;
    let slots = if ask { replies.pop() } else { None };
    let replies: RedisResult<Vec<Value>> = replies.into_iter().map(Value::extract_error).collect();
    let replies = replies
        .and_then(|replies| from_redis_value(Value::Array(replies)).map_err(RedisError::from))?;
    Ok((replies, slots))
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
    let ranges = ranges(reply)?;
    let owner = primary_of(&ranges, slot).ok_or_else(|| {
        RedisError::from((
            ErrorKind::ClusterConnectionNotFound,
            "the node names no primary for the docket's slot",
        ))
    })?;
    Ok(Known::new(answered, slot, owner, &ranges))
}

/// Whether one of `clients` has the address of `client`.  A host name and the
/// IP address that it resolves to are different addresses here.
fn includes(clients: &[Client], client: &Client) -> bool {
    let address = client.get_connection_info().addr();
    clients
        .iter()
        .any(|known| known.get_connection_info().addr() == address)
}

/// One client for each address.
fn distinct(clients: impl Iterator<Item = Client>) -> Vec<Client> {
    let mut distinct: Vec<Client> = Vec::new();
    for client in clients {
        if !includes(&distinct, &client) {
            distinct.push(client);
        }
    }
    distinct
}
