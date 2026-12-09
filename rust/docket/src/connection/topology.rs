//! Finds the node that a cluster subscription opens on.
//!
//! Every node of a cluster relays every published message, so a
//! subscription works on any node.  A subscription opens on the primary
//! that owns its topic's hash slot when it subscribes.  The node the URL
//! names can leave the cluster, and a managed service's address can stop
//! passing anything once the node behind it is replaced.  A subscription
//! on either would fail, or go quiet, for good.

use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use redis::{Client, ConnectionAddr, ErrorKind, RedisError, RedisResult, Value, cmd};
use tokio::sync::OnceCell;

#[cfg(test)]
mod tests;

/// A client for the primary that owns `key`'s hash slot, with `url`'s
/// credentials, TLS, and TCP settings.  It asks the cluster through
/// `topology`, which opens from `cluster` on first use.
pub(super) async fn slot_owner(
    cluster: &ClusterClient,
    topology: &OnceCell<ClusterConnection>,
    url: &Client,
    key: &str,
) -> RedisResult<Client> {
    let connection = topology
        .get_or_try_init(|| cluster.get_async_connection())
        .await?;
    let (mut asking_slot, mut asking_slots) = (connection.clone(), connection.clone());
    let (mut keyslot, mut slots) = (cmd("CLUSTER"), cmd("CLUSTER"));
    keyslot.arg("KEYSLOT").arg(key);
    slots.arg("SLOTS");
    futures::future::try_join(
        keyslot.query_async::<u16>(&mut asking_slot),
        slots.query_async::<Value>(&mut asking_slots),
    )
    .await
    .and_then(|(slot, slots)| primary(slots, slot))
    .and_then(|owner| client_for(url, owner))
}

/// The host and port of the primary that a `CLUSTER SLOTS` reply names for
/// `slot`.  The host is `None` when the primary announces no address, as
/// a null or `?`.
fn primary(slots: Value, slot: u16) -> RedisResult<(Option<String>, u16)> {
    let ranges: Vec<Vec<Value>> = redis::from_redis_value(slots)?;
    for range in ranges {
        let mut fields = range.into_iter();
        let (Some(start), Some(end), Some(primary)) = (fields.next(), fields.next(), fields.next())
        else {
            return Err(malformed("a slot range with no primary"));
        };
        let (start, end): (u16, u16) = (
            redis::from_redis_value(start)?,
            redis::from_redis_value(end)?,
        );
        if !(start..=end).contains(&slot) {
            continue;
        }
        let mut node = redis::from_redis_value::<Vec<Value>>(primary)?.into_iter();
        let (Some(host), Some(port)) = (node.next(), node.next()) else {
            return Err(malformed("a primary with no host and port"));
        };
        let host: Option<String> = redis::from_redis_value(host)?;
        let host = host.filter(|host| !host.is_empty() && host != "?");
        return Ok((host, redis::from_redis_value(port)?));
    }
    Err(RedisError::from((
        ErrorKind::ClusterConnectionNotFound,
        "no primary owns the slot",
        slot.to_string(),
    )))
}

/// `url`'s client with `owner`'s address.  A primary that announces no
/// address leaves the URL's address in place: the slot owner's is unknown,
/// because the reply came from whichever node redis-rs asked.
fn client_for(url: &Client, owner: (Option<String>, u16)) -> RedisResult<Client> {
    let (Some(host), port) = owner else {
        return Ok(url.clone());
    };
    let info = url.get_connection_info().clone();
    let address = match info.addr().clone() {
        ConnectionAddr::TcpTls {
            insecure,
            tls_params,
            ..
        } => ConnectionAddr::TcpTls {
            host,
            port,
            insecure,
            tls_params,
        },
        _ => ConnectionAddr::Tcp(host, port),
    };
    Client::open(info.set_addr(address))
}

fn malformed(what: &'static str) -> RedisError {
    RedisError::from((
        ErrorKind::Parse,
        "CLUSTER SLOTS replied with",
        what.to_owned(),
    ))
}
