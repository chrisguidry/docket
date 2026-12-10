//! Reads a `CLUSTER SLOTS` reply.

use redis::cluster_routing::Slot;
use redis::{Client, ConnectionAddr, ErrorKind, RedisError, RedisResult, Value, from_redis_value};

/// The nodes that serve one range of slots.
pub(super) struct Range {
    first: u16,
    last: u16,
    /// The primary, then its replicas.
    pub nodes: Vec<Node>,
}

pub(super) struct Node {
    host: Option<String>,
    port: u16,
    /// The node's ID, which it keeps when its address or its role changes.
    pub id: Option<String>,
}

/// How many slots the ranges hold.
pub(super) fn covered(ranges: &[Range]) -> usize {
    ranges
        .iter()
        .map(|range| (range.first..=range.last).len())
        .sum()
}

/// The primary of the range that holds `slot`, or `None` when no range
/// does.
pub(super) fn primary_of(ranges: &[Range], slot: Slot) -> Option<&Node> {
    ranges
        .iter()
        // redis-rs compares slots, and doesn't give their numbers.
        .find(|range| (range.first..=range.last).any(|number| Slot::new(number) == Some(slot)))
        .and_then(|range| range.nodes.first())
}

pub(super) fn ranges(reply: Value) -> RedisResult<Vec<Range>> {
    from_redis_value::<Vec<Vec<Value>>>(reply)?
        .into_iter()
        .map(range)
        .collect()
}

fn range(fields: Vec<Value>) -> RedisResult<Range> {
    let mut fields = fields.into_iter();
    let (Some(first), Some(last)) = (fields.next(), fields.next()) else {
        return Err(malformed("a range with no slots"));
    };
    Ok(Range {
        first: from_redis_value(first)?,
        last: from_redis_value(last)?,
        nodes: fields.map(node).collect::<RedisResult<_>>()?,
    })
}

fn node(fields: Value) -> RedisResult<Node> {
    let mut fields = from_redis_value::<Vec<Value>>(fields)?.into_iter();
    let (Some(host), Some(port)) = (fields.next(), fields.next()) else {
        return Err(malformed("a node with no host and port"));
    };
    Ok(Node {
        host: from_redis_value(host)?,
        port: from_redis_value(port)?,
        id: fields.next().and_then(|id| from_redis_value(id).ok()),
    })
}

impl Node {
    /// A client for the node, from a reply that `answered` sent, with the
    /// credentials, TLS, and TCP settings of `answered`.  `None` when the
    /// reply gives the node no address.
    ///
    /// This reads the host as redis-rs does for its command connections: no
    /// host, or a wildcard address, means the host that answered, and `?`
    /// means that the answering node doesn't know the address.
    pub fn client(&self, answered: &Client) -> Option<Client> {
        match self.host.as_deref() {
            Some("?") => None,
            None | Some("" | "0.0.0.0" | "::") => {
                let address = answered.get_connection_info().addr().to_string();
                let host = address.rsplit_once(':').map_or("", |(host, _)| host);
                at(answered, host, self.port).ok()
            }
            Some(host) => at(answered, host, self.port).ok(),
        }
    }
}

/// `client` at another host and port.
fn at(client: &Client, host: &str, port: u16) -> RedisResult<Client> {
    let info = client.get_connection_info().clone();
    let host = host.to_owned();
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
