//! Reads a `CLUSTER SLOTS` reply.

use redis::cluster_routing::Slot;
use redis::{Client, ConnectionAddr, ErrorKind, RedisError, RedisResult, Value, from_redis_value};

/// The nodes that serve one range of slots.
pub(super) struct Range {
    first: u16,
    last: u16,
    /// The primary, then its replicas.  A node is `None` when the reply
    /// gives it no address.
    pub nodes: Vec<Option<Client>>,
}

/// The primary of the range that holds `slot`, or `None` when no range
/// does.
pub(super) fn primary_of(ranges: &[Range], slot: Slot) -> Option<&Option<Client>> {
    ranges
        .iter()
        // redis-rs compares slots, and doesn't give their numbers.
        .find(|range| (range.first..=range.last).any(|number| Slot::new(number) == Some(slot)))
        .and_then(|range| range.nodes.first())
}

/// The ranges in a reply that `answered` sent.  The nodes keep its
/// credentials, TLS, and TCP settings.
pub(super) fn ranges(reply: Value, answered: &Client) -> RedisResult<Vec<Range>> {
    from_redis_value::<Vec<Vec<Value>>>(reply)?
        .into_iter()
        .map(|fields| range(fields, answered))
        .collect()
}

fn range(fields: Vec<Value>, answered: &Client) -> RedisResult<Range> {
    let mut fields = fields.into_iter();
    let (Some(first), Some(last)) = (fields.next(), fields.next()) else {
        return Err(malformed("a range with no slots"));
    };
    Ok(Range {
        first: from_redis_value(first)?,
        last: from_redis_value(last)?,
        nodes: fields
            .map(|fields| node(fields, answered))
            .collect::<RedisResult<_>>()?,
    })
}

/// One node of a range, read as redis-rs reads it for its command
/// connections: no host, or a wildcard address, means the host that
/// answered, and `?` means that the answering node doesn't know the
/// address.
fn node(fields: Value, answered: &Client) -> RedisResult<Option<Client>> {
    let mut fields = from_redis_value::<Vec<Value>>(fields)?.into_iter();
    let (Some(host), Some(port)) = (fields.next(), fields.next()) else {
        return Err(malformed("a node with no host and port"));
    };
    let host: Option<String> = from_redis_value(host)?;
    let port: u16 = from_redis_value(port)?;
    match host.as_deref() {
        Some("?") => Ok(None),
        None | Some("" | "0.0.0.0" | "::") => {
            let address = answered.get_connection_info().addr().to_string();
            let host = address.rsplit_once(':').map_or("", |(host, _)| host);
            at(answered, host, port).map(Some)
        }
        Some(host) => at(answered, host, port).map(Some),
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
