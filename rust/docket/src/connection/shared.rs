//! The connection that a docket shares among its callers, and the handles
//! that run commands on it.

use std::sync::Arc;

use redis::aio::ConnectionLike;
use redis::cluster_routing::Slot;
use redis::{Cmd, Pipeline, RedisFuture, RedisResult, Value};
use tokio::sync::Mutex;

use super::{Backend, Connection, Kind, without_repeated_arguments};

#[derive(Default)]
struct Current {
    connection: Option<Arc<Connection>>,
    cluster_down: bool,
    removals: u64,
}

/// The connection that a docket shares among its callers.  It opens the
/// connection on first use, and opens a new one after Redis drops it, so a
/// producer survives a Redis restart without help.
pub(crate) struct Shared {
    backend: Arc<Backend>,
    current: Mutex<Current>,
    slot: Slot,
}

impl Shared {
    pub fn new(backend: Arc<Backend>, key: &str) -> Self {
        Self {
            backend,
            current: Mutex::default(),
            slot: Slot::for_key(key),
        }
    }

    pub fn backend(&self) -> &Arc<Backend> {
        &self.backend
    }

    /// A handle on the shared connection, which connects on its first
    /// command.
    pub fn handle(self: &Arc<Self>) -> Handle {
        Handle {
            shared: Arc::clone(self),
        }
    }

    /// A handle on the shared connection, once the connection is open.
    pub async fn get(self: &Arc<Self>) -> RedisResult<Handle> {
        self.connection().await?;
        Ok(self.handle())
    }

    async fn connection(&self) -> RedisResult<Arc<Connection>> {
        let mut current = self.current.lock().await;
        let removals = match &self.backend.kind {
            Kind::Cluster { topology, .. } => topology.removals(),
            _ => 0,
        };
        if let Some(connection) = current.connection.as_ref()
            && current.removals == removals
        {
            return Ok(Arc::clone(connection));
        }
        let mut connection = self.backend.connect_after(current.cluster_down).await?;
        if let Kind::Cluster { topology, .. } = &self.backend.kind {
            topology.remember(self.slot, &mut connection).await;
        }
        current.removals = removals;
        let connection = Arc::new(connection);
        current.connection = Some(Arc::clone(&connection));
        Ok(connection)
    }
}

/// A handle on the shared connection.  Each command runs on the connection
/// the docket holds at that moment, so a handle kept across a Redis restart
/// goes on working once Redis is back.
pub(crate) struct Handle {
    shared: Arc<Shared>,
}

impl Handle {
    /// Forgets an unusable connection so the next command opens a new one.
    async fn check<T>(&self, used: &Arc<Connection>, result: RedisResult<T>) -> RedisResult<T> {
        // These replies are raw values, so a parse error here comes from the
        // connection, such as one that closed partway through a reply.
        let gone = |error: &redis::RedisError| {
            error.is_connection_dropped()
                || error.is_io_error()
                || error.kind() == redis::ErrorKind::Parse
                // A cluster connection that lost every node opens again from
                // where it first opened, and that node can have left.
                || error.kind() == redis::ErrorKind::ClusterConnectionNotFound
        };
        if let Err(error) = &result {
            // A cut-off primary can stay reachable and answer CLUSTERDOWN
            // forever. redis-rs retries there without reading the slots.
            let cluster_down =
                error.kind() == redis::ErrorKind::Server(redis::ServerErrorKind::ClusterDown);
            if gone(error) || cluster_down {
                let mut current = self.shared.current.lock().await;
                // Other commands may have already reconnected by the time
                // this caller takes its error off the old connection.
                if current
                    .connection
                    .as_ref()
                    .is_some_and(|open| Arc::ptr_eq(open, used))
                {
                    current.connection = None;
                    current.cluster_down = cluster_down;
                }
            }
        }
        result.map_err(without_repeated_arguments)
    }
}

impl ConnectionLike for Handle {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        Box::pin(async move {
            let used = self.shared.connection().await?;
            let mut connection = (*used).clone();
            let result = connection.req_packed_command(cmd).await;
            self.check(&used, result).await
        })
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        Box::pin(async move {
            let used = self.shared.connection().await?;
            let mut connection = (*used).clone();
            let result = connection
                .req_packed_commands(pipeline, offset, count)
                .await;
            self.check(&used, result).await
        })
    }

    /// The database of the open connection, or 0 before one opens.
    fn get_db(&self) -> i64 {
        self.shared
            .current
            .try_lock()
            .ok()
            .and_then(|current| current.connection.as_deref().map(ConnectionLike::get_db))
            .unwrap_or(0)
    }
}
