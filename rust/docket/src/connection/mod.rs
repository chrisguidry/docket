//! Connections to the Redis behind a docket, whatever kind of server it is.

mod clients;
mod credentials;
mod settings;
#[cfg(test)]
pub(crate) mod slots;
mod subscription;
#[cfg(test)]
mod tests;
mod topology;
mod url;

use std::sync::Arc;
use std::time::Duration;

use redis::aio::{ConnectionLike, MultiplexedConnection, PubSub};
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use redis::sentinel::SentinelClient;
use redis::{AsyncConnectionConfig, Client, Cmd, Pipeline, RedisFuture, RedisResult, Value};
use tokio::sync::Mutex;
use tokio_util::sync::DropGuard;

use crate::error::Result;
use clients::{client, cluster_client};
pub(crate) use credentials::Provider;
use credentials::{Checked, Server};
pub(crate) use settings::{Keepalive, Settings};
use subscription::Resp3;
pub(crate) use subscription::{Subscription, Topics};
use url::Target;
pub(crate) use url::redact;

/// How to reach the Redis behind a docket.
pub(crate) struct Backend {
    kind: Kind,
    /// The provider's credentials, each new set checked against the server
    /// first; `None` without a provider, or on the memory engine, which
    /// ignores credentials.
    credentials: Option<Checked>,
    /// Ends the task that checks the provider's credentials.
    _checking: Option<DropGuard>,
    settings: Settings,
}

enum Kind {
    Standalone(Client),
    Cluster {
        client: Box<ClusterClient>,
        /// The same cluster with no response timeout, for an application's
        /// own commands.
        application: Box<ClusterClient>,
        /// The URL's node.  A subscription opens a plain connection with its
        /// credentials, TLS, and TCP settings, to the primary that owns the
        /// topic's hash slot.
        pubsub: Client,
        /// Finds the primary that owns a topic's hash slot.  It opens on the
        /// first subscription.
        topology: tokio::sync::OnceCell<ClusterConnection>,
    },
    /// Shared with the checks of new credentials, which authenticate
    /// against the primary the sentinels name.
    Sentinel(Arc<Mutex<SentinelClient>>),
    #[cfg(feature = "memory")]
    Memory(crate::memory::MemoryServer),
}

impl Backend {
    pub fn open(url: &str, credentials: Option<Provider>, settings: Settings) -> Result<Self> {
        #[cfg(not(feature = "tls"))]
        if url.starts_with("rediss") {
            return Err(crate::Error::url(
                url,
                "rediss:// needs docket's tls feature",
            ));
        }
        settings.validate()?;
        let has_provider = credentials.is_some();
        let checking = |server| {
            credentials.map(|provider| Checked::new(provider, server, settings.connection_timeout))
        };
        let (kind, checked) = match url::parse(url)? {
            Target::Standalone(url) => client(&url, &settings).map(|client| {
                let checked = checking(Server::Direct(Box::new(client.clone())));
                (Kind::Standalone(client), checked)
            }),
            Target::Cluster(node) => client(&node, &settings).and_then(|pubsub| {
                let checked = checking(Server::Direct(Box::new(pubsub.clone())));
                let cluster = |response_timeout| {
                    cluster_client(&node, &settings, response_timeout, checked.as_ref())
                        .map(Box::new)
                };
                cluster(settings.response_timeout).and_then(|client| {
                    cluster(None).map(|application| {
                        let kind = Kind::Cluster {
                            client,
                            application,
                            pubsub,
                            topology: tokio::sync::OnceCell::new(),
                        };
                        (kind, checked.clone())
                    })
                })
            }),
            Target::Sentinel(sentinel) => {
                clients::sentinel_client(sentinel, &settings).map(|client| {
                    let client = Arc::new(Mutex::new(client));
                    let checked = checking(Server::Sentinel(Arc::clone(&client)));
                    (Kind::Sentinel(client), checked)
                })
            }
            #[cfg(feature = "memory")]
            Target::Memory(url) => {
                Ok((Kind::Memory(crate::memory::MemoryServer::open(&url)), None))
            }
            #[cfg(not(feature = "memory"))]
            Target::Memory(url) => {
                return Err(crate::Error::url(
                    &url,
                    "memory:// needs docket's memory feature",
                ));
            }
        }?;
        let url_credentials = match &kind {
            Kind::Standalone(client) | Kind::Cluster { pubsub: client, .. } => {
                credentials::has_credentials(client)
            }
            Kind::Sentinel(_) => false,
            #[cfg(feature = "memory")]
            Kind::Memory(_) => false,
        };
        if has_provider && url_credentials {
            return Err(crate::Error::url(
                url,
                "it carries credentials, and a credential provider gives them too",
            ));
        }
        Ok(Self {
            kind,
            _checking: checked.as_ref().map(Checked::guard),
            credentials: checked,
            settings,
        })
    }

    /// The prefix of every key in the docket.  On a cluster it is a hash tag,
    /// so that every key of the docket lands in one slot and the Lua scripts
    /// can touch them together.
    pub fn prefix(&self, name: &str) -> String {
        match self.kind {
            Kind::Cluster { .. } => format!("{{{name}}}"),
            _ => name.to_owned(),
        }
    }

    /// Opens a new connection for docket's own commands.  Blocking reads
    /// hold their connection for the whole block, so each loop that blocks
    /// opens its own.
    pub async fn connect(&self) -> RedisResult<Connection> {
        self.connect_for(Purpose::Docket).await
    }

    /// Opens a new connection for an application's own commands.  It has
    /// no response timeout whatever the docket's is, as pydocket's
    /// `docket.redis()` has none, so an application's blocking command waits
    /// as long as it asks to.
    pub async fn connect_for_application(&self) -> RedisResult<Connection> {
        self.connect_for(Purpose::Application).await
    }

    async fn connect_for(&self, purpose: Purpose) -> RedisResult<Connection> {
        let response_timeout = match purpose {
            Purpose::Docket => self.settings.response_timeout,
            Purpose::Application => None,
        };
        let config = AsyncConnectionConfig::new()
            .set_connection_timeout(Some(self.settings.connection_timeout))
            .set_response_timeout(response_timeout);
        let config = match &self.credentials {
            Some(provider) => config.set_credentials_provider(provider.clone()),
            None => config,
        };
        match &self.kind {
            Kind::Standalone(client) => client
                .get_multiplexed_async_connection_with_config(&config)
                .await
                .map(Connection::Single),
            Kind::Cluster {
                client,
                application,
                ..
            } => {
                let client = match purpose {
                    Purpose::Docket => client,
                    Purpose::Application => application,
                };
                client.get_async_connection().await.map(Connection::Cluster)
            }
            Kind::Sentinel(client) => {
                // The master can move after a failover, so each new connection
                // asks the sentinels where it is now.
                let client = client.lock().await.async_get_client().await?;
                client
                    .get_multiplexed_async_connection_with_config(&config)
                    .await
                    .map(Connection::Single)
            }
            #[cfg(feature = "memory")]
            Kind::Memory(server) => server.connection().await.map(Connection::Single),
        }
    }

    /// Subscribes to `topics`.  With a credentials provider, the
    /// subscription sends AUTH on its own connection each time the
    /// credentials rotate.
    ///
    /// One connection timeout bounds the whole open: finding the Sentinel
    /// primary, taking the provider's credentials, and connecting.  The
    /// subscribe is bounded by the response timeout when the docket has one:
    /// redis-rs's `PubSub` takes no timeouts, so docket applies it there, and
    /// the RESP3 connection takes it from its config.
    /// Once subscribed, a connection waits for messages as long as it takes,
    /// and TCP keepalive finds a peer that is gone.
    pub async fn subscribe(&self, topics: Topics) -> RedisResult<Subscription> {
        let opened = within(
            Some(self.settings.connection_timeout),
            self.connect_for_subscription(&topics),
        )
        .await?;
        match opened {
            Opened::PubSub(mut pubsub) => within(
                self.settings.response_timeout,
                topics.subscribe_pubsub(&mut pubsub),
            )
            .await
            .map(|()| Subscription::plain(pubsub)),
            Opened::Resp3(resp3) => Subscription::renewed(resp3, &topics).await,
        }
    }

    /// Opens a connection for a subscription: RESP3 with a credentials
    /// provider, and redis-rs's `PubSub` without one or on the memory engine.
    async fn connect_for_subscription(&self, topics: &Topics) -> RedisResult<Opened> {
        let client = match &self.kind {
            Kind::Standalone(client) => client.clone(),
            Kind::Cluster {
                client,
                pubsub,
                topology,
                ..
            } => topology::slot_owner(client, topology, pubsub, topics.key()).await?,
            Kind::Sentinel(client) => client.lock().await.async_get_client().await?,
            // The memory engine has no HELLO, so it can't speak RESP3, and it
            // ignores credentials, so there are none to renew.
            #[cfg(feature = "memory")]
            Kind::Memory(server) => return server.pubsub().await.map(Opened::PubSub),
        };
        match &self.credentials {
            Some(provider) => Resp3::open(&client, provider, &self.settings)
                .await
                .map(Opened::Resp3),
            None => client.get_async_pubsub().await.map(Opened::PubSub),
        }
    }

    /// The clock of the dockets on this backend.
    pub fn clock(&self) -> crate::clock::Clock {
        match &self.kind {
            #[cfg(feature = "memory")]
            Kind::Memory(server) => server.clock(),
            _ => crate::clock::Clock::default(),
        }
    }

    /// How long a blocking read may block when it would like to block for
    /// `wanted`.
    pub fn block(&self, wanted: Duration) -> Duration {
        self.settings.block(wanted)
    }

    /// Whether this backend is a cluster, whose nodes cannot be trusted to
    /// keep a script loaded for pipelined `EVALSHA`.
    pub fn is_cluster(&self) -> bool {
        matches!(self.kind, Kind::Cluster { .. })
    }
}

/// A connection for a subscription, before it subscribes.
enum Opened {
    PubSub(PubSub),
    Resp3(Resp3),
}

/// Whose commands a connection carries.
#[derive(Clone, Copy)]
enum Purpose {
    Docket,
    Application,
}

/// `future`, or a timeout error once `timeout` passes.
async fn within<T>(
    timeout: Option<Duration>,
    future: impl Future<Output = RedisResult<T>>,
) -> RedisResult<T> {
    let Some(timeout) = timeout else {
        return future.await;
    };
    tokio::time::timeout(timeout, future)
        .await
        .unwrap_or_else(|_| Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into()))
}

/// One connection to a single server or to a cluster.
#[derive(Clone)]
pub(crate) enum Connection {
    Single(MultiplexedConnection),
    Cluster(ClusterConnection),
}

impl ConnectionLike for Connection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        match self {
            Self::Single(connection) => connection.req_packed_command(cmd),
            Self::Cluster(connection) => connection.req_packed_command(cmd),
        }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        match self {
            Self::Single(connection) => connection.req_packed_commands(pipeline, offset, count),
            Self::Cluster(connection) => connection.req_packed_commands(pipeline, offset, count),
        }
    }

    fn get_db(&self) -> i64 {
        match self {
            Self::Single(connection) => connection.get_db(),
            Self::Cluster(connection) => connection.get_db(),
        }
    }
}

/// A connection to the Redis behind a docket, for an application's own
/// keys; see [`Docket::redis`](crate::Docket::redis).  redis-rs's
/// [`AsyncCommands`](redis::AsyncCommands) work on it.
#[derive(Clone)]
pub struct RedisConnection(pub(crate) Connection);

impl ConnectionLike for RedisConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        self.0.req_packed_command(cmd)
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        self.0.req_packed_commands(pipeline, offset, count)
    }

    fn get_db(&self) -> i64 {
        self.0.get_db()
    }
}

/// The connection that a docket shares among its callers.  It opens the
/// connection on first use, and opens a new one after Redis drops it, so a
/// producer survives a Redis restart without help.
pub(crate) struct Shared {
    backend: Arc<Backend>,
    current: Mutex<Option<Connection>>,
}

impl Shared {
    pub fn new(backend: Arc<Backend>) -> Self {
        Self {
            backend,
            current: Mutex::new(None),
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

    async fn connection(&self) -> RedisResult<Connection> {
        let mut current = self.current.lock().await;
        if let Some(connection) = current.as_ref() {
            return Ok(connection.clone());
        }
        let connection = self.backend.connect().await?;
        *current = Some(connection.clone());
        Ok(connection)
    }

    async fn forget(&self) {
        *self.current.lock().await = None;
    }
}

/// A handle on the shared connection.  Each command runs on the connection
/// the docket holds at that moment, so a handle kept across a Redis restart
/// goes on working once Redis is back.
pub(crate) struct Handle {
    shared: Arc<Shared>,
}

impl Handle {
    /// Forgets the shared connection when a command fails because the
    /// connection is gone, so that the next command opens a new one.
    async fn check<T>(&self, result: RedisResult<T>) -> RedisResult<T> {
        // These replies are raw values, so a parse error here comes from the
        // connection, such as one that closed partway through a reply.
        let gone = |error: &redis::RedisError| {
            error.is_connection_dropped()
                || error.is_io_error()
                || error.kind() == redis::ErrorKind::Parse
        };
        if let Err(error) = &result
            && gone(error)
        {
            self.shared.forget().await;
        }
        result
    }
}

impl ConnectionLike for Handle {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        Box::pin(async move {
            let mut connection = self.shared.connection().await?;
            let result = connection.req_packed_command(cmd).await;
            self.check(result).await
        })
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        Box::pin(async move {
            let mut connection = self.shared.connection().await?;
            let result = connection
                .req_packed_commands(pipeline, offset, count)
                .await;
            self.check(result).await
        })
    }

    /// The database of the open connection, or 0 before one opens.
    fn get_db(&self) -> i64 {
        self.shared
            .current
            .try_lock()
            .ok()
            .and_then(|current| current.as_ref().map(ConnectionLike::get_db))
            .unwrap_or(0)
    }
}
