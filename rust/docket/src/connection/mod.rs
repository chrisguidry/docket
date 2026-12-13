//! Connections to the Redis behind a docket, whatever kind of server it is.

mod clients;
mod credentials;
mod repeated_arguments;
mod settings;
mod shared;
#[cfg(test)]
pub(crate) mod slots;
mod subscription;
#[cfg(test)]
mod tests;
mod topology;
mod url;

use std::sync::Arc;
use std::time::Duration;

use futures::TryFutureExt;
use redis::aio::{ConnectionLike, MultiplexedConnection};
use redis::cluster::ClusterClient;
use redis::cluster_async::ClusterConnection;
use redis::cluster_routing::{RoutingInfo, SingleNodeRoutingInfo};
use redis::sentinel::SentinelClient;
use redis::{AsyncConnectionConfig, Client, Cmd, Pipeline, RedisFuture, RedisResult, Value};
use tokio::sync::Mutex;
use tokio_util::sync::DropGuard;

use crate::error::Result;
use clients::{client, cluster_client};
pub(crate) use credentials::Provider;
use credentials::{Checked, Server};
pub(crate) use repeated_arguments::without_repeated_arguments;
pub(crate) use settings::{Keepalive, Settings};
pub(crate) use shared::{Handle, Shared};
pub(crate) use subscription::{Subscription, Topics, Unneeded};
use topology::Topology;
pub(crate) use topology::with_slots;
use url::Target;
pub(crate) use url::redact;

/// The steps that redis-rs takes one after another to open a cluster
/// connection: the handshakes with the nodes it starts from, a PING to each,
/// `CLUSTER SLOTS` to one of them, the handshakes with the nodes that the
/// reply names, and a PING to each.  Within a step it waits for the nodes
/// together.
const CLUSTER_CONNECT_STEPS: u32 = 5;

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
    Standalone(Box<Client>),
    Cluster {
        client: Box<ClusterClient>,
        /// The same cluster with no response timeout, for an application's
        /// own commands.
        application: Box<ClusterClient>,
        /// Finds the node that a subscription opens on.  Shared with the
        /// checks of new credentials, which authenticate against a node it
        /// found.
        topology: Arc<Topology>,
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
        let target = url::parse(url)?;
        let sentinel_credentials =
            matches!(&target, Target::Sentinel(s) if s.username.is_some() || s.password.is_some());
        let (kind, checked) = match target {
            Target::Standalone(url, ca) => client(&url, ca.as_deref(), &settings).map(|client| {
                let checked = checking(Server::Direct(Box::new(client.clone())));
                (Kind::Standalone(Box::new(client)), checked)
            }),
            Target::Cluster(node) => client(&node, None, &settings).and_then(|url| {
                let topology = Arc::new(Topology::new(url, settings.connection_timeout));
                let checked = checking(Server::Cluster(Arc::clone(&topology)));
                let cluster = |response_timeout| {
                    cluster_client(
                        [node.as_str()],
                        &settings,
                        response_timeout,
                        checked.as_ref(),
                    )
                    .map(Box::new)
                };
                cluster(settings.response_timeout).and_then(|client| {
                    cluster(None).map(|application| {
                        let kind = Kind::Cluster {
                            client,
                            application,
                            topology,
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
            Kind::Standalone(client) => credentials::has_credentials(client),
            Kind::Cluster { topology, .. } => credentials::has_credentials(topology.url()),
            Kind::Sentinel(_) => sentinel_credentials,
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

    /// A CLUSTERDOWN reply can come from an isolated primary. Try its
    /// peers before trusting the address in the URL again.
    pub async fn connect_after(&self, cluster_down: bool) -> RedisResult<Connection> {
        if cluster_down {
            self.connect_for(Purpose::Recover).await
        } else {
            self.connect().await
        }
    }

    /// Opens a new connection for an application's own commands.  It has
    /// no response timeout whatever the docket's is, as pydocket's
    /// `docket.redis()` has none, so an application's blocking command waits
    /// as long as it asks to.
    pub async fn connect_for_application(&self) -> RedisResult<Connection> {
        self.connect_for(Purpose::Application).await
    }

    async fn connect_for(&self, purpose: Purpose) -> RedisResult<Connection> {
        self.open_for(purpose)
            .await
            .map_err(without_repeated_arguments)
    }

    async fn open_for(&self, purpose: Purpose) -> RedisResult<Connection> {
        let response_timeout = match purpose {
            Purpose::Docket | Purpose::Recover => self.settings.response_timeout,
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
                topology,
            } => {
                let client = match purpose {
                    Purpose::Docket | Purpose::Recover => client,
                    Purpose::Application => application,
                };
                // Boxed because it is large, and the future of every command
                // holds it.
                Box::pin(self.connect_to_cluster(
                    client,
                    topology,
                    response_timeout,
                    matches!(purpose, Purpose::Recover),
                ))
                .await
                .map(Connection::Cluster)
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

    /// Opens a cluster connection from the URL's address, or from the nodes
    /// that the topology remembers when the URL's node has left the cluster.
    async fn connect_to_cluster(
        &self,
        client: &ClusterClient,
        topology: &Topology,
        response_timeout: Option<Duration>,
        cluster_down: bool,
    ) -> RedisResult<ClusterConnection> {
        let credentials = self.credentials.as_ref();
        // redis-rs waits for every seed to answer. Ask peers in parallel
        // ourselves, then give it just the primary they name. A remembered
        // node can leave the cluster and accept connections without replying.
        let from_peers = async |skip_owner| {
            let owner = topology.owner_from_peers(credentials, skip_owner).await?;
            cluster_client(
                [owner.get_connection_info().clone()],
                &self.settings,
                response_timeout,
                credentials,
            )
            .ok()
        };
        if cluster_down && let Some(recovering) = from_peers(true).await {
            return self.connect_to_nodes(&recovering, response_timeout).await;
        }
        let error = match self.connect_to_nodes(client, response_timeout).await {
            Ok(connection) => return Ok(connection),
            Err(error) => error,
        };
        match from_peers(false).await {
            Some(fallback) => self.connect_to_nodes(&fallback, response_timeout).await,
            None => Err(error),
        }
    }

    /// Opens a cluster connection that has a node to send commands to.  A
    /// node that was removed from its cluster and still runs names no nodes,
    /// and redis-rs opens a connection to none of them without an error.
    ///
    /// redis-rs applies the connection timeout to each handshake, and only
    /// the response timeout to its PINGs and `CLUSTER SLOTS`.  Without a
    /// response timeout, a node that goes silent after its handshake would
    /// hold up the connect forever, so a limit ends it.  The limit allows
    /// every step its own connection timeout, because a connect can wait out
    /// several and still succeed: a frozen node that is both a remembered
    /// node and in the `CLUSTER SLOTS` reply takes two.
    async fn connect_to_nodes(
        &self,
        client: &ClusterClient,
        response_timeout: Option<Duration>,
    ) -> RedisResult<ClusterConnection> {
        let timeout = self.settings.connection_timeout;
        let limit = timeout.saturating_mul(CLUSTER_CONNECT_STEPS);
        let limit = response_timeout.is_none().then_some(limit);
        let mut connection = within(limit, client.get_async_connection()).await?;
        let any = RoutingInfo::SingleNode(SingleNodeRoutingInfo::Random);
        let ping = connection.route_command(redis::cmd("PING"), any);
        // Any other error means that redis-rs picked a node.  One that is
        // loading its data, or whose ACL refuses PING, says nothing about the
        // rest of them.
        match within(Some(timeout), ping).await {
            Err(error) if error.kind() == redis::ErrorKind::ClusterConnectionNotFound => Err(error),
            _ => Ok(connection),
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

/// Whose commands a connection carries.
#[derive(Clone, Copy)]
enum Purpose {
    Docket,
    Recover,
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

/// A cluster connection opens connections to nodes as commands need them, so
/// an error from the handshake can come back from any command.
impl ConnectionLike for RedisConnection {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, Value> {
        let sent = self.0.req_packed_command(cmd);
        Box::pin(sent.map_err(without_repeated_arguments))
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<Value>> {
        let sent = self.0.req_packed_commands(pipeline, offset, count);
        Box::pin(sent.map_err(without_repeated_arguments))
    }

    fn get_db(&self) -> i64 {
        self.0.get_db()
    }
}
