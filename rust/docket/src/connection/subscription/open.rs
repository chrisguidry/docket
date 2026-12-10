//! Opens a subscription on whatever kind of server a backend has.

use std::sync::Arc;

use redis::aio::PubSub;
use redis::{Client, RedisResult};

use super::{Owner, Resp3, Subscription, Topics};
use crate::connection::topology::{Route, Topology};
use crate::connection::{Backend, Kind, within};

/// A connection for a subscription, before it subscribes.
enum Opened {
    PubSub(PubSub),
    Resp3(Resp3),
}

/// An open that has not finished.  Dropping it expires the topology that the
/// open used, whether the open failed or its caller stopped waiting: a
/// caller's own timeout can be shorter than the time a lost node gets.
struct Attempt {
    /// `None` on anything but a cluster, and once the subscription is open.
    topology: Option<Arc<Topology>>,
    /// What the choice of node rests on.
    route: Route,
}

impl Drop for Attempt {
    fn drop(&mut self) {
        if let Some(topology) = &self.topology {
            topology.expire(self.route.reads);
        }
    }
}

impl Backend {
    /// Subscribes to `topics`.  With a credentials provider, the
    /// subscription sends AUTH on its own connection each time the
    /// credentials rotate.
    ///
    /// One connection timeout bounds the whole open: finding the Sentinel
    /// primary or the cluster node, taking the provider's credentials, and
    /// connecting.  The subscribe is bounded by the response timeout when the
    /// docket has one: redis-rs's `PubSub` takes no timeouts, so docket
    /// applies it there, and the RESP3 connection takes it from its config.
    /// Once subscribed, a connection waits for messages as long as it takes,
    /// and TCP keepalive finds a peer that is gone.
    ///
    /// On a cluster, a subscription that doesn't open, or that Redis drops
    /// later, makes the next one read the cluster's topology again.
    pub async fn subscribe(&self, topics: Topics) -> RedisResult<Subscription> {
        let mut attempt = Attempt {
            topology: match &self.kind {
                Kind::Cluster { topology, .. } => Some(Arc::clone(topology)),
                _ => None,
            },
            route: Route::default(),
        };
        // Boxed because it is large, and an application's future that waits
        // for a result holds it.
        let opening = Box::pin(self.open_subscription(&topics, &mut attempt.route));
        let mut subscription = opening.await?;
        let Some(topology) = attempt.topology.take() else {
            return Ok(subscription);
        };
        subscription.owner = attempt.route.owner_id.take().map(|id| Owner {
            topology: Arc::clone(&topology),
            id,
            key: topics.key().to_owned(),
        });
        let reads = attempt.route.reads;
        Ok(subscription.on_end(move || topology.expire(reads)))
    }

    async fn open_subscription(
        &self,
        topics: &Topics,
        route: &mut Route,
    ) -> RedisResult<Subscription> {
        let opened = within(
            Some(self.settings.connection_timeout),
            self.connect_for_subscription(topics, route),
        )
        .await?;
        match opened {
            Opened::PubSub(mut pubsub) => within(
                self.settings.response_timeout,
                topics.subscribe_pubsub(&mut pubsub),
            )
            .await
            .map(|()| Subscription::plain(pubsub)),
            Opened::Resp3(resp3) => Subscription::renewed(resp3, topics).await,
        }
    }

    /// Opens a connection for a subscription.  On a cluster, `route` becomes
    /// what the choice of node rests on.
    async fn connect_for_subscription(
        &self,
        topics: &Topics,
        route: &mut Route,
    ) -> RedisResult<Opened> {
        match &self.kind {
            Kind::Standalone(client) => self.open_at(client).await,
            Kind::Cluster { topology, .. } => {
                *route = topology
                    .route(topics.key(), self.credentials.as_ref())
                    .await;
                self.open_on_route(topology, route).await
            }
            Kind::Sentinel(client) => {
                let client = client.lock().await.async_get_client().await?;
                self.open_at(&client).await
            }
            // The memory engine has no HELLO, so it can't speak RESP3, and it
            // ignores credentials, so there are none to renew.
            #[cfg(feature = "memory")]
            Kind::Memory(server) => server.pubsub().await.map(Opened::PubSub),
        }
    }

    /// Opens a connection for a subscription to the slot's owner, or to the
    /// URL's address when the owner is unknown or doesn't open within its
    /// share of the connection timeout.
    async fn open_on_route(&self, topology: &Topology, route: &Route) -> RedisResult<Opened> {
        if let Some(owner) = &route.owner {
            let opened = within(Some(topology.share()), self.open_at(owner)).await;
            if opened.is_ok() {
                return opened;
            }
            topology.expire(route.reads);
        }
        self.open_at(topology.url()).await
    }

    /// Opens a connection for a subscription to `client`: RESP3 with a
    /// credentials provider, and redis-rs's `PubSub` without one.
    async fn open_at(&self, client: &Client) -> RedisResult<Opened> {
        match &self.credentials {
            Some(provider) => Resp3::open(client, provider, &self.settings)
                .await
                .map(Opened::Resp3),
            None => client.get_async_pubsub().await.map(Opened::PubSub),
        }
    }
}
