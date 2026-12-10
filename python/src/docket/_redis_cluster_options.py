"""The options in a cluster's URL that apply to its pub/sub connections.

redis-py's cluster client reads the whole URL itself.  docket opens the pub/sub
connections, one pool per node, so it has to choose which of the URL's options
those get.
"""

from __future__ import annotations

from typing import Any

from redis.asyncio.connection import Connection, SSLConnection, parse_url

# Options that configure the cluster client.  A connection refuses them.
CLUSTER_CLIENT_OPTIONS = {
    "address_remap",
    "cluster_error_retry_attempts",
    "dynamic_startup_nodes",
    "load_balancing_strategy",
    "metadata_resolver",
    "path",
    "policy_resolver",
    "read_from_replicas",
    "reinitialize_steps",
    "require_full_coverage",
    "ssl",
    "startup_nodes",
    "topology_refresh_min_interval",
}

# Options that a connection accepts and a subscription can't use
DATA_OPTIONS = {
    # Subscribers read bytes, at the protocol that pubsub_protocol() chooses.
    "decode_responses",
    "protocol",
    # Each subscription holds a connection for as long as it is open, so a
    # limit meant for commands would refuse subscriptions.
    "max_connections",
    # A subscription is often idle for longer than any command takes, and
    # redis-py 6 ends an idle one after this long.
    "socket_timeout",
}


def pubsub_options(url: str) -> dict[str, Any]:
    """The options for a pub/sub connection to a node of the cluster at
    ``url``, which is a ``redis://`` or ``rediss://`` URL.  They include the
    URL's credentials, host, and port."""
    options: dict[str, Any] = {**parse_url(url)}
    # The cluster client uses TLS for any value of ``ssl``, and ignores the
    # other TLS options without it.
    tls = options.pop("connection_class", None) is SSLConnection or "ssl" in options
    left_out = CLUSTER_CLIENT_OPTIONS | DATA_OPTIONS
    return {
        "connection_class": SSLConnection if tls else Connection,
        **{
            name: value
            for name, value in options.items()
            if name not in left_out and (tls or not name.startswith("ssl_"))
        },
    }
