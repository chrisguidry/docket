"""Redis Cluster support for ``RedisConnection``.

Three parts of the cluster connection have to follow the cluster's topology
as nodes fail over and leave:

- ``DocketRedisCluster`` routes ``XREAD`` and ``XREADGROUP`` by the stream
  keys after ``STREAMS``.  redis-py's ``RedisCluster`` instead asks one node,
  with ``COMMAND GETKEYS``, which keys those commands name.  When that node
  leaves the cluster, the ``ConnectionError`` from ``COMMAND GETKEYS`` reaches
  the caller before redis-py asks for a topology refresh, so every later
  stream read fails the same way.

- ``DocketRedisCluster`` also keeps the URL's address among the nodes that a
  topology refresh asks.  redis-py replaces that address with the nodes that
  ``CLUSTER SLOTS`` lists, which never include a managed service's discovery
  endpoint, so once those nodes are all replaced it has no node left to ask.

- ``PubSubNodes`` opens pub/sub connections to the primary that owns a
  channel's hash slot, chosen when each subscription or publish starts, and
  refreshes the topology after a pub/sub connection error.  redis-py's cluster
  client has no pub/sub of its own that docket can use.
"""

from __future__ import annotations

import asyncio
import logging
from contextlib import ExitStack, asynccontextmanager
from dataclasses import dataclass
from typing import Any, AsyncGenerator, Callable, Sequence

from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.client import PubSub
from redis.asyncio.cluster import ClusterNode, RedisCluster
from redis.exceptions import ConnectionError, RedisClusterException, TimeoutError

from ._redis_credentials import Rotation, WithoutPubSubReauth

logger: logging.Logger = logging.getLogger(__name__)

# The number of arguments after the command name that come before the
# ``STREAMS`` keyword can appear, as in the commands' key specifications:
# ``XREADGROUP GROUP <group> <consumer>`` takes three, so a group or consumer
# named "STREAMS" is not taken for the keyword.
_STREAMS_SEARCH_START = {"XREAD": 0, "XREADGROUP": 3}


def stream_keys(command: str, args: Sequence[Any]) -> list[Any] | None:
    """The stream keys of an ``XREAD`` or ``XREADGROUP`` command.

    ``args`` are the command's arguments after its name.  Returns None for any
    other command, and for an ``XREAD`` or ``XREADGROUP`` with no ``STREAMS``
    keyword or with an odd number of arguments after it, which the server
    rejects.
    """
    start = _STREAMS_SEARCH_START.get(str(command).upper())
    if start is None:
        return None
    for index in range(start, len(args)):
        argument = args[index]
        if isinstance(argument, bytes):
            argument = argument.decode(errors="replace")
        if isinstance(argument, str) and argument.upper() == "STREAMS":
            rest = args[index + 1 :]
            if not rest or len(rest) % 2:
                return None
            return list(rest[: len(rest) // 2])
    return None


class DocketRedisCluster(RedisCluster):
    """A ``RedisCluster`` that follows the cluster through node replacements.

    It finds the slot of ``XREAD`` and ``XREADGROUP`` from their stream keys,
    without ``COMMAND GETKEYS``, and leaves every other command to redis-py's
    own routing.  Each topology refresh asks the nodes the last one found and
    the address the client was created with, so the client recovers when
    either is gone.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._seeds = dict(self.nodes_manager.startup_nodes)

    async def initialize(self, *args: Any, **kwargs: Any) -> RedisCluster:
        try:
            return await super().initialize(*args, **kwargs)
        finally:
            self._keep_seeds()

    async def refresh_topology(self) -> None:
        """Read the cluster's topology again now, from its startup nodes.

        ``initialize()`` refreshes only after redis-py itself saw an error,
        and pub/sub connections are not redis-py's.
        """
        try:
            await self.nodes_manager.initialize()
        finally:
            self._keep_seeds()

    def _keep_seeds(self) -> None:
        for name, node in self._seeds.items():
            self.nodes_manager.startup_nodes.setdefault(name, node)

    async def _determine_slot(self, command: str, *args: Any) -> int:
        keys = stream_keys(command, args)
        if keys is None:
            return await super()._determine_slot(command, *args)
        slots = {self.keyslot(key) for key in keys}
        if len(slots) != 1:
            raise RedisClusterException(
                f"{command} - all keys must map to the same key slot"
            )
        return slots.pop()


@dataclass
class _NodeClient:
    pool: ConnectionPool
    client: Redis
    # Keeps the pool on the credential rotation while the pool is open
    rotation: ExitStack


class PubSubNodes:  # pragma: no cover - needs a cluster
    """Pub/sub clients for a cluster's primaries, one per node.

    ``client_for`` returns the client for the primary that owns a channel's
    hash slot in the cluster client's current topology.  A Redis Cluster
    forwards every ``PUBLISH`` to every node, so any node would deliver the
    messages.  The owner of the slot is used because docket hash-tags a
    docket's channels and keys alike, so its pub/sub then depends on the same
    shard as its data.
    """

    def __init__(
        self,
        cluster: DocketRedisCluster,
        create_pool: Callable[[str, int], ConnectionPool],
        rotation: Rotation,
    ) -> None:
        self._cluster = cluster
        self._create_pool = create_pool
        self._rotation = rotation
        self._clients: dict[str, _NodeClient] = {}
        self._refresh_lock = asyncio.Lock()
        self._refreshes = 0

    def client_for(self, channel: str | None) -> Redis:
        """The client for the primary that owns ``channel``'s hash slot, or for
        the cluster client's default node when ``channel`` is None or its slot
        has no known owner."""
        node = self._node_for(channel)
        entry = self._clients.get(node.name)
        if entry is None:
            pool = self._create_pool(node.host, int(node.port))
            rotation = ExitStack()
            rotation.enter_context(self._rotation.following_pool(pool))
            client = Redis(connection_pool=pool, event_dispatcher=WithoutPubSubReauth())
            entry = self._clients[node.name] = _NodeClient(pool, client, rotation)
        return entry.client

    def _node_for(self, channel: str | None) -> ClusterNode:
        if channel is not None:
            try:
                node = self._cluster.get_node_from_key(channel)
            except RedisClusterException:
                node = None
            if node is not None:
                return node
        node = self._cluster.get_default_node()
        if node is None:
            raise ConnectionError("The Redis Cluster has no known primary")
        return node

    @asynccontextmanager
    async def pubsub(self, channel: str | None) -> AsyncGenerator[PubSub, None]:
        """A pub/sub connection to the primary that owns ``channel``.

        Only the PubSub object closes here; its node's client and pool stay
        open for the next one.  A connection error that leaves this context
        refreshes the topology, so the next connection goes to the slot's
        current primary instead of a node that left the cluster.
        """
        pubsub = self.client_for(channel).pubsub()
        try:
            yield pubsub
        except (ConnectionError, TimeoutError):
            await self.refresh()
            raise
        finally:
            try:
                await pubsub.aclose()
            except Exception:
                logger.warning("Failed to close cluster pubsub", exc_info=True)

    async def refresh(self) -> None:
        """Read the cluster's topology again and close the clients of nodes
        that left it.

        Callers that fail together refresh once: a caller that waited for
        another caller's refresh returns when that one succeeds.  A refresh
        that fails is logged, and the caller's own error is the one to report.
        """
        refreshes = self._refreshes
        async with self._refresh_lock:
            if self._refreshes != refreshes:
                return
            try:
                await self._cluster.refresh_topology()
            except Exception:
                logger.debug("Could not refresh the cluster topology", exc_info=True)
                return
            self._refreshes += 1
            current = {node.name for node in self._cluster.get_nodes()}
            for name in [name for name in self._clients if name not in current]:
                await self._close(self._clients.pop(name))

    async def aclose(self) -> None:
        while self._clients:
            _, entry = self._clients.popitem()
            await self._close(entry)

    async def _close(self, entry: _NodeClient) -> None:
        from ._redis import close_resource

        await close_resource(entry.client, "node client")
        entry.rotation.close()
        await close_resource(entry.pool, "node pool")
