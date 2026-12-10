"""Redis Cluster support for ``RedisConnection``.

A Redis Cluster's nodes fail over, leave, and get replaced while docket runs,
and these classes keep the cluster connection working through that:

- ``DocketRedisCluster`` is redis-py's ``RedisCluster`` with its own list of
  nodes to ask for the topology, its own routing of stream reads, and outages
  reported as a ``RedisError``.

- ``PubSubNodes`` has the pub/sub clients, one per node, because redis-py's
  cluster client has no pub/sub of its own that docket can use.

- ``ClusterSubscription`` opens a subscription on the primary that owns the
  channel's hash slot, and finds another node when that one fails.
"""

from __future__ import annotations

import asyncio
import builtins
import logging
from contextlib import AbstractAsyncContextManager, ExitStack, asynccontextmanager
from dataclasses import dataclass
from types import TracebackType
from typing import Any, AsyncGenerator, Callable, Iterable, Sequence

from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.client import PubSub
from redis.asyncio.cluster import ClusterNode, ClusterPipeline, RedisCluster
from redis.exceptions import (
    ConnectionError,
    RedisClusterException,
    RedisError,
    SlotNotCoveredError,
    TimeoutError,
)
from redis.utils import str_if_bytes

from ._redis import CONNECT_TIMEOUT, PubSubClient, close_resource
from ._redis_cluster_nodes import REPLACES_NODES, keeping_nodes
from ._redis_credentials import Rotation, WithoutPubSubReauth
from ._subscription import Subscription, ping

logger: logging.Logger = logging.getLogger(__name__)

# The least time, in seconds, that a topology read allows one node
MINIMUM_NODE_TIMEOUT = 1.0

# A subscription gives the slot's owner one of this many shares of
# CONNECT_TIMEOUT, so that an owner that never answers leaves time to read the
# topology and to try another node.
SHARES = 3

# How long, in seconds, a finished topology read counts for other subscriptions
# that the same event broke
RECENT_READ = 1.0

# The hosts in a CLUSTER SLOTS reply that mean the host that sent it
ANSWERING_HOST = {None, "", "0.0.0.0", "::"}

# The host of a node whose address the node that replied doesn't know
UNKNOWN_HOST = "?"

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


class ClusterUnavailableError(ConnectionError, RedisClusterException):
    """The cluster could not be reached, or has no complete topology.

    redis-py raises ``RedisClusterException`` for this, which is not a
    ``RedisError``.  This is both, so a caller that waits out a ``RedisError``
    on any other Redis also waits out a cluster's outage.
    """


def as_outage(error: RedisClusterException) -> Exception:
    """A ``ClusterUnavailableError`` if the cluster caused ``error``.  An error
    that the command itself caused, such as keys in different slots, is
    returned as it is."""
    if isinstance(error, SlotNotCoveredError) or (
        not isinstance(error, RedisError) and isinstance(error.__cause__, RedisError)
    ):
        outage = ClusterUnavailableError(str(error))
        outage.__cause__ = error
        return outage
    return error


class DocketClusterPipeline(ClusterPipeline):  # pragma: no cover - needs a cluster
    """A ``ClusterPipeline`` that reports an outage as a ``RedisError``."""

    async def execute(self, *args: Any, **kwargs: Any) -> list[Any]:
        try:
            return await super().execute(*args, **kwargs)
        except RedisClusterException as error:
            raise as_outage(error)


class TopologyNode(ClusterNode):  # pragma: no cover - needs a cluster
    """A node to ask for the topology.

    It puts its own host in place of each host that means "the one you asked".
    No redis-py version does that for a wildcard address, and older ones don't
    for every null or empty host.

    It closes its connection after each read.  Nothing else would: redis-py
    can read the topology again later from the same nodes, and a credential
    rotation doesn't reach them.
    """

    async def execute_command(self, *args: Any, **kwargs: Any) -> Any:
        try:
            reply = await super().execute_command(*args, **kwargs)
        finally:
            await self.disconnect()
        for _first, _last, *nodes in reply:
            for node in nodes:
                if str_if_bytes(node[0]) in ANSWERING_HOST:
                    node[0] = self.host
        return reply


class DocketRedisCluster(RedisCluster):
    """A ``RedisCluster`` that follows the cluster through node replacements.

    - Each topology read can ask every node the client knows and the address it
      was created with.  redis-py asks only the nodes that ``CLUSTER SLOTS``
      listed, which never include a managed service's discovery endpoint, and
      redis-py 7 and earlier drop a node from those after any error on it.

    - It finds the slot of ``XREAD`` and ``XREADGROUP`` from their stream keys.
      redis-py asks one node, with ``COMMAND GETKEYS``, and when that node
      leaves the cluster every later stream read fails.

    - An outage raises ``ClusterUnavailableError``.  The exception is
      ``initialize()`` before the first connection, which raises redis-py's own
      error, because a wrong URL or a wrong password has to reach whoever
      configured it.
    """

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        # Otherwise redis-py replaces startup_nodes after each topology read.
        super().__init__(*args, **{**kwargs, "dynamic_startup_nodes": False})
        if REPLACES_NODES:  # pragma: no cover - needs redis-py 7.1
            self.nodes_manager = keeping_nodes(self.nodes_manager)
        [self.url_node] = self.nodes_manager.startup_nodes.values()
        self._has_connected = False
        self._reading = asyncio.Lock()

    async def initialize(self, *args: Any, **kwargs: Any) -> RedisCluster:
        async with self._reading, self._asking_every_known_node():
            return await super().initialize(*args, **kwargs)

    async def _refresh_topology(
        self, *args: Any, **kwargs: Any
    ) -> None:  # pragma: no cover - needs a cluster and redis-py 8.2
        # When a node answers CLUSTERDOWN, redis-py 8.2 calls this from the
        # command itself and not through initialize().
        try:
            await super()._refresh_topology(*args, **kwargs)
        except RedisClusterException as error:
            if not self._has_connected:
                raise
            raise ClusterUnavailableError(str(error)) from error

    async def refresh_topology(self) -> None:
        """Read the cluster's topology again now, or wait for a read that is
        already running.  ``initialize()`` reads it only after redis-py itself
        saw an error, and pub/sub connections are not redis-py's."""
        # Each successful read replaces slots_cache.
        topology = self.nodes_manager.slots_cache
        async with self._reading:
            if self.nodes_manager.slots_cache is topology:  # pragma: no branch
                async with self._asking_every_known_node():
                    await self.nodes_manager.initialize()

    @asynccontextmanager
    async def _asking_every_known_node(self) -> AsyncGenerator[None, None]:
        """Set the nodes that redis-py asks for the topology, in turn.

        The nodes share ``CONNECT_TIMEOUT``, so one that never answers leaves
        time for the rest.  Their connections are used only for this: the
        client's other connections wait without a limit, because they block on
        streams.
        """
        manager = self.nodes_manager
        known = {**manager.nodes_cache, self.url_node.name: self.url_node}
        limit = max(CONNECT_TIMEOUT / len(known), MINIMUM_NODE_TIMEOUT)
        options: dict[str, Any] = {
            **manager.connection_kwargs,
            "socket_timeout": limit,
            "socket_connect_timeout": limit,
        }
        manager.startup_nodes = {
            name: TopologyNode(node.host, node.port, **options)
            for name, node in known.items()
        }
        try:
            # redis-py also sends COMMAND to the default node after it reads the
            # topology, with no limit of its own.
            async with asyncio.timeout(
                len(known) * 2 * limit + CONNECT_TIMEOUT
                if self._has_connected
                else None
            ):
                yield
        except (RedisClusterException, builtins.TimeoutError) as error:
            if not self._has_connected:
                raise
            raise ClusterUnavailableError(  # pragma: no cover - needs a cluster
                f"Could not read the Redis Cluster's topology: {error}"
            ) from error
        else:  # pragma: no cover - needs a cluster
            self._has_connected = True

    async def execute_command(self, *args: Any, **kwargs: Any) -> Any:
        try:
            return await super().execute_command(*args, **kwargs)
        except RedisClusterException as error:
            raise as_outage(error)

    def pipeline(
        self, transaction: Any | None = None, shard_hint: Any | None = None
    ) -> ClusterPipeline:  # pragma: no cover - needs a cluster
        return DocketClusterPipeline(self, transaction)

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
    """Pub/sub clients for a cluster's nodes, one per node.

    ``client_for`` returns the client for the primary that owns a channel's
    hash slot in the cluster client's current topology.  A Redis Cluster
    relays every ``PUBLISH`` to every node, so any node would deliver the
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
        # Clients of nodes that left the topology, until they are closed
        self._departed: list[_NodeClient] = []
        self._closed = False
        self._refreshing: asyncio.Task[None] | None = None
        # How many refreshes have finished, whether they succeeded or failed
        self.refreshes = 0
        self._refreshed_at = 0.0
        # The topology that the last refresh failed to replace, if it failed
        self._outdated: dict[int, list[ClusterNode]] | None = None

    @property
    def outdated(self) -> bool:
        """Whether the last refresh failed, so that the owners in the topology
        may be gone."""
        return self._cluster.nodes_manager.slots_cache is self._outdated

    def owner(self, channel: str | None) -> ClusterNode | None:
        """The primary that owns ``channel``'s hash slot, or None when its
        address isn't known or the topology is outdated."""
        if channel is None or self.outdated:
            return None
        try:
            node = self._cluster.get_node_from_key(channel)
        except SlotNotCoveredError:
            return None
        return None if node is None or node.host == UNKNOWN_HOST else node

    def client_for(self, channel: str | None) -> Redis:
        """The client for the primary that owns ``channel``'s hash slot, or for
        the URL's address when ``channel`` is None or its owner isn't known."""
        if self._closed:
            # A subscription that was waiting for a topology read gets here
            # after aclose(), and nothing would close a client made for it.
            raise ConnectionError("The Redis connection is closed")
        node = self.owner(channel) or self._cluster.url_node
        entry = self._clients.get(node.name)
        if entry is None:
            pool = self._create_pool(node.host, int(node.port))
            rotation = ExitStack()
            rotation.enter_context(self._rotation.following_pool(pool))
            client = Redis(connection_pool=pool, event_dispatcher=WithoutPubSubReauth())
            entry = self._clients[node.name] = _NodeClient(pool, client, rotation)
        return entry.client

    @asynccontextmanager
    async def pubsub(self, channel: str | None) -> AsyncGenerator[PubSub, None]:
        """A pub/sub connection to the node that ``client_for`` chooses.  Only
        the PubSub object closes here; its node's client and pool stay open for
        the next one."""
        pubsub = self.client_for(channel).pubsub()
        try:
            yield pubsub
        finally:
            await close_resource(pubsub, "cluster pubsub")

    async def refresh(self, since: int) -> None:
        """Read the cluster's topology again and close the clients of nodes
        that left it, as ``start_refresh`` does, and wait up to
        ``CONNECT_TIMEOUT`` for that to finish.

        A failure is logged and not raised, because the caller has an error of
        its own to report.
        """
        self.start_refresh(since)
        if self._refreshing is not None:
            await asyncio.wait([self._refreshing], timeout=CONNECT_TIMEOUT)

    def start_refresh(self, since: int) -> None:
        """Start a refresh in a task of its own, so that a caller that gives up
        doesn't end a read that others wait for.

        ``since`` is the count of ``refreshes`` when the caller chose the node
        that failed.  Callers that fail together share one read, whether it
        succeeds or fails: a read that is running, or that finished after
        ``since`` and just now, was for another caller that the same event
        broke.  An older one is not shared, because a subscription can outlive
        many reads.
        """
        if self._closed or (self._refreshing and not self._refreshing.done()):
            return
        elapsed = asyncio.get_running_loop().time() - self._refreshed_at
        if self.refreshes != since and elapsed < RECENT_READ:
            return
        self._refreshing = asyncio.create_task(
            self._refresh(), name="docket cluster topology refresh"
        )

    async def _refresh(self) -> None:
        topology = self._cluster.nodes_manager.slots_cache
        try:
            await self._cluster.refresh_topology()
        except Exception:
            logger.debug("Could not refresh the cluster topology", exc_info=True)
            self._outdated = topology
            return
        finally:
            self.refreshes += 1
            self._refreshed_at = asyncio.get_running_loop().time()
        # A subscription can be open at the URL's address, which the topology
        # may not list.
        current = {node.name for node in self._cluster.get_nodes()}
        current.add(self._cluster.url_node.name)
        self._departed += [
            self._clients.pop(name) for name in self._clients.keys() - current
        ]
        await self._close_departed()

    async def aclose(self) -> None:
        self._closed = True
        if self._refreshing is not None:
            self._refreshing.cancel()
            await asyncio.wait([self._refreshing])
        self._departed += self._clients.values()
        self._clients.clear()
        await self._close_departed()

    async def _close_departed(self) -> None:
        # Each one stays in the list until it is closed, so that aclose()
        # finishes what a cancelled refresh started.
        while self._departed:
            await self._close(self._departed[-1])
            self._departed.pop()

    async def _close(self, entry: _NodeClient) -> None:
        await close_resource(entry.client, "node client")
        entry.rotation.close()
        await close_resource(entry.pool, "node pool")


class ClusterSubscription(Subscription):  # pragma: no cover - needs a cluster
    """A ``Subscription`` that finds another node when its node fails.

    It tries the primary that owns the first channel's hash slot, or the URL's
    address if the topology gives that primary no address.  When that node
    fails to confirm the subscription in its share of the time, or the topology
    is outdated, it reads the topology again, tries the owner if that is now
    another node, and then tries the URL's address.

    A connection error that ends an open subscription also reads the topology
    again, so the reader's next subscription goes to the slot's current owner.
    """

    def __init__(
        self,
        nodes: PubSubNodes,
        open_pubsub: Callable[[str | None], AbstractAsyncContextManager[PubSubClient]],
        *,
        channels: Iterable[str] = (),
        patterns: Iterable[str] = (),
    ) -> None:
        channels, patterns = list(channels), list(patterns)
        self._channel = next(iter(channels + patterns), None)
        self._nodes = nodes
        self._open_pubsub = open_pubsub
        super().__init__(
            open_pubsub(self._channel), ping, channels=channels, patterns=patterns
        )

    async def __aenter__(self) -> Subscription:
        owner = self._nodes.owner(self._channel)
        self._since = self._nodes.refreshes
        if not self._nodes.outdated and await self._opens_in_its_share():
            return self
        await self._nodes.refresh(self._since)
        new_owner = self._nodes.owner(self._channel)
        self._since = self._nodes.refreshes
        if new_owner not in (None, owner) and await self._opens_in_its_share():
            return self
        return await self._open(None, within=CONNECT_TIMEOUT)

    async def _opens_in_its_share(self) -> bool:
        try:
            await self._open(self._channel, within=CONNECT_TIMEOUT / SHARES)
        except (ConnectionError, TimeoutError):
            logger.debug("Could not subscribe on a cluster node", exc_info=True)
            return False
        except asyncio.CancelledError:
            # A caller with a time limit shorter than this share would
            # otherwise find the same node on each try.
            self._nodes.start_refresh(self._since)
            raise
        return True

    async def _open(self, channel: str | None, within: float) -> Subscription:
        self._opening = self._open_pubsub(channel)
        try:
            async with asyncio.timeout(within):
                return await super().__aenter__()
        except builtins.TimeoutError as error:
            raise TimeoutError(
                f"The Redis Cluster node did not confirm the subscription within "
                f"{within:.1f} seconds"
            ) from error

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        await super().__aexit__(exc_type, exc_value, traceback)
        if isinstance(exc_value, (ConnectionError, TimeoutError)):
            await self._nodes.refresh(self._since)
