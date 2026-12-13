"""Redis Cluster support for ``RedisConnection``.

A Redis Cluster's nodes fail over, leave, and get replaced while docket runs,
and these classes keep the cluster connection working through that:

- ``DocketRedisCluster`` is redis-py's ``RedisCluster`` with its own list of
  nodes to ask for the topology, its own routing of stream reads, and outages
  reported as a ``RedisError``.  It also has the topology that pub/sub uses,
  which is read apart from its own (see ``_redis_cluster_topology``).

- ``PubSubNodes`` has the pub/sub clients, one per node, because redis-py's
  cluster client has no pub/sub of its own that docket can use.

- ``ClusterSubscription`` opens a subscription on the primary that owns the
  channel's hash slot, and finds another node when that one fails.
"""

from __future__ import annotations

import asyncio
import builtins
import logging
from collections.abc import (
    AsyncGenerator,
    AsyncIterator,
    Callable,
    Iterable,
    Sequence,
)
from contextlib import AbstractAsyncContextManager, ExitStack, asynccontextmanager
from dataclasses import dataclass
from types import TracebackType
from typing import Any

from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.client import PubSub
from redis.asyncio.cluster import ClusterNode, ClusterPipeline, RedisCluster
from redis.cluster import REDIS_CLUSTER_HASH_SLOTS
from redis.exceptions import (
    ConnectionError,
    RedisClusterException,
    RedisError,
    SlotNotCoveredError,
    TimeoutError,
)

from ._redis import (
    CONNECT_TIMEOUT,
    PubSubClient,
    close_resource,
    without_repeated_arguments,
)
from ._redis_cluster_failover import Command, blocking_time, checking_owner, on_owner
from ._redis_cluster_topology import (
    Slots,
    TopologyNode,
    nodes_in,
    primaries_in,
    read_slots,
    watch_moves,
)
from ._redis_connection import docket_connection
from ._redis_credentials import Rotation, WithoutPubSubReauth
from ._subscription import PUBLISHED, Message, Subscription, ping

logger: logging.Logger = logging.getLogger(__name__)

# The least time, in seconds, that a topology read allows one node
MINIMUM_NODE_TIMEOUT = 1.0

# The first connection may take this many times CONNECT_TIMEOUT.  It waits for
# several replies in turn, and a slow cluster that gives them all has to
# connect.  docket-rs allows the same time to open a cluster connection.
FIRST_CONNECTION_TIMEOUTS = 5

# A subscription gives the slot's owner one of this many shares of
# CONNECT_TIMEOUT, so that an owner that never answers leaves time to read the
# topology and to try another node.
SHARES = 3

# How long, in seconds, a finished topology read counts for other subscriptions
# that the same event broke
RECENT_READ = 1.0

# How long, in seconds, a subscription that moved to another node goes on
# reading from the old one.  A cluster relays each PUBLISH to every node over
# the cluster bus, so a message published just before the new subscription is
# confirmed can still reach the old node after the confirmation arrives, and
# only the old connection receives it.
OVERLAP = 0.1

# The host of a node whose address the node that replied doesn't know
UNKNOWN_HOST = "?"

# How long, in seconds, each read in ``ClusterSubscription.listen()`` waits, so
# that the subscription checks the slot's owner between reads
LISTEN_READ_TIMEOUT = 1.0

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


class DocketRedisCluster(RedisCluster):
    """A ``RedisCluster`` that follows the cluster through node replacements.

    - Each topology read can ask every node that the client or its pub/sub
      knows, and the address it was created with.  redis-py asks only the nodes
      that ``CLUSTER SLOTS`` listed, which never include a managed service's
      discovery endpoint, and redis-py 7 and earlier drop a node from those
      after any error on it.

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
        [self.url_node] = self.nodes_manager.startup_nodes.values()
        # The client and its nodes manager share these options, and each node
        # it finds later takes its connection class from them.
        connection_class = docket_connection(self.connection_kwargs["connection_class"])
        self.url_node.connection_class = connection_class
        # A topology probe can run in the context of an overdue command.
        # Only data connections should start probes of their own.
        self.connection_kwargs["connection_class"] = checking_owner(connection_class)
        self._has_connected = False
        self._reading = asyncio.Lock()
        self._own_slots = self._pubsub_slots = self.nodes_manager.slots_cache
        # Who owned each slot in _own_slots when pub/sub last took a topology
        self._own_primaries = primaries_in(self._own_slots)
        # The newest topology that isn't from a partial reply to pub/sub
        self._complete_slots = self._own_slots
        # One set for each read_pubsub_topology in flight, of the slots that
        # the client has found moved since that read started
        self._moved_during_reads: list[set[int]] = []
        watch_moves(self.nodes_manager, self.slot_moved)

    async def initialize(self, *args: Any, **kwargs: Any) -> RedisCluster:
        async with self._reading, self._asking_every_known_node():
            try:
                return await super().initialize(*args, **kwargs)
            except RedisClusterException:
                # Before redis-py 7.2 a concurrent command can remove the
                # only startup node while initialize waits for the client
                # lock. Restore the seeds and retry just the topology read.
                if (
                    self._has_connected and not self.nodes_manager.startup_nodes
                ):  # pragma: no cover - redis-py before 7.2
                    self._ask_every_known_node()
                    return await super().initialize(*args, **kwargs)
                raise

    async def _refresh_topology(
        self, *args: Any, **kwargs: Any
    ) -> None:  # pragma: no cover - needs a cluster and redis-py 8.2
        # When a node answers CLUSTERDOWN, redis-py 8.2 calls this from the
        # command itself and not through initialize().  The command then holds
        # a lock that initialize() waits for while it holds _reading, so this
        # must not wait for _reading.
        self._ask_every_known_node()
        try:
            await super()._refresh_topology(*args, **kwargs)
        except RedisClusterException as error:
            if not self._has_connected:
                raise
            raise ClusterUnavailableError(str(error)) from error

    @property
    def pubsub_slots(self) -> Slots:
        """The topology that pub/sub uses: the newer of the client's own and
        the last one that ``read_pubsub_topology`` found."""
        self._take_own_topology()
        return self._pubsub_slots

    def _take_own_topology(self) -> None:
        """Use the client's own topology if the client has read it since."""
        # Each time the client reads its own topology, it replaces slots_cache.
        if self._own_slots is not self.nodes_manager.slots_cache:
            self._own_slots = self._pubsub_slots = self.nodes_manager.slots_cache
            self._own_primaries = primaries_in(self._own_slots)
            self._complete_slots = self._own_slots

    def pubsub_primary(self, slot: int) -> ClusterNode | None:
        """The primary that owns hash ``slot``, as whichever learned about the
        slot last names it: the client or ``read_pubsub_topology``."""
        # redis-py gives a range of slots one shared list of nodes, and a MOVED
        # reply that promotes a replica reorders that list, so a move that a
        # command found for one slot can reach this one without a call to
        # slot_moved for it.
        self._take_own_slot(slot)
        nodes = self._pubsub_slots.get(slot)
        return nodes[0] if nodes else None

    def slot_moved(self, slot: int) -> None:
        """Take the client's primary for ``slot`` after a command found that
        the slot moved.  A command changes that slot in slots_cache and doesn't
        replace the rest, so ``watch_moves`` calls this after each such change.
        Checking only when pub/sub needs the slot would miss a slot that moved
        away and back between two checks."""
        for moved in self._moved_during_reads:
            moved.add(slot)
        self._take_own_slot(slot)

    def _take_own_slot(self, slot: int) -> None:
        """Take the client's primary for ``slot`` if it changed since pub/sub
        last looked."""
        self._take_own_topology()
        own = self._own_slots.get(slot)
        if own and own[0].name != self._own_primaries.get(slot):
            self._own_primaries[slot] = own[0].name
            self._pubsub_slots = {**self._pubsub_slots, slot: [*own]}

    async def read_pubsub_topology(self, channel: str) -> None:
        """Read the topology again for pub/sub, from a reply that names the
        primary that owns ``channel``'s hash slot.  The client's own topology
        and connections stay as they are."""
        limit = max(CONNECT_TIMEOUT / SHARES, MINIMUM_NODE_TIMEOUT)
        known = {**self._known_nodes(), **nodes_in(self.pubsub_slots)}
        nodes = self._to_ask(known, limit).values()
        # A slot that the client finds moved during the read may have moved
        # after the reply was taken, so the client's primary wins for it.
        moved: set[int] = set()
        self._moved_during_reads.append(moved)
        try:
            reply = await read_slots(
                nodes,
                self.keyslot(channel),
                within=CONNECT_TIMEOUT,
                listed=nodes_in(self._complete_slots),
            )
        finally:
            self._moved_during_reads.remove(moved)
        self._take_own_topology()
        own = self._own_slots
        slots = {**reply, **{slot: [*own[slot]] for slot in moved & own.keys()}}
        self._pubsub_slots, self._own_primaries = slots, primaries_in(own)
        if len(reply) == REDIS_CLUSTER_HASH_SLOTS:  # pragma: no cover - needs a cluster
            self._complete_slots = slots

    def _known_nodes(self) -> dict[str, ClusterNode]:
        """The nodes in the newest complete topology, then the URL's address,
        then the nodes that only the client itself knows.

        A node that only a partial reply named may be cut off from the cluster.
        redis-py merges the replies that it gets until they cover every slot,
        and fails if two of them disagree.
        """
        self._take_own_topology()
        return {
            **nodes_in(self._complete_slots),
            self.url_node.name: self.url_node,
            **self.nodes_manager.nodes_cache,
        }

    def _to_ask(
        self,
        known: dict[str, ClusterNode],
        limit: float,
        *,
        require_complete: bool = False,
    ) -> dict[str, TopologyNode]:
        """The ``known`` nodes, with connections that are used only to read the
        topology and that wait ``limit`` seconds.  The client's other
        connections wait without a limit, because they block on streams."""
        options = {
            **self.nodes_manager.connection_kwargs,
            "connection_class": self.url_node.connection_class,
        }
        return {
            name: TopologyNode(
                node.host,
                node.port,
                limit=limit,
                require_complete=require_complete,
                **options,
            )
            for name, node in known.items()
        }

    def _ask_every_known_node(self) -> float:
        """Set the nodes that redis-py asks for the topology, in turn, and
        return how many seconds to allow for them all.  They share
        ``CONNECT_TIMEOUT``, so one that never answers leaves time for the
        rest."""
        known = self._known_nodes()
        limit = max(CONNECT_TIMEOUT / len(known), MINIMUM_NODE_TIMEOUT)
        seeds = self._to_ask(
            known, limit, require_complete=self.nodes_manager.require_full_coverage
        )
        self.nodes_manager.startup_nodes = {**seeds}
        return len(known) * 2 * limit

    @asynccontextmanager
    async def _asking_every_known_node(self) -> AsyncGenerator[None, None]:
        """Have redis-py's ``initialize()`` ask every known node, and limit the
        time that it takes."""
        reading = self._ask_every_known_node()
        # redis-py also sends COMMAND to the default node after it reads the
        # topology, with no limit of its own.
        within = (
            reading + CONNECT_TIMEOUT
            if self._has_connected
            else FIRST_CONNECTION_TIMEOUTS * CONNECT_TIMEOUT
        )
        try:
            async with asyncio.timeout(within):
                yield
        except builtins.TimeoutError as error:
            unavailable = (
                ClusterUnavailableError
                if self._has_connected
                else RedisClusterException
            )
            raise unavailable(
                f"The Redis Cluster did not answer within {within:.1f} seconds"
            ) from error
        except RedisClusterException as error:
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

    async def _execute_command(
        self, target_node: ClusterNode, *args: Any, **kwargs: Any
    ) -> Any:  # pragma: no cover - needs a cluster
        command = Command(CONNECT_TIMEOUT + blocking_time(args), self._replaced)
        return await on_owner(
            self, target_node, super()._execute_command, args, kwargs, command
        )

    async def _replaced(self, node: str) -> bool:  # pragma: no cover - needs a cluster
        """Only a complete topology from a peer can retire a silent primary."""
        known = self._known_nodes()
        known.pop(node, None)
        if not known:
            return False
        others = self._to_ask(known, CONNECT_TIMEOUT / SHARES)
        slots = await read_slots(
            others.values(), 0, CONNECT_TIMEOUT, nodes_in(self._complete_slots)
        )
        if (
            len(slots) != REDIS_CLUSTER_HASH_SLOTS
            or node in primaries_in(slots).values()
        ):
            return False
        # Ask redis-py for a new topology on the next command. Closing it
        # here would interrupt commands on the other shards too.
        if node in primaries_in(self.nodes_manager.slots_cache).values():
            self._initialize = True
        return True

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
    hash slot in the cluster client's ``pubsub_slots``.  A Redis Cluster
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
        self._outdated: Slots | None = None

    @property
    def outdated(self) -> bool:
        """Whether the last refresh failed, so that the owners in the topology
        may be gone."""
        return self._cluster.pubsub_slots is self._outdated

    def slot(self, channel: str | None) -> int | None:
        """``channel``'s hash slot, or None when there is no channel."""
        return None if channel is None else self._cluster.keyslot(channel)

    def owner(self, slot: int | None) -> ClusterNode | None:
        """The primary that owns hash ``slot``, or None when its address isn't
        known or the topology is outdated."""
        if slot is None:
            return None
        # This comes before ``outdated``, because a primary that the client has
        # found since the failed refresh makes the topology current again.
        primary = self._cluster.pubsub_primary(slot)
        if primary is None or primary.host == UNKNOWN_HOST or self.outdated:
            return None
        return primary

    def node_for(self, channel: str | None) -> ClusterNode:
        """The primary that owns ``channel``'s hash slot, or the URL's node when
        ``channel`` is None or its owner isn't known."""
        return self.owner(self.slot(channel)) or self._cluster.url_node

    def client_for(self, channel: str | None) -> Redis:
        """The client for the primary that owns ``channel``'s hash slot, or for
        the URL's address when ``channel`` is None or its owner isn't known."""
        if self._closed:
            # A subscription that was waiting for a topology read gets here
            # after aclose(), and nothing would close a client made for it.
            raise ConnectionError("The Redis connection is closed")
        node = self.node_for(channel)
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

    async def refresh(self, channel: str | None, since: int) -> None:
        """Read the cluster's topology again and close the clients of nodes
        that left it, as ``start_refresh`` does, and wait up to
        ``CONNECT_TIMEOUT`` for that to finish.

        A failure is logged and not raised, because the caller has an error of
        its own to report.
        """
        self.start_refresh(channel, since)
        if self._refreshing is not None:
            await asyncio.wait([self._refreshing], timeout=CONNECT_TIMEOUT)

    async def check_owner(self, channel: str) -> None:
        """Send ``EXISTS`` on ``channel``'s name through the cluster client.
        The client routes the command by the channel's hash slot, so if the
        slot has moved, the MOVED reply updates the topology that ``owner``
        reads.  A failure is logged and not raised."""
        try:
            async with asyncio.timeout(CONNECT_TIMEOUT / SHARES):
                await self._cluster.exists(channel)
        except (RedisError, RedisClusterException, builtins.TimeoutError):
            logger.debug("Could not check the owner of %s", channel, exc_info=True)

    def start_refresh(self, channel: str | None, since: int) -> None:
        """Start a refresh in a task of its own, so that a caller that gives up
        doesn't end a read that others wait for.

        ``channel`` is the one that the caller chose a node for, and ``since``
        is the count of ``refreshes`` when it chose the node that failed.
        Callers that fail together share one read, whether it succeeds or
        fails: a read that is running, or that finished after ``since`` and
        just now, was for another caller that the same event broke.  An older
        one is not shared, because a subscription can outlive many reads.
        """
        if self._closed or (self._refreshing and not self._refreshing.done()):
            return
        elapsed = asyncio.get_running_loop().time() - self._refreshed_at
        if self.refreshes != since and elapsed < RECENT_READ:
            return
        self._refreshing = asyncio.create_task(
            self._refresh(channel or ""), name="docket cluster topology refresh"
        )

    async def _refresh(self, channel: str) -> None:
        topology = self._cluster.pubsub_slots
        try:
            await self._cluster.read_pubsub_topology(channel)
        except Exception:
            logger.debug("Could not refresh the cluster topology", exc_info=True)
            self._outdated = topology
            return
        finally:
            self.refreshes += 1
            self._refreshed_at = asyncio.get_running_loop().time()
        # A subscription can be open at the URL's address, which the topology
        # may not list.
        current = {self._cluster.url_node.name, *nodes_in(self._cluster.pubsub_slots)}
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

    After a read with a timeout returns nothing, an open subscription also
    moves when the slot's owner is not the node that it is on: another primary
    took over the slot, or it opened at the URL's address and the topology now
    names an owner.  The old primary can leave the cluster and keep running,
    and then its connection stays open and silent, and the messages published
    there before the move are lost: ``listen_with_gaps()`` yields None after
    each move.  The subscription uses what the connection's other commands
    learned, and at most once every ``CONNECT_TIMEOUT`` it sends ``EXISTS`` on
    its channel's name through the cluster client, so that a caller that sends
    no other commands still gets the MOVED reply.  ``listen()`` reads with a
    timeout for the same reason.  A message can arrive twice during a move.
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
        self._slot = nodes.slot(self._channel)
        self._nodes = nodes
        self._open_pubsub = open_pubsub
        # The node that this subscription is on
        self._node_name: str | None = None
        self._next_move = 0.0
        self._next_owner_check = 0.0
        # How many times the subscription has moved to another node
        self._moves = 0
        # The last owner that refused a move, so each owner warns only once
        self._refused_by: str | None = None
        super().__init__(
            open_pubsub(self._channel), ping, channels=channels, patterns=patterns
        )

    async def __aenter__(self) -> Subscription:
        owner = self._nodes.owner(self._slot)
        self._since = self._nodes.refreshes
        if not self._nodes.outdated and await self._opens_in_its_share():
            return self
        await self._nodes.refresh(self._channel, self._since)
        new_owner = self._nodes.owner(self._slot)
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
            self._nodes.start_refresh(self._channel, self._since)
            raise
        return True

    async def get_message(self, timeout: float | None) -> Message | None:
        message = await super().get_message(timeout)
        if message is None and timeout:
            if self._new_owner() is None:
                await self._check_owner()
            if (owner := self._new_owner()) is not None:
                await self._move(owner)
        return message

    async def listen(self) -> AsyncIterator[Message]:
        """Every published message, read ``LISTEN_READ_TIMEOUT`` at a time so
        that the subscription can move between reads."""
        async for message in self.listen_with_gaps():
            if message is not None:
                yield message

    async def listen_with_gaps(self) -> AsyncIterator[Message | None]:
        """Every published message, as ``listen()`` reads them, and None after
        each move to another node."""
        moves = self._moves
        while True:
            message = await self.get_message(timeout=LISTEN_READ_TIMEOUT)
            if moves != self._moves:
                moves = self._moves
                yield None
            if message is not None:
                yield message

    def _new_owner(self) -> str | None:
        """The slot's owner if it is known and is not the node that this
        subscription is on."""
        owner = self._nodes.owner(self._slot)
        if owner is None or owner.name == self._node_name:
            return None
        return owner.name

    async def _check_owner(self) -> None:
        loop = asyncio.get_running_loop()
        if self._channel is None or loop.time() < self._next_owner_check:
            return
        self._next_owner_check = loop.time() + CONNECT_TIMEOUT
        await self._nodes.check_owner(self._channel)

    async def _move(self, owner: str) -> None:
        """Subscribe on the slot's new owner, and then close the subscription on
        the old one.  If the new owner doesn't confirm the subscription or
        refuses it, the old subscription stays, a read after ``CONNECT_TIMEOUT``
        tries again, and only the first failure for each owner logs a
        warning."""
        loop = asyncio.get_running_loop()
        if loop.time() < self._next_move:
            return
        old_stack, old_pubsub = self._stack, self._pubsub
        self._since = self._nodes.refreshes
        try:
            await self._open(self._channel, within=CONNECT_TIMEOUT / SHARES)
        except asyncio.CancelledError:
            self._pubsub = old_pubsub
            raise
        except (RedisError, RedisClusterException) as error:
            self._pubsub = old_pubsub
            self._next_move = loop.time() + CONNECT_TIMEOUT
            if self._refused_by != owner:
                self._refused_by = owner
                logger.warning(
                    "The subscription to %s could not move to the slot's new "
                    "primary %s: %s",
                    self._channel,
                    owner,
                    without_repeated_arguments(error),
                )
            return
        self._moves += 1
        logger.info(
            "The subscription to %s moved to the slot's new primary %s",
            self._channel,
            owner,
        )
        end = loop.time() + OVERLAP
        try:
            while (left := end - loop.time()) > 0:
                # A read that takes a health-check pong ends at once with None,
                # so only the deadline ends this.  A dead connection does the
                # same on every read, so each None yields to the event loop.
                message = await old_pubsub.get_message(timeout=left)
                if message is None:
                    await asyncio.sleep(0)
                elif message["type"] in PUBLISHED:
                    self._early.append(message)
        except Exception:
            logger.debug("Could not read from the old cluster node", exc_info=True)
        finally:
            await old_stack.aclose()

    async def _open(self, channel: str | None, within: float) -> Subscription:
        # Nothing awaits between here and the open's choice of node.
        node_name = self._nodes.node_for(channel).name
        self._opening = self._open_pubsub(channel)
        try:
            async with asyncio.timeout(within):
                await super().__aenter__()
            self._node_name = node_name
            return self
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
            await self._nodes.refresh(self._channel, self._since)
