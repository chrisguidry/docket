"""Reading which nodes of a Redis Cluster own which hash slots.

Pub/sub has its own view of this, apart from redis-py's cluster client.  When
redis-py reads the topology again, it also replaces nodes whose connections
have commands in flight, in a different way in each range of its versions.  A
subscription that breaks says nothing about those commands, so what docket
reads for pub/sub must not reach them.
"""

from __future__ import annotations

import asyncio
import builtins
import functools
import inspect
from collections.abc import Callable, Container, Iterable
from typing import Any

from redis.asyncio.cluster import ClusterNode, NodesManager
from redis.asyncio.connection import Connection
from redis.cluster import REDIS_CLUSTER_HASH_SLOTS
from redis.exceptions import ConnectionError, MovedError, RedisError, TimeoutError
from redis.utils import str_if_bytes

# The hosts in a CLUSTER SLOTS reply that mean the host that sent it
ANSWERING_HOST = {None, "", "0.0.0.0", "::"}

# How long, in seconds, a read waits for a complete reply from a listed node once
# another reply names the slot's primary.  A cluster that leaves slots unassigned
# has no complete reply to give, so without this limit one node that never
# answers would make every read of that cluster last until its own time limit.
COMPLETE_REPLY_WAIT = 1.0

# The nodes that serve each hash slot, with the primary first
Slots = dict[int, list[ClusterNode]]


def nodes_in(slots: Slots) -> dict[str, ClusterNode]:
    """Every node in ``slots``, by its name."""
    return {node.name: node for nodes in slots.values() for node in nodes}


def primaries_in(slots: Slots) -> dict[int, str]:
    """The name of each slot's primary."""
    return {slot: nodes[0].name for slot, nodes in slots.items()}


class ReadsWithin(Connection):
    """A connection that waits at most ``read_limit`` seconds for each reply.

    redis-py's own ``socket_timeout`` would set the same limit, but redis-py
    also bounds each write by it with ``asyncio.wait_for``.  On Python 3.11,
    ``wait_for`` drops a cancel that arrives as the write finishes
    (python/cpython#86296), and a worker stops on SIGTERM by cancelling its
    task: a worker that lost that cancel during a topology read would keep
    retrying instead of stopping.  ``asyncio.timeout`` keeps the cancel.
    """

    def __init__(self, *, read_limit: float | None = None, **options: Any) -> None:
        super().__init__(**options)
        self.read_limit = read_limit

    async def read_response(self, *args: Any, **kwargs: Any) -> Any:
        try:
            async with asyncio.timeout(self.read_limit):
                return await super().read_response(*args, **kwargs)
        except builtins.TimeoutError as error:
            # The error redis-py raises when its socket_timeout runs out, which
            # every caller of a topology read already handles.
            raise TimeoutError(f"Timeout reading from {self._host_error()}") from error


@functools.cache
def reading_within(connection_class: type[Connection]) -> type[ReadsWithin]:
    """``connection_class``, waiting at most ``read_limit`` seconds for each
    reply."""
    name = f"{ReadsWithin.__name__}{connection_class.__name__}"
    return type(name, (ReadsWithin, connection_class), {})


class TopologyNode(ClusterNode):
    """A node to ask for the topology.

    It waits at most ``limit`` seconds to connect, and as long again for each
    reply.

    It puts its own host in place of each host that means "the one you asked".
    No redis-py version does that for a wildcard address, and older ones don't
    for every null or empty host.

    It closes its connection after each read.  Nothing else would: redis-py
    can read the topology again later from the same nodes, and a credential
    rotation doesn't reach them.
    """

    def __init__(
        self,
        host: str,
        port: str | int,
        *,
        limit: float | None = None,
        require_complete: bool = False,
        connection_class: type[Connection] = Connection,
        **options: Any,
    ) -> None:
        self.require_complete = require_complete
        options = {
            **options,
            "read_limit": limit,
            "socket_timeout": None,
            "socket_connect_timeout": limit,
        }
        connection_class = reading_within(connection_class)
        super().__init__(host, port, connection_class=connection_class, **options)

    async def execute_command(self, *args: Any, **kwargs: Any) -> Any:
        try:
            reply = await super().execute_command(*args, **kwargs)
        finally:
            await self.disconnect()
        if args[0] != "CLUSTER SLOTS":
            return reply
        # A cut-off primary still lists its own slots. If redis-py asks it
        # first, it merges that partial reply with a healthy peer's answer
        # and fails when they disagree. Skip it when the client requires
        # full coverage. Pub/sub can still use partial replies.
        if (
            self.require_complete
            and sum(last - first + 1 for first, last, *_ in reply)
            != REDIS_CLUSTER_HASH_SLOTS
        ):
            raise ConnectionError(
                f"{self.name} returned an incomplete cluster topology"
            )
        for _first, _last, *nodes in reply:
            for node in nodes:
                if str_if_bytes(node[0]) in ANSWERING_HOST:
                    node[0] = self.host
        return reply

    async def slots(self) -> Slots:
        slots: Slots = {}
        for first, last, *nodes in await self.execute_command("CLUSTER SLOTS"):
            # These only name the nodes.  Nothing connects through them.
            serving = [
                ClusterNode(str_if_bytes(host), int(port)) for host, port, *_ in nodes
            ]
            slots.update(dict.fromkeys(range(int(first), int(last) + 1), serving))
        return slots


async def read_slots(
    nodes: Iterable[TopologyNode], slot: int, within: float, listed: Container[str]
) -> Slots:
    """Ask every node at once, and return the first reply that covers all the
    hash slots and comes from a node whose name is in ``listed``, the nodes of
    the last complete topology.

    If no node gives one, return the reply that covers the most slots, of those
    that name a primary for ``slot``, and the earliest of equals.  A node that
    was cut off from the cluster still names itself the primary of its slots
    after another node takes them over.  It can know only its own slots, or
    still cover all of them, and then the URL can be what leads to it.  A node
    that has just joined answers before it learns who owns the slots.

    A node that is gone or never answers doesn't hold up a complete reply from
    a listed node.  Any other reply is returned once every node has answered or
    failed, ``COMPLETE_REPLY_WAIT`` after the first one, or after ``within``
    seconds.
    """

    async def ask(node: TopologyNode) -> tuple[Slots, bool]:
        return await node.slots(), node.name in listed

    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    nodes = list(nodes)
    asking = [asyncio.create_task(ask(node)) for node in nodes]
    best: Slots = {}
    failure: Exception | None = None
    try:
        async with asyncio.timeout_at(deadline) as limit:
            for answer in asyncio.as_completed(asking):
                try:
                    slots, is_listed = await answer
                except (RedisError, OSError) as error:
                    failure = error
                    continue
                if is_listed and len(slots) == REDIS_CLUSTER_HASH_SLOTS:
                    return slots
                if slot in slots and not best:
                    limit.reschedule(min(deadline, loop.time() + COMPLETE_REPLY_WAIT))
                if slot in slots and len(slots) > len(best):
                    best = slots
    except builtins.TimeoutError as error:
        failure = error
    finally:
        closing = asyncio.create_task(_close(nodes, asking))
        try:
            await asyncio.wait([closing])
        except asyncio.CancelledError:
            await asyncio.wait([closing])
            raise
    if best:
        return best
    raise ConnectionError(
        f"No node of the Redis Cluster named a primary for slot {slot}"
    ) from failure


async def _close(nodes: list[TopologyNode], asking: list[asyncio.Task[Any]]) -> None:
    """End the reads, then close the nodes.  A read that is cancelled while it
    closes its own connection can leave it open."""
    for task in asking:
        task.cancel()
    await asyncio.gather(*asking, return_exceptions=True)
    await asyncio.gather(*(node.disconnect() for node in nodes), return_exceptions=True)


def watch_moves(manager: NodesManager, moved: Callable[[int], None]) -> None:
    """Call ``moved`` with the slot of each MOVED reply, once ``manager`` has
    changed that slot in ``slots_cache``.

    redis-py has no hook for this.  ``NodesManager`` has ``__slots__``, so this
    gives ``manager`` a subclass of its own class, with no slots of its own,
    that wraps the method that applies a MOVED reply.  That method is
    ``move_slot(error)`` from redis-py 7.2, and a coroutine from 8.0.  Before
    7.2 it is ``_update_moved_slots()``, which applies the reply that a command
    left in ``_moved_exception``.
    """
    base = type(manager)
    if "move_slot" not in dir(base):  # pragma: no cover - redis-py 7.1 and earlier
        update_moved_slots: Any = getattr(base, "_update_moved_slots")

        def apply_moved_exception(self: Any) -> None:
            # redis-py 6 stores a failed MULTI's connection error here too.
            # It describes no move and would poison every later slot lookup.
            if not isinstance(self._moved_exception, MovedError):
                self._moved_exception = None
                return
            slot = self._moved_exception.slot_id
            update_moved_slots(self)
            moved(slot)

        methods: dict[str, Any] = {"_update_moved_slots": apply_moved_exception}
    # redis-py 8.0 and later
    elif inspect.iscoroutinefunction(base.move_slot):  # pragma: no cover

        async def move_slot(self: Any, error: Any) -> None:
            await base.move_slot(self, error)
            moved(error.slot_id)

        methods = {"move_slot": move_slot}
    else:  # pragma: no cover - redis-py 7.2 to 7.4
        move_slot_now: Any = base.move_slot

        def move_slot_then_report(self: Any, error: Any) -> None:
            move_slot_now(self, error)
            moved(error.slot_id)

        methods = {"move_slot": move_slot_then_report}
    manager.__class__ = type(base.__name__, (base,), {"__slots__": (), **methods})
