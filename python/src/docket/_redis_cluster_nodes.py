"""Keeping a cluster's connections open across topology reads on redis-py 6.2
through 7.1.

Those versions make a new ``ClusterNode`` for every node at each topology read,
and close all connections of the one it replaces.  That ends the commands in
flight to nodes that are still in the cluster, and docket reads the topology
whenever a subscription breaks.  redis-py retries most of those commands, but
not a pipeline that returns its errors, so ``add_many`` would report tasks as
failed while their node is healthy.  redis-py 7.2 and later keep the nodes.

This code depends on private details of redis-py.  It runs only on versions
that are already released, where those details can't change.
"""

from __future__ import annotations

from typing import Any
from weakref import WeakSet

import redis
from redis.asyncio.cluster import ClusterNode, NodesManager

REPLACES_NODES = tuple(map(int, redis.__version__.split(".")[:2])) < (7, 2)


class HeldConnections(WeakSet[Any]):  # pragma: no cover - needs redis-py 7.1
    """A node's connections that are idle or that a command is using.

    redis-py forgets a connection whose command fails to send: it never becomes
    idle again, but it stays in the node's list and counts against
    ``max_connections``.  redis-py starts that count over when it replaces the
    node.  A node that is kept needs this instead: nothing else refers to a
    forgotten connection, so it leaves the set by itself.
    """

    def append(self, connection: Any) -> None:
        self.add(connection)


class KeepingNodesManager(NodesManager):  # pragma: no cover - needs redis-py 7.1
    """A ``NodesManager`` that keeps the ``ClusterNode`` of each node that is
    still in the cluster, and closes only those of the nodes that left."""

    __slots__ = ()

    def set_nodes(
        self,
        old: dict[str, ClusterNode],
        new: dict[str, ClusterNode],
        remove_old: bool = False,
    ) -> None:
        for name, node in new.items():
            if name in old:
                old[name].server_type = node.server_type
                new[name] = old[name]
            else:
                node._connections = HeldConnections()  # ty: ignore[invalid-assignment]
        super().set_nodes(old, new, remove_old=remove_old)

        # redis-py has already filled the slots with the nodes it just made.
        # All slots of one range share a list.
        ranges = {id(nodes): nodes for nodes in self.slots_cache.values()}
        for nodes in ranges.values():
            nodes[:] = [old.get(node.name, node) for node in nodes]


def keeping_nodes(
    manager: NodesManager,
) -> NodesManager:  # pragma: no cover - needs redis-py 7.1
    """A ``KeepingNodesManager`` in place of a manager that has not read the
    topology yet."""
    return KeepingNodesManager(
        list(manager.startup_nodes.values()),
        manager.require_full_coverage,
        manager.connection_kwargs,
        dynamic_startup_nodes=manager._dynamic_startup_nodes,
        address_remap=manager.address_remap,
        event_dispatcher=manager._event_dispatcher,
    )
