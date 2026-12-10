"""Reading which nodes of a Redis Cluster own which hash slots.

Pub/sub has its own view of this, apart from redis-py's cluster client.  When
redis-py reads the topology again, it also replaces nodes whose connections
have commands in flight, in a different way in each range of its versions.  A
subscription that breaks says nothing about those commands, so what docket
reads for pub/sub must not reach them.
"""

from __future__ import annotations

import asyncio
from typing import Any, Iterable

from redis.asyncio.cluster import ClusterNode
from redis.exceptions import ConnectionError, RedisError
from redis.utils import str_if_bytes

# The hosts in a CLUSTER SLOTS reply that mean the host that sent it
ANSWERING_HOST = {None, "", "0.0.0.0", "::"}

# The nodes that serve each hash slot, with the primary first
Slots = dict[int, list[ClusterNode]]


def nodes_in(slots: Slots) -> dict[str, ClusterNode]:
    """Every node in ``slots``, by its name."""
    return {node.name: node for nodes in slots.values() for node in nodes}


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

    async def slots(self) -> Slots:
        slots: Slots = {}
        for first, last, *nodes in await self.execute_command("CLUSTER SLOTS"):
            # These only name the nodes.  Nothing connects through them.
            serving = [
                ClusterNode(str_if_bytes(host), int(port)) for host, port, *_ in nodes
            ]
            slots.update(dict.fromkeys(range(int(first), int(last) + 1), serving))
        return slots


async def read_slots(nodes: Iterable[TopologyNode], slot: int) -> Slots:
    """Ask every node at once, and return the first reply that names a primary
    for ``slot``.

    A node that is gone or never answers holds nothing up.  A node that has
    just joined answers before it learns who owns the slots, so its reply
    doesn't count.
    """
    asking = [asyncio.create_task(node.slots()) for node in nodes]
    failure: Exception | None = None
    try:
        for answer in asyncio.as_completed(asking):
            try:
                slots = await answer
            except (RedisError, OSError) as error:
                failure = error
            else:  # pragma: no cover - needs a cluster
                if slot in slots:
                    return slots
    finally:
        for task in asking:
            task.cancel()
        await asyncio.gather(*asking, return_exceptions=True)
    raise ConnectionError(
        f"No node of the Redis Cluster named a primary for slot {slot}"
    ) from failure
