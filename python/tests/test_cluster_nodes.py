"""The cluster client's connections to a node stay open while docket reads the
topology again, for as long as the node is in the cluster.

These tests start clusters of their own and run only on the cluster legs.  They
matter most with redis-py 7.1 and earlier, where docket keeps the nodes itself.
"""

import asyncio
from collections.abc import Awaitable, Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from redis.crc import key_slot
from redis.exceptions import ConnectionError

from docket import Docket
from docket._redis import RedisConnection
from docket._redis_cluster import DocketRedisCluster
from tests._own_cluster import (
    Node,
    docket_name_on,
    fail_over,
    forwarder,
    needs_own_cluster,
    own_cluster,
    wait_for,
)

pytestmark = [needs_own_cluster, pytest.mark.timeout(180)]


async def task(label: str) -> None: ...


async def hold_writes(
    node: Node, *commands: Awaitable[Any]
) -> asyncio.Future[list[Any]]:
    """Start ``commands``, and return once the node is holding a write of each.
    The node still answers reads of its topology, and runs the writes within 2
    seconds."""

    async def holding() -> bool:
        clients = await node.client.client_list()
        return sum("b" in client["flags"] for client in clients) >= len(commands)

    await node.client.execute_command("CLIENT", "PAUSE", 2000, "WRITE")
    running = asyncio.gather(*commands)
    await wait_for(holding, timeout=2, description="the node to hold the writes")
    return running


async def break_a_subscription(docket: Docket, node: Node) -> None:
    """End a subscription as a lost connection does, which makes docket read
    the topology again."""
    with pytest.raises(ConnectionError):
        async with docket._redis.subscription(channels=["{a}:c"]) as broken:
            await node.client.client_kill_filter(_type="pubsub")
            await broken.get_message(timeout=5)


LATER = datetime.now(timezone.utc) + timedelta(hours=1)


def add_new(docket: Docket) -> Awaitable[Any]:
    return docket.add_many([docket.call(task, when=LATER, key="new")("after")])


def replace_existing(docket: Docket) -> Awaitable[Any]:
    return docket.replace_many([docket.call(task, when=LATER, key="existing")("after")])


def cancel_existing(docket: Docket) -> Awaitable[Any]:
    return docket.cancel_many(["existing"])


@pytest.mark.parametrize(
    ("batch", "scheduled"),
    [
        (add_new, {"existing": ("before",), "new": ("after",)}),
        (replace_existing, {"existing": ("after",)}),
        (cancel_existing, {}),
    ],
)
async def test_a_batch_takes_effect_while_a_subscription_breaks(
    batch: Callable[[Docket], Awaitable[Any]], scheduled: dict[str, tuple[str, ...]]
):
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}"
        async with Docket(name="in-flight", url=url) as docket:
            await docket.add(task, when=LATER, key="existing")("before")

            sending = await hold_writes(node, batch(docket))
            await break_a_subscription(docket, node)
            await sending

            future = (await docket.snapshot()).future
            assert {execution.key: execution.args for execution in future} == scheduled


async def refresh_topology(connection: RedisConnection) -> None:
    assert isinstance(connection.cluster_client, DocketRedisCluster)
    await connection.cluster_client.refresh_topology()


async def writers(node: Node) -> set[str]:
    """The IDs of the connections to the node that last sent it a SET."""
    clients = await node.client.client_list()
    return {client["id"] for client in clients if client["cmd"] == "set"}


async def wait_until_writers_close(node: Node) -> None:
    async def closed() -> bool:
        return not await writers(node)

    await wait_for(closed, timeout=5, description="the connections to close")


async def test_closes_every_connection_it_used_across_a_topology_read():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}"
        async with RedisConnection(url) as connection:
            async with connection.client() as redis:
                before = await hold_writes(
                    node, *(redis.set("{a}:k", "v") for _ in range(5))
                )
                await refresh_topology(connection)
                # More commands than there are idle connections
                after = asyncio.gather(*(redis.set("{a}:k", "v") for _ in range(10)))
                await asyncio.gather(before, after)
                await refresh_topology(connection)
                assert len(await writers(node)) == 15

        await wait_until_writers_close(node)


async def test_closes_only_its_connections_to_a_node_that_left_the_cluster():
    """The node that left is still running, so its connections would stay open.
    A command is in flight to a node that stays."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        leaves, stays = cluster.nodes[:2]
        leaving_key = docket_name_on(await leaves.slot_ranges())
        staying_key = docket_name_on(await stays.slot_ranges())

        async with RedisConnection(f"redis+cluster://localhost:{stays.port}") as c:
            async with c.client() as redis:
                await redis.set(f"{{{leaving_key}}}", "v")
                await redis.set(f"{{{staying_key}}}", "v")
                assert len(await writers(leaves)) == 1
                [kept] = await writers(stays)

                await fail_over(cluster.nodes, leaves)
                left_id = await leaves.node_id()
                await leaves.client.execute_command("CLUSTER", "RESET", "HARD")
                for node in cluster.nodes:
                    if node is not leaves:
                        await node.client.execute_command("CLUSTER", "FORGET", left_id)

                writing = await hold_writes(
                    stays, redis.set(f"{{{staying_key}}}", "in flight")
                )
                await refresh_topology(c)
                await wait_until_writers_close(leaves)

                await writing
                assert await redis.set(f"{{{staying_key}}}", "afterward")
                assert await writers(stays) == {kept}


async def test_failed_connections_do_not_use_up_max_connections():
    """A node that is in the topology refuses more connections than
    ``max_connections`` allows, and then accepts them again."""
    async with own_cluster(nodes=3, replicas=0) as cluster:
        owner_port = await cluster.nodes[0].primary_port_for_slot(key_slot(b"a"))
        owner = next(node for node in cluster.nodes if node.port == owner_port)
        other = next(node for node in cluster.nodes if node is not owner)
        async with forwarder(owner.port) as address:
            await owner.client.config_set("cluster-announce-port", address.port)

            # Docket can read the topology from any of the nodes.
            async def announced() -> bool:
                topologies = [
                    await node.client.execute_command("CLUSTER", "SLOTS")
                    for node in cluster.nodes
                ]
                return all(
                    address.port in [primary[1] for _, _, primary, *_ in topology]
                    for topology in topologies
                )

            await wait_for(announced, timeout=30, description="the new address")

            url = f"redis+cluster://localhost:{other.port}?max_connections=3"
            async with RedisConnection(url) as connection:
                async with connection.client() as redis:
                    await redis.set("a", "before")
                    address.target_port = 1
                    await owner.client.client_kill_filter(skipme=True, _type="normal")
                    for _ in range(5):
                        with pytest.raises(ConnectionError):
                            await redis.get("a")

                    address.target_port = owner.port
                    assert await redis.get("a") == b"before"
