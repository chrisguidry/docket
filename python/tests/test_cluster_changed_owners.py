"""Which primary a docket's commands, subscriptions, and publishes go to after
another one takes over its hash slot.

The old primary goes on running in most of these tests.  It accepts a
subscription or a publish, and nothing that it relays reaches the cluster any
more.  These tests start clusters of their own and run only on the cluster
legs.
"""

import asyncio
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest
from redis.crc import key_slot
from redis.exceptions import ConnectionError

from docket import Docket
from docket._redis import RedisClient, RedisConnection
from tests._own_cluster import (
    Cluster,
    Node,
    all_serve,
    docket_name_on,
    fail_over,
    needs_own_cluster,
    own_cluster,
    wait_for,
)

pytestmark = [needs_own_cluster, pytest.mark.timeout(120)]


async def break_a_subscription(
    connection: RedisConnection, channel: str, nodes: list[Node]
) -> None:
    """End a subscription as a lost connection does, and wait for the topology
    read that follows."""
    with pytest.raises(ConnectionError):
        async with connection.subscription(channels=[channel]) as broken:
            for node in nodes:
                await node.client.client_kill_filter(_type="pubsub")
            await broken.get_message(timeout=5)


async def forget(nodes: list[Node], left: Node) -> None:
    """Make the other nodes forget ``left``, which goes on running."""
    left_id = await left.node_id()
    for node in nodes:
        if node is not left:
            await node.client.execute_command("CLUSTER", "FORGET", left_id)


@asynccontextmanager
async def after_a_command_found_a_new_primary() -> AsyncGenerator[
    tuple[RedisConnection, str, Cluster], None
]:
    """A connection whose subscription broke, then a failover that a command
    found, and a channel on the slot.  The first of the cluster's nodes is the
    old primary, and the last was never one."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        tag = f"{{{docket_name_on(await old.slot_ranges())}}}"
        async with (
            RedisConnection(f"redis+cluster://localhost:{stays.port}") as connection,
            connection.client() as redis,
        ):
            await redis.set(f"{tag}:k", "before")
            await break_a_subscription(connection, f"{tag}:c", cluster.nodes)
            await fail_over(cluster.nodes, old)
            await redis.set(f"{tag}:k", "after")
            yield connection, f"{tag}:c", cluster


async def test_a_subscription_follows_a_failover_that_a_command_found():
    async with after_a_command_found_a_new_primary() as (connection, channel, cluster):
        old, stays = cluster.nodes[:2]
        await forget(cluster.nodes, old)

        async with connection.subscription(channels=[channel]) as subscription:
            await stays.client.publish(channel, "hello")
            assert await subscription.get_message(timeout=5)


async def test_a_publish_follows_a_failover_that_a_command_found():
    async with after_a_command_found_a_new_primary() as (connection, channel, cluster):
        old, stays = cluster.nodes[:2]
        await forget(cluster.nodes, old)

        async with stays.client.pubsub() as listener:
            await listener.subscribe(channel)
            await listener.get_message(timeout=5)
            await connection.publish(channel, "hello")
            assert await listener.get_message(timeout=5)


async def test_a_publish_completes_after_a_failover_when_the_old_primary_goes_silent():
    async with after_a_command_found_a_new_primary() as (connection, channel, cluster):
        await cluster.nodes[0].client.execute_command("CLIENT", "PAUSE", 60_000, "ALL")

        async with asyncio.timeout(10):
            await connection.publish(channel, "hello")


async def cut_off(nodes: list[Node], old: Node) -> None:
    """Separate ``old`` from the cluster while its replica takes over.  It
    still answers clients, and names only itself and its own slots."""
    old_id = await old.node_id()
    [line] = await old.client.execute_command("CLUSTER", "REPLICAS", old_id)
    port = int(line.split()[1].split(b"@")[0].split(b":")[1])
    others = [node for node in nodes if node is not old]
    new = next(node for node in others if node.port == port)
    [(slot, _)] = await old.slot_ranges()

    for node in others:
        await old.client.execute_command("CLUSTER", "FORGET", await node.node_id())
    await new.client.execute_command("CLUSTER", "FAILOVER", "TAKEOVER")

    async def taken_over() -> bool:
        owners = [await node.primary_port_for_slot(slot) for node in others]
        return set(owners) == {port}

    await wait_for(taken_over, timeout=30, description="the replica to take over")
    await forget(nodes, old)
    await all_serve(others)


@asynccontextmanager
async def after_a_cut_off_primary_answered_first(
    milliseconds: int,
) -> AsyncGenerator[tuple[RedisConnection, RedisClient, str, Node], None]:
    """A connection whose primary was cut off, and whose subscription broke
    while the other nodes took ``milliseconds`` to answer.  Also its client, a
    hash tag on the slot, and a node of the cluster."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        stays, old = cluster.nodes[:2]
        others = [node for node in cluster.nodes if node is not old]
        tag = f"{{{docket_name_on(await old.slot_ranges())}}}"
        async with (
            RedisConnection(f"redis+cluster://localhost:{stays.port}") as connection,
            connection.client() as redis,
        ):
            await redis.set(f"{tag}:k", "before")
            await cut_off(cluster.nodes, old)
            with pytest.raises(ConnectionError):
                async with connection.subscription(channels=[f"{tag}:c"]) as broken:
                    for node in others:
                        await node.client.execute_command(
                            "CLIENT", "PAUSE", milliseconds, "ALL"
                        )
                    await old.client.client_kill_filter(_type="pubsub")
                    await broken.get_message(timeout=5)
            yield connection, redis, tag, stays


async def test_a_subscription_opens_in_the_cluster_after_its_primary_is_cut_off():
    async with after_a_cut_off_primary_answered_first(500) as (
        connection,
        _,
        tag,
        stays,
    ):
        async with connection.subscription(channels=[f"{tag}:c"]) as subscription:
            await stays.client.publish(f"{tag}:c", "hello")
            assert await subscription.get_message(timeout=5)


@pytest.mark.parametrize("milliseconds", [500, 5000])
async def test_commands_reach_the_cluster_after_their_primary_is_cut_off(
    milliseconds: int,
):
    """Pub/sub's topology read waits less than 5 seconds for a node, so then
    only the old primary's reply is left."""
    async with after_a_cut_off_primary_answered_first(milliseconds) as (
        _,
        redis,
        tag,
        _,
    ):

        async def sets() -> bool:
            return bool(await redis.set(f"{tag}:k", "after"))

        await wait_for(sets, timeout=15, description="a command to reach the cluster")


async def task() -> None: ...


async def test_an_add_waits_out_clusterdown_after_the_urls_node_left():
    later = datetime.now(timezone.utc) + timedelta(hours=1)
    async with own_cluster(nodes=6, replicas=1) as cluster:
        leaves, owner = cluster.nodes[:2]
        name = docket_name_on(await owner.slot_ranges())
        url = f"redis+cluster://localhost:{leaves.port}"
        async with Docket(name=name, url=url) as docket:
            await docket.add(task, when=later)()
            await fail_over(cluster.nodes, leaves)
            await leaves.shut_down()

            async def adds() -> bool:
                return bool(await docket.add(task, when=later)())

            await wait_for(adds, timeout=15, description="an add after the node left")

            slot = key_slot(name.encode())
            await owner.client.execute_command("CLUSTER", "DELSLOTS", slot)
            adding = asyncio.ensure_future(docket.add(task, when=later, key="waits")())
            await asyncio.sleep(0.15)
            await owner.client.execute_command("CLUSTER", "ADDSLOTS", slot)

            await adding
            assert "waits" in [e.key for e in (await docket.snapshot()).future]
