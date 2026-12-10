"""A cluster client's commands and connections while subscriptions break and
other nodes leave.

A subscription that breaks makes docket read the cluster's topology again, and
that must not disturb the connections that commands use.  These tests start
clusters of their own and run only on the cluster legs.
"""

import asyncio
from collections.abc import AsyncGenerator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Any

import pytest
from redis.exceptions import ConnectionError

from docket import Docket
from docket._redis import RedisConnection
from tests._own_cluster import (
    Node,
    docket_name_on,
    fail_over,
    forwarder,
    needs_own_cluster,
    own_cluster,
    wait_for,
)
from tests._rotating_provider import RotatingProvider
from tests.test_credential_rotation import Admin, User

pytestmark = [needs_own_cluster, pytest.mark.timeout(180)]

LATER = datetime.now(timezone.utc) + timedelta(hours=1)


async def task(label: str) -> None: ...


async def senders(node: Node, command: str) -> set[str]:
    """The IDs of the node's clients whose last command is ``command``."""
    clients = await node.client.client_list()
    return {client["id"] for client in clients if client["cmd"] == command}


async def wait_for_a_sender(node: Node, command: str) -> set[str]:
    async def sent() -> bool:
        return bool(await senders(node, command))

    await wait_for(sent, timeout=10, description=f"a client to send {command}")
    return await senders(node, command)


@asynccontextmanager
async def holding_writes(node: Node) -> AsyncGenerator[None, None]:
    """The node holds each write that it receives, and runs them at the end.
    It still answers reads of its topology."""
    await node.client.execute_command("CLIENT", "PAUSE", 60_000, "WRITE")
    yield
    await node.client.execute_command("CLIENT", "UNPAUSE")


async def break_a_subscription(
    connection: RedisConnection, node: Node, channel: str = "{a}:c"
) -> None:
    """End a subscription on ``node`` as a lost connection does, and wait for
    the topology read that follows."""
    with pytest.raises(ConnectionError):
        async with connection.subscription(channels=[channel]) as broken:
            await node.client.client_kill_filter(_type="pubsub")
            await broken.get_message(timeout=5)


async def add_many(docket: Docket) -> None:
    call = docket.call(task, when=LATER, key="new")("after")
    [execution] = await docket.add_many([call])
    assert execution.schedule_exception is None


async def replace_many(docket: Docket) -> None:
    call = docket.call(task, when=LATER, key="existing")("after")
    [execution] = await docket.replace_many([call])
    assert execution.schedule_exception is None


async def cancel_many(docket: Docket) -> None:
    await docket.cancel_many(["existing"])


async def wait_for_a_held_batch(node: Node) -> None:
    """Wait until the node holds a batch.  The docket's own read of its strikes
    is always waiting there too."""

    async def held() -> bool:
        return any(
            "b" in client["flags"] and client["cmd"] != "xread"
            for client in await node.client.client_list()
        )

    await wait_for(held, timeout=10, description="the node to hold the batch")


async def scheduled(docket: Docket) -> dict[str, tuple[Any, ...]]:
    future = (await docket.snapshot()).future
    return {execution.key: execution.args for execution in future}


@pytest.mark.parametrize(
    ("batch", "expected"),
    [
        pytest.param(
            add_many, {"existing": ("before",), "new": ("after",)}, id="add_many"
        ),
        pytest.param(replace_many, {"existing": ("after",)}, id="replace_many"),
        pytest.param(cancel_many, {}, id="cancel_many"),
    ],
)
async def test_a_batch_completes_while_a_subscription_breaks(
    batch: Callable[[Docket], Coroutine[Any, Any, None]],
    expected: dict[str, tuple[str, ...]],
):
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}"
        async with Docket(name="in-flight", url=url) as docket:
            await docket.add(task, when=LATER, key="existing")("before")

            async with holding_writes(node):
                sending = asyncio.create_task(batch(docket))
                await wait_for_a_held_batch(node)
                await break_a_subscription(docket._redis, node)
            await sending

            assert await scheduled(docket) == expected


async def test_a_command_completes_while_a_subscription_breaks():
    """It completes on the connection that it was sent on.  A command that is
    sent again on another can run twice."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}"
        async with RedisConnection(url) as connection, connection.client() as redis:
            async with holding_writes(node):
                setting = asyncio.ensure_future(redis.set("{a}:k", "v"))
                sender = await wait_for_a_sender(node, "set")
                await break_a_subscription(connection, node)

            assert await setting
            assert await senders(node, "set") == sender


async def test_a_blocking_read_completes_while_a_subscription_breaks():
    """It completes on the connection that it was sent on.  One that is sent
    again misses what arrived in between."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        url = f"redis+cluster://localhost:{node.port}"
        async with RedisConnection(url) as connection, connection.client() as redis:
            reading = asyncio.ensure_future(redis.xread({"{a}:s": "$"}, block=10_000))
            sender = await wait_for_a_sender(node, "xread")
            await break_a_subscription(connection, node)

            await node.client.xadd("{a}:s", {"k": "v"})
            assert await reading
            assert await senders(node, "xread") == sender


async def test_a_batch_completes_while_another_shards_primary_leaves():
    """The docket's own primary is healthy.  Another shard's fails over, stops
    answering, and is forgotten by the other nodes."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        stays, leaves = cluster.nodes[:2]
        name = docket_name_on(await stays.slot_ranges())
        url = f"redis+cluster://localhost:{stays.port}"
        async with Docket(name=name, url=url) as docket:
            await docket.add(task, when=LATER, key="existing")("before")

            async with holding_writes(stays):
                sending = asyncio.create_task(add_many(docket))
                await wait_for_a_held_batch(stays)

                await fail_over(cluster.nodes, leaves)
                left_id = await leaves.node_id()
                await leaves.client.execute_command("CLIENT", "PAUSE", 60_000, "ALL")
                # A batch loads its script on every primary that docket knows,
                # so this one waits on the node that leaves.
                stuck = asyncio.create_task(replace_many(docket))
                for node in cluster.nodes:
                    if node is not leaves:
                        await node.client.execute_command("CLUSTER", "FORGET", left_id)

                await break_a_subscription(docket._redis, stays, docket.key("c"))
            await sending

            stuck.cancel()
            await asyncio.gather(stuck, return_exceptions=True)
            assert "new" in await scheduled(docket)


async def test_a_rotation_reaches_every_connection_after_a_subscription_breaks():
    old, new = User("old", "old-secret"), User("new", "new-secret")
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        await Admin([node.client]).add_user(old)
        await Admin([node.client]).add_user(new)
        provider = RotatingProvider(*old)
        url = f"redis+cluster://localhost:{node.port}"
        async with (
            RedisConnection(url, provider) as connection,
            connection.client() as redis,
        ):
            await redis.set("{a}:k", "before")
            await break_a_subscription(connection, node)
            await redis.set("{a}:k", "after")

            await provider.rotate(*new)

            clients = await node.client.client_list()
            assert {client["user"] for client in clients} == {"default", new.name}


async def test_closing_closes_every_connection_after_a_subscription_breaks():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes

        async def no_writers() -> bool:
            return not await senders(node, "set")

        url = f"redis+cluster://localhost:{node.port}"
        async with RedisConnection(url) as connection, connection.client() as redis:
            await redis.set("{a}:k", "before")
            await break_a_subscription(connection, node)
            await redis.set("{a}:k", "after")
            assert await senders(node, "set")

        await wait_for(no_writers, timeout=5, description="the connections to close")


async def subscribe(connection: RedisConnection) -> None:
    async with connection.subscription(channels=["{a}:c"]):
        pass


async def send_a_command(connection: RedisConnection) -> None:
    async with connection.client() as redis:
        await redis.set("{a}:k", "v")


@pytest.mark.parametrize(
    ("finds", "follows"),
    [
        pytest.param(subscribe, send_a_command, id="command-follows-subscription"),
        pytest.param(send_a_command, subscribe, id="subscription-follows-command"),
    ],
)
async def test_commands_and_subscriptions_share_the_nodes_they_find(
    finds: Callable[[RedisConnection], Awaitable[None]],
    follows: Callable[[RedisConnection], Awaitable[None]],
):
    """The URL's address leads to the new node only while one of them looks for
    it, and the old node is gone, so the other has nowhere else to ask."""
    async with (
        own_cluster(nodes=1, replicas=0) as first,
        own_cluster(nodes=1, replicas=0) as second,
        forwarder(first.nodes[0].port) as address,
        RedisConnection(f"redis+cluster://localhost:{address.port}") as connection,
    ):
        await subscribe(connection)
        await send_a_command(connection)
        address.target_port = second.nodes[0].port
        await first.nodes[0].shut_down()
        await finds(connection)

        # Nothing listens on this port
        address.target_port = 1
        await follows(connection)
