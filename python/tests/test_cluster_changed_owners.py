"""Which primary a docket's commands, subscriptions, and publishes go to after
another one takes over its hash slot.

The old primary goes on running in most of these tests.  It accepts a
subscription or a publish, and nothing that it relays reaches the cluster any
more.  These tests start clusters of their own and run only on the cluster
legs.
"""

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Any
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

import pytest
from redis.crc import key_slot
from redis.exceptions import ConnectionError, ResponseError

from docket import Docket
from docket._redis import RedisClient, RedisConnection
from docket._redis_cluster import DocketRedisCluster
from docket._subscription import Subscription
from tests._own_cluster import (
    Cluster,
    Node,
    all_serve,
    docket_name_on,
    fail_over,
    forget,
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


async def goes_silent(cluster: Cluster, node: Node) -> None:
    await node.client.execute_command("CLIENT", "PAUSE", 60_000, "ALL")


async def is_removed(cluster: Cluster, node: Node) -> None:
    await forget(cluster.nodes, node)


@pytest.mark.parametrize("then", [goes_silent, is_removed])
async def test_a_publish_follows_a_slot_that_moved_away_and_back(
    then: Callable[[Cluster, Node], Awaitable[None]],
):
    """The slot moves from one primary to its replica and back, a broken
    subscription reads the topology while the replica owns it, and commands
    find both moves.  Then the replica goes silent, or the cluster forgets it."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        stays, first = cluster.nodes[:2]
        tag = f"{{{docket_name_on(await first.slot_ranges())}}}"
        async with (
            RedisConnection(f"redis+cluster://localhost:{stays.port}") as connection,
            connection.client() as redis,
        ):
            await redis.set(f"{tag}:k", "first")
            await fail_over(cluster.nodes, first)
            port = await stays.primary_port_for_slot(key_slot(tag.encode()))
            second = next(node for node in cluster.nodes if node.port == port)
            await break_a_subscription(connection, f"{tag}:c", cluster.nodes)
            await redis.set(f"{tag}:k", "second")
            await fail_over(cluster.nodes, second)
            await redis.set(f"{tag}:k", "first again")
            await then(cluster, second)

            async with stays.client.pubsub() as listener:
                await listener.subscribe(f"{tag}:c")
                await listener.get_message(timeout=5)
                async with asyncio.timeout(10):
                    await connection.publish(f"{tag}:c", "hello")
                assert await listener.get_message(timeout=5)


@asynccontextmanager
async def subscribed_before_a_failover() -> AsyncGenerator[
    tuple[Subscription, str, Cluster, Node], None
]:
    """A subscription on a primary that has since become a replica, after a
    command found the new primary.  Also the channel, the cluster, and the new
    primary.  The second of the cluster's nodes is on another shard."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        [(slot, _)] = await old.slot_ranges()
        channel = f"{{{docket_name_on([(slot, slot + 1000)])}}}:c"
        async with (
            RedisConnection(f"redis+cluster://localhost:{stays.port}") as connection,
            connection.client() as redis,
            connection.subscription(channels=[channel]) as subscription,
        ):
            await fail_over(cluster.nodes, old)
            await redis.set(f"{channel}:k", "after")
            port = await stays.primary_port_for_slot(slot)
            new = next(node for node in cluster.nodes if node.port == port)
            yield subscription, channel, cluster, new


async def subscribers(node: Node, channel: str) -> int:
    [(_, count)] = await node.client.pubsub_numsub(channel)
    return count


async def test_no_message_is_missed_while_a_subscription_moves():
    async with subscribed_before_a_failover() as (subscription, channel, cluster, new):
        sent = [str(number).encode() for number in range(400)]

        async def publish() -> None:
            for message in sent:
                await cluster.nodes[1].client.publish(channel, message)
                await asyncio.sleep(0.005)

        publishing = asyncio.create_task(publish())
        received: set[bytes] = set()
        async with asyncio.timeout(20):
            while not received.issuperset(sent):
                # Short enough to end between two messages
                if message := await subscription.get_message(timeout=0.002):
                    received.add(message["data"])
        await publishing

        assert await subscribers(new, channel) == 1
        assert await subscribers(cluster.nodes[0], channel) == 0


async def test_a_subscription_stays_until_the_new_primary_answers(
    monkeypatch: pytest.MonkeyPatch,
):
    # A move that failed tries again after this many seconds.
    monkeypatch.setattr("docket._redis_cluster.CONNECT_TIMEOUT", 1.0)
    async with subscribed_before_a_failover() as (subscription, channel, cluster, new):
        await new.client.execute_command("CLIENT", "PAUSE", 2_000, "ALL")

        # The read after this one finds the message that came during the try.
        await subscription.get_message(timeout=0.1)
        await cluster.nodes[1].client.publish(channel, "hello")
        assert await subscription.get_message(timeout=5)

        async def moved() -> bool:
            await subscription.get_message(timeout=0.1)
            return await subscribers(new, channel) == 1

        await wait_for(moved, timeout=30, description="the subscription to move")


async def read_for(subscription: Subscription, seconds: float) -> None:
    end = asyncio.get_running_loop().time() + seconds
    while asyncio.get_running_loop().time() < end:
        await subscription.get_message(timeout=0.1)


async def test_a_subscription_stays_while_the_new_primary_refuses_it(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
):
    # A move that failed tries again after this many seconds.
    monkeypatch.setattr("docket._redis_cluster.CONNECT_TIMEOUT", 1.0)
    caplog.set_level(logging.INFO, logger="docket._redis_cluster")
    async with subscribed_before_a_failover() as (subscription, channel, cluster, new):
        await new.client.execute_command("ACL", "SETUSER", "default", "-subscribe")
        await read_for(subscription, 2.5)
        await cluster.nodes[1].client.publish(channel, "hello")
        assert await subscription.get_message(timeout=5)

        await new.client.execute_command("ACL", "SETUSER", "default", "+subscribe")

        async def moved() -> bool:
            await subscription.get_message(timeout=0.1)
            return await subscribers(new, channel) == 1

        await wait_for(moved, timeout=30, description="the subscription to move")

    logged = [(log.levelname, log.getMessage()) for log in caplog.records]
    assert [level for level, message in logged if "move" in message] == [
        "WARNING",
        "INFO",
    ]


async def test_a_failed_move_leaves_out_the_arguments_that_redis_repeats(
    caplog: pytest.LogCaptureFixture,
):
    """A server without HELLO repeats its arguments in the error, and with a
    credential provider those are the username and password."""
    async with subscribed_before_a_failover() as (subscription, *_):

        @asynccontextmanager
        async def refused(channel: str | None) -> AsyncGenerator[Any, None]:
            raise ResponseError(
                "unknown command 'HELLO', with args beginning with: "
                "'3' 'AUTH' 'bob' 'secret' "
            )
            yield

        subscription._open_pubsub = refused  # ty: ignore[missing-attribute]
        await subscription.get_message(timeout=0.1)

    [warning] = [
        log.getMessage() for log in caplog.records if "move" in log.getMessage()
    ]
    assert warning.endswith(": unknown command 'HELLO'")


async def test_a_move_reads_the_old_node_until_the_overlap_ends(
    monkeypatch: pytest.MonkeyPatch,
):
    """A read can end at once with None after it takes a health-check pong,
    and a message can reach the old node after that."""
    async with subscribed_before_a_failover() as (subscription, channel, _, new):
        old = subscription._pubsub
        late = {"type": "message", "pattern": None, "channel": channel.encode()}
        replies: list[dict[str, Any] | None] = [None, {**late, "data": b"late"}]
        get_message = old.get_message

        async def pong_then_late(*args: Any, **kwargs: Any) -> Any:
            # Only while the move reads the old node
            if subscription._pubsub is not old and replies:
                return replies.pop(0)
            return await get_message(*args, **kwargs)

        monkeypatch.setattr(old, "get_message", pong_then_late)
        assert await subscription.get_message(timeout=0.1) is None
        assert await subscribers(new, channel) == 1

        message = await subscription.get_message(timeout=1)
        assert message is not None and message["data"] == b"late"


async def test_a_listener_with_no_known_owner_moves(monkeypatch: pytest.MonkeyPatch):
    """The slot's owner left and the first topology read fails, so the
    subscription opens at the URL's address.  A command then finds the new
    owner."""
    read_pubsub_topology = DocketRedisCluster.read_pubsub_topology
    reads = 0

    async def fails_first(cluster: DocketRedisCluster, channel: str) -> None:
        nonlocal reads
        reads += 1
        if reads == 1:
            raise ConnectionError("The first topology read fails")
        await read_pubsub_topology(cluster, channel)

    monkeypatch.setattr(DocketRedisCluster, "read_pubsub_topology", fails_first)
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, url_node = cluster.nodes[:2]
        [(slot, _)] = await old.slot_ranges()
        channel = f"{{{docket_name_on([(slot, slot + 1000)])}}}:c"
        async with (
            RedisConnection(f"redis+cluster://localhost:{url_node.port}") as connection,
            connection.client() as redis,
        ):
            await fail_over(cluster.nodes, old)
            await old.shut_down()
            port = await url_node.primary_port_for_slot(slot)
            new = next(node for node in cluster.nodes if node.port == port)

            async with connection.subscription(channels=[channel]) as subscription:
                assert await subscribers(url_node, channel) == 1
                await redis.set(f"{channel}:k", "after")

                async def moved() -> bool:
                    await subscription.get_message(timeout=0.1)
                    return await subscribers(new, channel) == 1

                await wait_for(moved, timeout=30, description="the listener to move")
                assert await subscribers(url_node, channel) == 0


async def cut_off(nodes: list[Node], old: Node) -> None:
    """Separate ``old`` from the cluster while its replica takes over.  It
    still answers clients, and names only itself and its own slots."""
    old_id = await old.node_id()
    [line] = await old.client.execute_command("CLUSTER", "REPLICAS", old_id)
    port = int(line.split()[1].split(b"@")[0].split(b":")[1])
    others = [node for node in nodes if node is not old]
    new = next(node for node in others if node.port == port)
    [(slot, _)] = await old.slot_ranges()

    # Redis puts the IDs of the nodes it has forgotten in each ping it sends,
    # and a node that receives them forgets those nodes for a minute.  One
    # transaction forgets every other node before ``old`` pings any of them.
    other_ids = [await node.node_id() for node in others]
    async with old.client.pipeline(transaction=True) as pipeline:
        for node_id in other_ids:
            pipeline.execute_command("CLUSTER", "FORGET", node_id)
        await pipeline.execute()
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


async def test_first_add_reaches_the_cluster_after_its_primary_is_cut_off():
    later = datetime.now(timezone.utc) + timedelta(hours=1)
    async with own_cluster(nodes=6, replicas=1) as cluster:
        stays, old = cluster.nodes[:2]
        name = docket_name_on(await old.slot_ranges())
        async with Docket(
            name=name, url=f"redis+cluster://localhost:{stays.port}"
        ) as docket:
            await docket.add(task, when=later, key="before")()
            await cut_off(cluster.nodes, old)

            await docket.add(task, when=later, key="after")()

            assert "after" in [e.key for e in (await docket.snapshot()).future]
