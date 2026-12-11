"""Where a subscription opens on a Redis Cluster, and how it finds a node when
the cluster's nodes leave, stop answering, or are replaced.

A Redis Cluster relays each PUBLISH to all of its nodes, so a subscription on
any live node hears every message.  These tests start clusters of their own,
because they shut nodes down.  They run only on the cluster legs.
"""

import asyncio
import logging

import pytest
from redis.asyncio import Redis
from redis.asyncio.cluster import RedisCluster
from redis.exceptions import ConnectionError, RedisClusterException, RedisError

from docket._redis import RedisConnection
from docket._redis_cluster import RECENT_READ
from docket._subscription import Subscription
from tests._own_cluster import (
    Node,
    docket_name_on,
    fail_over,
    forwarder,
    needs_own_cluster,
    own_cluster,
    replace_primary,
    wait_for,
)
from tests._rotating_provider import RotatingProvider
from tests.conftest import wait_until
from tests.test_credential_rotation import Admin, User, subscribed_as

pytestmark = [needs_own_cluster, pytest.mark.timeout(180)]


@pytest.fixture(autouse=True)
def node_limit(monkeypatch: pytest.MonkeyPatch) -> float:
    """Shorten the time docket allows a node, which these tests wait out."""
    limit = 2.0
    monkeypatch.setattr("docket._redis_cluster.CONNECT_TIMEOUT", limit)
    return limit


async def assert_hears(subscription: Subscription, node: Node, channel: str) -> None:
    await node.client.publish(channel, "hello")
    message = await subscription.get_message(timeout=5)
    assert message is not None
    assert message["data"] == b"hello"


async def test_subscribes_again_after_every_node_is_replaced_behind_the_url():
    """The nodes the client discovered stop answering without closing a
    connection, and the URL's address now leads to their replacements."""
    async with (
        own_cluster(nodes=1, replicas=0) as first,
        own_cluster(nodes=1, replicas=0) as second,
        forwarder(first.nodes[0].port) as address,
        RedisConnection(f"redis+cluster://localhost:{address.port}") as connection,
    ):
        async with connection.subscription(channels=["{a}:c"]) as subscription:
            await assert_hears(subscription, first.nodes[0], "{a}:c")

        address.target_port = second.nodes[0].port
        await first.pause()

        async with asyncio.timeout(20):
            async with connection.subscription(channels=["{a}:c"]) as subscription:
                await assert_hears(subscription, second.nodes[0], "{a}:c")


async def test_subscribes_while_one_node_accepts_connections_and_never_answers(
    node_limit: float,
):
    """The slot's owner fails over and then stops answering.  The subscription
    tries it, gives up on it, and opens on the new owner.  The node that never
    answers is also one of the nodes asked for the topology."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old_port = await cluster.nodes[0].primary_port_for_slot(0)
        old = next(node for node in cluster.nodes if node.port == old_port)
        stays = next(node for node in cluster.nodes[:3] if node is not old)
        channel = f"{{{docket_name_on(await old.slot_ranges())}}}:c"
        url = f"redis+cluster://localhost:{stays.port}"
        async with RedisConnection(url) as connection:
            await fail_over(cluster.nodes, old)
            await old.client.execute_command("CLIENT", "PAUSE", 60_000, "ALL")

            # One limit for the first try, one for the topology, one to spare
            async with asyncio.timeout(3 * node_limit):
                async with connection.subscription(channels=[channel]) as subscription:
                    await assert_hears(subscription, stays, channel)


async def test_a_caller_with_a_short_limit_finds_the_new_owner():
    """The caller gives up on the silent owner before docket does.  Its later
    tries still reach the new owner."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old_port = await cluster.nodes[0].primary_port_for_slot(0)
        old = next(node for node in cluster.nodes if node.port == old_port)
        stays = next(node for node in cluster.nodes[:3] if node is not old)
        channel = f"{{{docket_name_on(await old.slot_ranges())}}}:c"
        url = f"redis+cluster://localhost:{stays.port}"
        async with RedisConnection(url) as connection:
            await fail_over(cluster.nodes, old)
            await old.client.execute_command("CLIENT", "PAUSE", 60_000, "ALL")

            async def subscribes() -> bool:
                async with asyncio.timeout(0.4):
                    async with connection.subscription(channels=[channel]):
                        return True

            await wait_for(subscribes, timeout=15, description="a subscription")


async def test_a_cancelled_caller_does_not_end_a_read_that_others_share():
    async with (
        own_cluster(nodes=1, replicas=0) as first,
        own_cluster(nodes=1, replicas=0) as second,
        forwarder(first.nodes[0].port) as address,
        RedisConnection(f"redis+cluster://localhost:{address.port}") as connection,
    ):
        [replacement] = second.nodes
        address.target_port = replacement.port
        # Hold back the read until one of its two callers is cancelled
        address.delay = 0.5
        await first.nodes[0].shut_down()
        before = await replacement.topology_reads()

        async def subscribe() -> None:
            async with connection.subscription(channels=["{a}:c"]) as subscription:
                await assert_hears(subscription, replacement, "{a}:c")

        starts_the_read = asyncio.create_task(subscribe())
        shares_it = asyncio.create_task(subscribe())
        await asyncio.sleep(0.25)
        starts_the_read.cancel()
        await shares_it

        assert starts_the_read.cancelled()
        assert await replacement.topology_reads() - before == 1


async def test_a_subscription_waiting_for_a_read_fails_when_the_connection_closes():
    """Closing the connection ends the read.  The subscription must not then
    open at the URL's address, where nothing would close it."""
    async with (
        own_cluster(nodes=1, replicas=0) as first,
        own_cluster(nodes=1, replicas=0) as second,
        forwarder(first.nodes[0].port) as address,
    ):
        url = f"redis+cluster://localhost:{address.port}"
        async with RedisConnection(url) as connection:
            address.target_port = second.nodes[0].port
            # Hold back the read until the connection closes
            address.delay = 0.5
            await first.nodes[0].shut_down()

            async def listen() -> None:
                async with connection.subscription(channels=["{a}:c"]) as subscription:
                    await subscription.get_message(timeout=None)

            listening = asyncio.create_task(listen())
            await asyncio.sleep(0.25)

        with pytest.raises(ConnectionError):
            await asyncio.wait_for(listening, timeout=5)


async def test_publishes_after_the_slots_owner_is_replaced():
    """The first PUBLISH after the change can fail, and it makes the next one
    go to the new owner."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        channel = f"{{{docket_name_on(await old.slot_ranges())}}}:c"
        async with RedisConnection(f"redis+cluster://localhost:{stays.port}") as c:
            await c.publish(channel, "before")
            await replace_primary(cluster.nodes, old)
            with pytest.raises(ConnectionError):
                await c.publish(channel, "lost")
            await c.publish(channel, "after")


async def test_publishes_a_batch_after_the_slots_owner_is_replaced():
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        channel = f"{{{docket_name_on(await old.slot_ranges())}}}:c"
        async with RedisConnection(f"redis+cluster://localhost:{stays.port}") as c:
            await c.publish_many([(channel, "before")])
            await replace_primary(cluster.nodes, old)
            with pytest.raises(ConnectionError):
                await c.publish_many([(channel, "lost")])
            await c.publish_many([(channel, "after")])


async def test_closes_its_connections_to_a_node_that_left_the_cluster():
    """The node is still running, so the connections would stay open."""
    async with own_cluster(nodes=6, replicas=1) as cluster:
        old, stays = cluster.nodes[:2]
        others = [node for node in cluster.nodes if node is not old]
        channel = f"{{{docket_name_on(await old.slot_ranges())}}}:c"

        async def publishers() -> int:
            clients = await old.client.client_list()
            return sum(client["cmd"] == "publish" for client in clients)

        async def no_publishers() -> bool:
            return await publishers() == 0

        async with RedisConnection(f"redis+cluster://localhost:{stays.port}") as c:
            with pytest.raises(ConnectionError):
                async with c.subscription(channels=[channel]) as subscription:
                    # The subscription has its connection, so this opens another
                    await c.publish(channel, "before")
                    assert await publishers() == 1
                    await fail_over(cluster.nodes, old)
                    old_id = await old.node_id()
                    await old.client.execute_command("CLUSTER", "RESET", "HARD")
                    for node in others:
                        await node.client.execute_command("CLUSTER", "FORGET", old_id)
                    await old.client.client_kill_filter(_type="pubsub")
                    while await subscription.get_message(timeout=5):
                        pass

            # The subscription waits only CONNECT_TIMEOUT for the topology read
            # that closes the connection, and the node drops it from its client
            # list only after it sees the close.
            await wait_for(
                no_publishers, timeout=15, description="the publisher to close"
            )


async def test_subscribes_at_the_urls_address_while_the_slots_owner_never_answers(
    node_limit: float,
):
    """The owner stops answering and no other node takes its slots, so every
    topology read still names it."""
    async with own_cluster(nodes=3, replicas=0) as cluster:
        url_node, owner, _ = cluster.nodes
        channel = f"{{{docket_name_on(await owner.slot_ranges())}}}:c"
        url = f"redis+cluster://localhost:{url_node.port}"
        async with RedisConnection(url) as connection:
            await owner.client.execute_command("CLIENT", "PAUSE", 60_000, "ALL")

            async with asyncio.timeout(3 * node_limit):
                async with connection.subscription(channels=[channel]) as subscription:
                    await assert_hears(subscription, url_node, channel)


async def test_a_listener_on_the_urls_node_moves_when_the_owner_returns(
    node_limit: float, caplog: pytest.LogCaptureFixture
):
    """The owner doesn't answer when the subscription opens, and every topology
    read still names it, so the subscription opens at the URL's address."""
    caplog.set_level(logging.INFO, logger="docket._redis_cluster")
    async with own_cluster(nodes=3, replicas=0) as cluster:
        url_node, owner, _ = cluster.nodes
        channel = f"{{{docket_name_on(await owner.slot_ranges())}}}:c"
        url = f"redis+cluster://localhost:{url_node.port}"
        async with RedisConnection(url) as connection:
            pause = 2 * node_limit
            await owner.client.execute_command(
                "CLIENT", "PAUSE", int(pause * 1000), "ALL"
            )
            async with connection.subscription(channels=[channel]) as subscription:
                assert await subscribers(url_node, channel) == 1

                async def moved() -> bool:
                    await subscription.get_message(timeout=0.1)
                    return await subscribers(owner, channel) == 1

                await wait_for(moved, timeout=30, description="the listener to move")
                await read_for(subscription, 2 * node_limit)
                assert await subscribers(url_node, channel) == 0
                await assert_hears(subscription, url_node, channel)

    moves = [log for log in caplog.records if "moved to" in log.getMessage()]
    assert len(moves) == 1


async def subscribers(node: Node, channel: str) -> int:
    [(_, count)] = await node.client.pubsub_numsub(channel)
    return count


async def read_for(subscription: Subscription, seconds: float) -> None:
    end = asyncio.get_running_loop().time() + seconds
    while asyncio.get_running_loop().time() < end:
        await subscription.get_message(timeout=0.1)


async def test_subscribes_at_the_urls_address_when_no_topology_can_be_read():
    """The only node that still answers owns no slots, so no topology read
    succeeds, but it accepts subscriptions."""
    async with (
        own_cluster(nodes=1, replicas=0) as first,
        own_cluster(nodes=1, replicas=0) as second,
        forwarder(first.nodes[0].port) as address,
        RedisConnection(f"redis+cluster://localhost:{address.port}") as connection,
    ):
        await second.nodes[0].give_up_every_slot()
        address.target_port = second.nodes[0].port
        await first.nodes[0].shut_down()

        async with connection.subscription(channels=["{a}:c"]) as subscription:
            await assert_hears(subscription, second.nodes[0], "{a}:c")


@pytest.mark.parametrize("readable", [True, False], ids=["read-succeeds", "read-fails"])
async def test_subscriptions_that_fail_together_share_one_topology_read(
    readable: bool,
):
    async with (
        own_cluster(nodes=1, replicas=0) as first,
        own_cluster(nodes=1, replicas=0) as second,
        forwarder(first.nodes[0].port) as address,
        RedisConnection(f"redis+cluster://localhost:{address.port}") as connection,
    ):
        [replacement] = second.nodes
        if not readable:
            await replacement.give_up_every_slot()
        address.target_port = replacement.port
        # Hold back the first read until every subscription has failed
        address.delay = 0.5
        await first.nodes[0].shut_down()
        before = await replacement.topology_reads()

        async def subscribe() -> None:
            async with connection.subscription(channels=["{a}:c"]):
                pass

        await asyncio.gather(*(subscribe() for _ in range(10)))

        assert await replacement.topology_reads() - before == 1


async def test_a_healthy_subscription_reads_no_topology():
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        async with RedisConnection(f"redis+cluster://localhost:{node.port}") as c:
            before = await node.topology_reads()
            async with c.subscription(channels=["{a}:c"]) as subscription:
                await assert_hears(subscription, node, "{a}:c")
            async with c.subscription(channels=["{a}:c"]) as subscription:
                await assert_hears(subscription, node, "{a}:c")
            assert await node.topology_reads() == before


async def test_a_subscription_that_breaks_later_reads_the_topology_again():
    """Subscriptions share a read only when they fail at about the same time,
    because the cluster can change again after it."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        async with RedisConnection(f"redis+cluster://localhost:{node.port}") as c:
            before = await node.topology_reads()
            with pytest.raises(ConnectionError):
                async with c.subscription(channels=["{a}:c"]) as later:
                    with pytest.raises(ConnectionError):
                        async with c.subscription(channels=["{a}:c"]) as sooner:
                            await node.client.client_kill_filter(_type="pubsub")
                            await sooner.get_message(timeout=5)
                    await asyncio.sleep(RECENT_READ * 1.5)
                    await later.get_message(timeout=5)
            assert await node.topology_reads() - before == 2


async def test_a_null_host_in_the_topology_means_the_host_that_answered():
    """Some services give each node's port and no host."""
    async with own_cluster(nodes=3, replicas=0) as cluster:
        for node in cluster.nodes:
            await node.client.config_set(
                "cluster-preferred-endpoint-type", "unknown-endpoint"
            )
        url = f"redis+cluster://localhost:{cluster.nodes[0].port}"
        async with RedisConnection(url) as connection, connection.client() as redis:
            assert isinstance(redis, RedisCluster)
            assert {node.name for node in redis.get_nodes()} == {
                f"127.0.0.1:{node.port}" for node in cluster.nodes
            }


async def test_a_wildcard_host_in_the_topology_means_the_host_that_answered():
    """A node that binds every address can announce the wildcard address."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        await node.client.config_set("cluster-announce-ip", "0.0.0.0")
        url = f"redis+cluster://localhost:{node.port}"
        async with RedisConnection(url) as connection, connection.client() as redis:
            assert isinstance(redis, RedisCluster)
            assert [n.name for n in redis.get_nodes()] == [f"127.0.0.1:{node.port}"]


async def test_subscribes_at_the_urls_address_when_the_owner_has_no_address():
    """A ``?`` in the topology means that no node knows the owner's address.
    The subscription neither tries it nor reads the topology again."""

    async def topology_reads() -> int:
        return sum([await node.topology_reads() for node in cluster.nodes])

    async with own_cluster(nodes=3, replicas=0) as cluster:
        url_node, owner, _ = cluster.nodes
        channel = f"{{{docket_name_on(await owner.slot_ranges())}}}:c"
        url = f"redis+cluster://localhost:{url_node.port}"
        async with RedisConnection(url) as connection:
            for node in cluster.nodes:
                await node.client.config_set(
                    "cluster-preferred-endpoint-type", "hostname"
                )
            with pytest.raises(ConnectionError):
                async with connection.subscription(channels=[channel]) as subscription:
                    await owner.client.client_kill_filter(_type="pubsub")
                    await subscription.get_message(timeout=5)

            before = await topology_reads()
            async with connection.subscription(channels=[channel]) as subscription:
                await assert_hears(subscription, owner, channel)
            assert await topology_reads() == before


async def test_subscribes_as_a_user_who_may_not_ask_for_key_slots():
    """Docket finds slots itself, so an ACL that denies CLUSTER KEYSLOT and
    COMMAND GETKEYS stops neither a subscription nor a stream read."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        [node] = cluster.nodes
        await node.client.acl_setuser(
            "limited",
            enabled=True,
            passwords=["+secret"],
            keys=["*"],
            channels=["*"],
            commands=["+@all", "-cluster|keyslot", "-command|getkeys"],
        )
        url = f"redis+cluster://limited:secret@localhost:{node.port}"
        async with RedisConnection(url) as connection:
            async with connection.subscription(channels=["{a}:c"]) as subscription:
                await assert_hears(subscription, node, "{a}:c")
            async with connection.client() as redis:
                assert not await redis.xread({"{a}:stream": "0"})


async def test_a_wrong_password_raises_when_connecting():
    """It is not reported as an outage, which a worker would wait out."""
    async with own_cluster(nodes=1, replicas=0) as cluster:
        url = f"redis+cluster://nobody:wrong@localhost:{cluster.nodes[0].port}"
        with pytest.raises(RedisClusterException, match="invalid username") as raised:
            await RedisConnection(url).__aenter__()
    assert not isinstance(raised.value, RedisError)


async def test_a_rotation_reaches_subscribers_while_the_urls_node_is_gone():
    """The client still has an idle connection to the node that left, and its
    AUTH there fails.  The subscriber on another node gets the new credentials."""
    old_user, new_user = User("old", "old-secret"), User("new", "new-secret")
    async with own_cluster(nodes=6, replicas=1) as cluster:
        leaves, stays = cluster.nodes[:2]
        await Admin([node.client for node in cluster.nodes]).add_user(old_user)
        await Admin([node.client for node in cluster.nodes]).add_user(new_user)
        survivors: list[Redis] = [
            node.client for node in cluster.nodes if node is not leaves
        ]
        key_that_leaves = f"{{{docket_name_on(await leaves.slot_ranges())}}}:k"
        channel = f"{{{docket_name_on(await stays.slot_ranges())}}}:c"
        provider = RotatingProvider(*old_user)
        url = f"redis+cluster://localhost:{leaves.port}"
        async with (
            RedisConnection(url, provider) as connection,
            connection.subscription(channels=[channel]) as subscription,
        ):
            async with connection.client() as redis:
                await redis.exists(key_that_leaves)
            await replace_primary(cluster.nodes, leaves)

            await provider.rotate(*new_user)

            await wait_until(
                lambda: subscribed_as(Admin(survivors), (old_user, new_user), new_user),
                description="the subscriber to authenticate as the new user",
            )
            await assert_hears(subscription, stays, channel)
