"""How DocketRedisCluster routes stream reads, which nodes it asks for the
topology, and which errors it reports as outages.  These tests need no server:
routing happens before redis-py connects, and nothing listens on the ports."""

import inspect
from collections.abc import AsyncGenerator
from typing import Any
from unittest.mock import AsyncMock, Mock

import pytest
from redis.asyncio.cluster import ClusterNode
from redis.cluster import REPLICA
from redis.crc import key_slot
from redis.exceptions import (
    ConnectionError,
    MovedError,
    RedisClusterException,
    RedisError,
    SlotNotCoveredError,
)

from docket._redis_cluster import (
    ClusterUnavailableError,
    DocketRedisCluster,
    PubSubNodes,
    as_outage,
    stream_keys,
)
from docket._redis_cluster_subscription import ClusterSubscription
from docket._redis_cluster_topology import Slots
from docket._redis_credentials import Rotation
from tests.test_subscription import YIELDED, ScriptedPubSub, opened, reply


@pytest.mark.parametrize(
    ("command", "args", "keys"),
    [
        ("XREAD", ("STREAMS", "a", "0"), ["a"]),
        (
            "xread",
            ("COUNT", 5, "BLOCK", 100, "streams", "a", "b", "0", "$"),
            ["a", "b"],
        ),
        ("XREAD", (b"STREAMS", b"a", b"0"), [b"a"]),
        ("XREADGROUP", ("GROUP", "g", "c", "STREAMS", "a", ">"), ["a"]),
        # A group or consumer named STREAMS is not the keyword
        (
            "XREADGROUP",
            ("GROUP", "STREAMS", "STREAMS", "COUNT", 1, "STREAMS", "a", ">"),
            ["a"],
        ),
        ("XREAD", ("COUNT", 5), None),
        ("XREAD", ("STREAMS",), None),
        ("XREAD", ("STREAMS", "a", "b", "0"), None),
        ("GET", ("a",), None),
    ],
)
def test_stream_keys(command: str, args: tuple[Any, ...], keys: list[Any] | None):
    assert stream_keys(command, args) == keys


@pytest.fixture
async def cluster() -> AsyncGenerator[DocketRedisCluster, None]:
    # Nothing listens on this port; routing never connects.
    client = DocketRedisCluster(host="localhost", port=1)
    try:
        yield client
    finally:
        await client.aclose()


async def test_idle_waiters_share_one_owner_check_per_slot(
    cluster: DocketRedisCluster, monkeypatch: pytest.MonkeyPatch
):
    exists = AsyncMock(return_value=0)
    monkeypatch.setattr(DocketRedisCluster, "exists", exists)
    nodes = PubSubNodes(cluster, Mock(), Rotation())

    async def listen(channel: str) -> None:
        pubsub = ScriptedPubSub(
            [reply("subscribe", 1), YIELDED, reply("message", b"ok")]
        )
        async with ClusterSubscription(
            nodes, lambda _: opened(pubsub), channels=[channel]
        ) as subscription:
            assert await anext(subscription.listen()) == reply("message", b"ok")

    await listen("{orders}:state:one")
    await listen("{orders}:progress:two")
    await listen("{invoices}:state:three")
    assert [call.args for call in exists.await_args_list] == [
        ("{orders}:state:one",),
        ("{invoices}:state:three",),
    ]


async def test_stream_reads_route_by_their_keys(cluster: DocketRedisCluster):
    expected = key_slot(b"{docket}")
    assert (
        await cluster._determine_slot(
            "XREAD", "BLOCK", 10, "STREAMS", "{docket}:strikes", "0-0"
        )
        == expected
    )
    assert (
        await cluster._determine_slot(
            "XREADGROUP", "GROUP", "g", "c", "STREAMS", "{docket}:stream", ">"
        )
        == expected
    )


async def test_stream_reads_across_slots_are_refused(cluster: DocketRedisCluster):
    with pytest.raises(RedisClusterException, match="same key slot"):
        await cluster._determine_slot("XREAD", "STREAMS", "{a}:x", "{b}:y", "0", "0")


async def test_other_commands_route_through_redis_py(cluster: DocketRedisCluster):
    # redis-py reads EVALSHA's keys from its arguments, without a node
    assert await cluster._determine_slot("EVALSHA", "sha", 1, "{docket}:x") == (
        key_slot(b"{docket}")
    )


async def test_a_topology_read_asks_every_known_node_and_the_urls_address(
    cluster: DocketRedisCluster,
):
    """The URL's address may be a discovery endpoint that CLUSTER SLOTS never
    lists, and redis-py 7 and earlier take a node off the startup nodes after
    an error on it.  Each read starts again from every node the client knows,
    replicas included, and a failed read removes none of them."""
    manager = cluster.nodes_manager
    replica = ClusterNode("127.0.0.1", 2, REPLICA, **manager.connection_kwargs)
    manager.nodes_cache[replica.name] = replica
    with pytest.raises(RedisClusterException, match="cannot be connected"):
        await cluster.initialize()
    manager.startup_nodes.clear()

    with pytest.raises(RedisClusterException, match="cannot be connected"):
        await cluster.initialize()

    assert set(manager.startup_nodes) == {"127.0.0.1:1", "127.0.0.1:2"}


async def test_a_pubsub_topology_read_that_no_node_answers_changes_nothing(
    cluster: DocketRedisCluster,
):
    before = cluster.pubsub_slots
    with pytest.raises(ConnectionError, match="named a primary for slot"):
        await cluster.read_pubsub_topology("{docket}:c")
    assert cluster.pubsub_slots is before


async def test_pubsub_uses_a_topology_that_the_client_reads_later(
    cluster: DocketRedisCluster,
):
    """After a failover that a command finds, a publish goes to the new owner."""
    assert cluster.pubsub_slots == {}
    # redis-py replaces the dictionary each time it reads the topology.
    cluster.nodes_manager.slots_cache = {0: [ClusterNode("127.0.0.1", 2)]}
    assert cluster.pubsub_slots == {0: [ClusterNode("127.0.0.1", 2)]}


async def answer(nodes: object, slot: int, within: float, listed: object) -> Slots:
    return {slot: [ClusterNode("127.0.0.1", 2)]}


async def test_pubsub_uses_whichever_learned_about_a_slot_last(
    cluster: DocketRedisCluster, monkeypatch: pytest.MonkeyPatch
):
    """The client and pub/sub each read the topology for themselves, and the
    client also changes one slot when a command finds that it has moved."""
    monkeypatch.setattr("docket._redis_cluster.read_slots", answer)
    slot = cluster.keyslot("{docket}:c")
    cluster.nodes_manager.slots_cache = {slot: [ClusterNode("127.0.0.1", 1)]}
    assert cluster.pubsub_primary(slot) == ClusterNode("127.0.0.1", 1)

    await cluster.read_pubsub_topology("{docket}:c")
    assert cluster.pubsub_primary(slot) == ClusterNode("127.0.0.1", 2)

    await follow_a_moved_reply(cluster, slot, 3)
    assert cluster.pubsub_primary(slot) == ClusterNode("127.0.0.1", 3)

    await cluster.read_pubsub_topology("{docket}:c")
    assert cluster.pubsub_primary(slot) == ClusterNode("127.0.0.1", 2)


async def follow_a_moved_reply(
    cluster: DocketRedisCluster, slot: int, port: int
) -> None:
    """Apply a MOVED reply through the method of the installed redis-py's
    ``NodesManager`` that ``watch_moves`` wraps."""
    error = MovedError(f"{slot} 127.0.0.1:{port}")
    manager: Any = cluster.nodes_manager
    if "move_slot" not in dir(manager):  # pragma: no cover - redis-py 7.1 and earlier
        manager._moved_exception = error
        manager._update_moved_slots()
    # redis-py 8.0 and later
    elif inspect.iscoroutinefunction(manager.move_slot):  # pragma: no cover
        await manager.move_slot(error)
    else:  # pragma: no cover - redis-py 7.2 to 7.4
        manager.move_slot(error)


async def test_pubsub_follows_a_slot_that_commands_found_moved_away_and_back(
    cluster: DocketRedisCluster, monkeypatch: pytest.MonkeyPatch
):
    """Pub/sub reads the topology while the slot is on its second primary.
    Commands then find it there and back on the first, with no publish or
    subscription between the two moves."""
    monkeypatch.setattr("docket._redis_cluster.read_slots", answer)
    slot = cluster.keyslot("{docket}:c")
    cluster.nodes_manager.slots_cache = {slot: [ClusterNode("127.0.0.1", 1)]}
    await cluster.read_pubsub_topology("{docket}:c")

    await follow_a_moved_reply(cluster, slot, 2)
    await follow_a_moved_reply(cluster, slot, 1)

    assert cluster.pubsub_primary(slot) == ClusterNode("127.0.0.1", 1)


async def test_pubsub_follows_a_promotion_that_a_command_found_for_another_slot(
    cluster: DocketRedisCluster, monkeypatch: pytest.MonkeyPatch
):
    """redis-py gives every slot of a range one shared list of nodes, and a
    MOVED reply that names the slot's replica promotes it in that list, so the
    move reaches each slot of the range at once."""
    first = cluster.keyslot("{docket}:c")
    second = cluster.keyslot("{other}:c")
    manager = cluster.nodes_manager
    replica = ClusterNode("127.0.0.1", 2, REPLICA, **manager.connection_kwargs)
    manager.nodes_cache[replica.name] = replica
    shared = [ClusterNode("127.0.0.1", 1), replica]
    manager.slots_cache = {first: shared, second: shared}

    async def both_on_the_primary(
        nodes: object, slot: int, within: float, listed: object
    ) -> Slots:
        return {
            first: [ClusterNode("127.0.0.1", 1)],
            second: [ClusterNode("127.0.0.1", 1)],
        }

    monkeypatch.setattr("docket._redis_cluster.read_slots", both_on_the_primary)
    await cluster.read_pubsub_topology("{docket}:c")

    await follow_a_moved_reply(cluster, first, 2)

    assert cluster.pubsub_primary(second) == replica


async def test_a_second_command_that_finds_the_same_move_changes_nothing(
    cluster: DocketRedisCluster,
):
    """Two commands sent to the old primary each get a MOVED reply, and the
    second one's names the primary that the first one's already applied."""
    slot = cluster.keyslot("{docket}:c")
    cluster.nodes_manager.slots_cache = {slot: [ClusterNode("127.0.0.1", 1)]}
    await follow_a_moved_reply(cluster, slot, 2)
    before = cluster.pubsub_slots

    await follow_a_moved_reply(cluster, slot, 2)

    assert cluster.pubsub_slots is before


async def test_pubsub_follows_a_slot_that_moved_away_and_back_during_its_read(
    cluster: DocketRedisCluster, monkeypatch: pytest.MonkeyPatch
):
    """The reply names the second primary, and commands find the slot there
    and back on the first while the read is in flight."""
    slot = cluster.keyslot("{docket}:c")
    cluster.nodes_manager.slots_cache = {slot: [ClusterNode("127.0.0.1", 1)]}

    async def moves_during_the_read(
        nodes: object, slot: int, within: float, listed: object
    ) -> Slots:
        await follow_a_moved_reply(cluster, slot, 2)
        await follow_a_moved_reply(cluster, slot, 1)
        return {slot: [ClusterNode("127.0.0.1", 2)]}

    monkeypatch.setattr("docket._redis_cluster.read_slots", moves_during_the_read)
    await cluster.read_pubsub_topology("{docket}:c")

    assert cluster.pubsub_primary(slot) == ClusterNode("127.0.0.1", 1)


async def test_the_client_does_not_ask_a_node_that_only_a_partial_reply_named(
    cluster: DocketRedisCluster, monkeypatch: pytest.MonkeyPatch
):
    """redis-py fails when two nodes disagree about a slot, as a node that was
    cut off does with the rest of its cluster."""
    monkeypatch.setattr("docket._redis_cluster.read_slots", answer)
    await cluster.read_pubsub_topology("{docket}:c")
    with pytest.raises(RedisClusterException, match="cannot be connected"):
        await cluster.initialize()

    assert set(cluster.nodes_manager.startup_nodes) == {"127.0.0.1:1"}


async def test_a_topology_read_starts_from_the_newest_topology(
    cluster: DocketRedisCluster,
):
    """The URL's address can lead to a node that has left the cluster since."""
    newest = {0: [ClusterNode("127.0.0.1", 2)]}
    cluster.nodes_manager.slots_cache = newest
    with pytest.raises(RedisClusterException, match="cannot be connected"):
        await cluster.initialize()

    assert list(cluster.nodes_manager.startup_nodes) == ["127.0.0.1:2", "127.0.0.1:1"]


async def test_an_unreachable_cluster_raises_redis_pys_own_error_at_first(
    cluster: DocketRedisCluster,
):
    """Until the client has connected, the URL may be wrong, so the failure is
    not reported as an outage for the caller to wait out."""
    with pytest.raises(RedisClusterException) as raised:
        await cluster.initialize()
    assert not isinstance(raised.value, RedisError)


async def test_a_command_that_reaches_no_node_raises_an_outage(
    cluster: DocketRedisCluster,
):
    with pytest.raises(ClusterUnavailableError, match="cannot be connected"):
        await cluster.get("{docket}:x")


def caused_by(cause: Exception) -> RedisClusterException:
    error = RedisClusterException("Redis Cluster cannot be connected")
    error.__cause__ = cause
    return error


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(caused_by(ConnectionError("refused")), id="unreachable"),
        pytest.param(SlotNotCoveredError("Slot 1 is not covered"), id="slot"),
    ],
)
def test_an_outage_is_a_redis_error_and_a_cluster_exception(
    error: RedisClusterException,
):
    outage = as_outage(error)
    assert isinstance(outage, ConnectionError)
    assert isinstance(outage, RedisClusterException)
    assert outage.__cause__ is error


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(RedisClusterException("same key slot"), id="command"),
        pytest.param(ClusterUnavailableError("no topology"), id="already-an-outage"),
    ],
)
def test_other_cluster_exceptions_are_left_alone(error: RedisClusterException):
    assert as_outage(error) is error
