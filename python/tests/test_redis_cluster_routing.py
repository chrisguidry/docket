"""DocketRedisCluster finds the slot of XREAD and XREADGROUP from their
stream keys, without asking a node with COMMAND GETKEYS.  These tests need no
server: routing happens before redis-py connects."""

from collections.abc import AsyncGenerator
from typing import Any

import pytest
from redis.crc import key_slot
from redis.exceptions import RedisClusterException

from docket._redis_cluster import DocketRedisCluster, stream_keys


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


@pytest.mark.parametrize("refresh", ["initialize", "refresh_topology"])
async def test_a_refresh_keeps_the_urls_address(
    cluster: DocketRedisCluster, refresh: str
):
    """redis-py swaps the startup nodes for the nodes it discovers.  The URL's
    address, which may be a discovery endpoint no CLUSTER SLOTS lists, stays
    among them, even after a refresh that reached no node."""
    seeds = set(cluster.nodes_manager.startup_nodes)
    cluster.nodes_manager.startup_nodes.clear()

    with pytest.raises(RedisClusterException, match="cannot be connected"):
        await getattr(cluster, refresh)()

    assert set(cluster.nodes_manager.startup_nodes) == seeds
