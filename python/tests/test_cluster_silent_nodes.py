"""A Redis Cluster node that stops answering once it has accepted a connection.

The node here is a server of the test's own, so these run without a cluster.
"""

import asyncio
import time
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

import pytest
from redis.asyncio.cluster import ClusterNode
from redis.exceptions import RedisClusterException, TimeoutError

from docket import Docket
from docket._redis_cluster import DocketRedisCluster
from docket._redis_cluster_topology import TopologyNode


async def read_command(reader: asyncio.StreamReader) -> str:
    """The name of the next command that a client sends."""
    return (await read_arguments(reader))[0].decode().upper()


async def read_arguments(reader: asyncio.StreamReader) -> list[bytes]:
    """The next command and its arguments, as a RESP array of bulk strings."""
    arguments: list[bytes] = []
    for _ in range(int((await reader.readline())[1:])):
        length = int((await reader.readline())[1:])
        arguments.append((await reader.readexactly(length + 2))[:-2])
    return arguments


@asynccontextmanager
async def silent_at(command: str) -> AsyncGenerator[int, None]:
    """The port of a node that owns every slot, accepts the handshake, and
    stops answering a connection that sends ``command``."""

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        try:
            while (name := await read_command(reader)) != command:
                writer.write(replies.get(name, b"+OK\r\n"))
            await reader.read()
        except (ValueError, OSError, asyncio.IncompleteReadError):  # pragma: no cover
            pass
        finally:
            writer.close()

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    topology = (
        b"*1\r\n*3\r\n:0\r\n:16383\r\n*3\r\n$9\r\n127.0.0.1\r\n:%d\r\n$2\r\nid\r\n"
    )
    replies = {"HELLO": b"%1\r\n+proto\r\n:3\r\n", "CLUSTER": topology % port}
    async with server:
        yield port


@pytest.mark.parametrize("command", ["CLUSTER", "COMMAND"])
async def test_a_cluster_connect_ends_when_a_node_goes_silent_after_the_handshake(
    command: str, make_docket_name: Callable[[], str], monkeypatch: pytest.MonkeyPatch
):
    """To connect, redis-py sends CLUSTER SLOTS and then COMMAND."""
    monkeypatch.setattr("docket._redis_cluster.CONNECT_TIMEOUT", 0.5)
    async with silent_at(command) as port:
        url = f"redis+cluster://127.0.0.1:{port}"
        docket = Docket(name=make_docket_name(), url=url)
        with pytest.raises(RedisClusterException):
            await asyncio.wait_for(docket.__aenter__(), timeout=8)


@asynccontextmanager
async def asked_for_the_topology(
    port: int, limit: float
) -> AsyncGenerator[TopologyNode, None]:
    """The node at ``port``, as the cluster client asks it for the topology
    when each node may take ``limit`` seconds."""
    cluster = DocketRedisCluster(host="127.0.0.1", port=port)
    try:
        known = {"node": ClusterNode("127.0.0.1", port)}
        [node] = cluster._to_ask(known, limit).values()
        yield node
    finally:
        await cluster.aclose()


def is_open(node: TopologyNode) -> bool:
    return any(connection.is_connected for connection in node._connections)


@pytest.mark.parametrize("command", ["CLIENT", "CLUSTER"])
async def test_a_topology_read_ends_at_its_limit_when_a_node_goes_silent(
    command: str,
):
    """Every redis-py version sends CLIENT SETINFO as it connects."""
    async with silent_at(command) as port:
        async with asked_for_the_topology(port, limit=0.5) as node:
            started = time.monotonic()
            with pytest.raises(TimeoutError, match=f"Timeout reading from .*:{port}$"):
                await node.slots()
            waited = time.monotonic() - started

            assert 0.4 <= waited < 5
            assert not is_open(node)


async def steps(count: int) -> None:
    """Let the event loop run ``count`` times."""
    for _ in range(count):
        await asyncio.sleep(0)


@pytest.mark.parametrize("delay", range(40))
async def test_a_cancel_reaches_a_topology_read_at_any_step(delay: int):
    """A worker stops on SIGTERM by cancelling its task, so a cancel must
    reach every read that the task waits on.  The read's handshake and its
    command take about 30 steps of the event loop, and each case here cancels
    the read after one more of them."""
    async with silent_at("CLUSTER") as port:
        async with asked_for_the_topology(port, limit=1.0) as node:
            reading = asyncio.create_task(node.slots())
            await steps(delay)
            reading.cancel()

            with pytest.raises(asyncio.CancelledError):
                await reading
            assert not is_open(node)
