"""A Redis Cluster node that stops answering once it has accepted a connection.

The node here is a server of the test's own, so these run without a cluster.
"""

import asyncio
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager

import pytest
from redis.exceptions import RedisClusterException

from docket import Docket


async def read_command(reader: asyncio.StreamReader) -> str:
    """The name of the next command that a client sends."""
    arguments: list[bytes] = []
    for _ in range(int((await reader.readline())[1:])):
        length = int((await reader.readline())[1:])
        arguments.append((await reader.readexactly(length + 2))[:-2])
    return arguments[0].decode().upper()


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
