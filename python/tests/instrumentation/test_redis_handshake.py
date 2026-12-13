"""Errors from a Redis server that repeats the arguments of HELLO."""

import asyncio
import traceback
from collections.abc import AsyncGenerator
from contextlib import aclosing, suppress

import pytest
import redis
from docket import Docket
from docket._redis import RedisConnection
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from redis.asyncio.sentinel import MasterNotFoundError
from redis.exceptions import RedisClusterException, ResponseError
from tests._rotating_provider import RotatingProvider
from tests.test_cluster_silent_nodes import read_arguments


@pytest.fixture
async def without_hello() -> AsyncGenerator[int, None]:
    """Reject HELLO AUTH and the Sentinel daemon's AUTH, echoing their arguments."""

    async def serve(reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        state = b"*10"
        try:
            while True:
                command, *args = await read_arguments(reader)
                if command == b"HELLO" and b"AUTH" not in args:
                    state = b"%5"
                    writer.write(b"%1\r\n+proto\r\n:3\r\n")
                elif command == b"SENTINEL":
                    writer.write(b"*1\r\n" + state + primary)
                elif command == b"HELLO" or (command == b"AUTH" and b"daemon" in args):
                    writer.write(
                        b"-ERR unknown command '%s', with args beginning with: %s\r\n"
                        % (command, b" ".join(b"'%s'" % arg for arg in args))
                    )
                elif command == b"GET" and args == [b"unavailable"]:
                    writer.write(b"-ERR unavailable\r\n")
                else:
                    writer.write(b"+OK\r\n")
        except (ValueError, OSError, asyncio.IncompleteReadError):
            pass
        finally:
            writer.close()
            with suppress(OSError):
                await asyncio.wait_for(writer.wait_closed(), timeout=5)

    server = await asyncio.start_server(serve, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    primary = (
        b"\r\n+name\r\n+primary\r\n+ip\r\n+127.0.0.1\r\n"
        b"+port\r\n+%d\r\n+flags\r\n+master\r\n+num-other-sentinels\r\n+0\r\n" % port
    )
    async with server:
        yield port


async def task() -> None: ...


async def test_scheduling_error_and_its_span_omit_the_credentials(
    without_hello: int,
    span_exporter: InMemorySpanExporter,
    caplog: pytest.LogCaptureFixture,
):
    url = f"redis://alice:secret-token@127.0.0.1:{without_hello}?protocol=3"
    async with Docket(url=url) as docket:
        with pytest.raises(ResponseError) as raised:
            await docket.add(task)()

    assert str(raised.value) == "unknown command 'HELLO'"
    assert "secret-token" not in "".join(traceback.format_exception(raised.value))
    assert "secret-token" not in caplog.text
    [span] = [s for s in span_exporter.get_finished_spans() if s.name == "docket.add"]
    [event] = [e for e in span.events if e.name == "exception"]
    assert event.attributes
    assert event.attributes["exception.message"] == "unknown command 'HELLO'"
    assert "secret-token" not in str(event.attributes["exception.stacktrace"])


# redis-py 8.2 falls back to RESP2 on its own when no version was requested.
RESP2_QUERIES = ["?protocol=2"]
RESP2_QUERIES += (
    [""] if tuple(map(int, redis.__version__.split(".")[:2])) >= (8, 2) else []
)


@pytest.mark.parametrize("query", RESP2_QUERIES)
async def test_resp2_works_when_explicit_or_after_fallback(
    without_hello: int, query: str
):
    url = f"redis://alice:secret-token@127.0.0.1:{without_hello}{query}"
    async with RedisConnection(url) as connection, connection.client() as client:
        assert await client.get("key") == b"OK"


async def test_other_redis_errors_keep_their_message(without_hello: int):
    url = f"redis://127.0.0.1:{without_hello}?protocol=3"
    async with RedisConnection(url) as connection, connection.client() as client:
        with pytest.raises(ResponseError, match="^unavailable$"):
            await client.get("unavailable")


async def test_the_master_discovered_through_sentinel_omits_the_credentials(
    without_hello: int,
):
    url = f"redis+sentinel://alice:secret-token@127.0.0.1:{without_hello}/primary?protocol=3"
    async with RedisConnection(url) as connection, connection.client() as client:
        with pytest.raises(ResponseError) as raised:
            await client.get("key")

    assert str(raised.value) == "unknown command 'HELLO'"


async def test_sentinel_discovery_omits_the_daemons_credentials(without_hello: int):
    url = (
        f"redis+sentinel://127.0.0.1:{without_hello}/primary"
        "?sentinel_username=daemon&sentinel_password=secret-token"
    )
    async with RedisConnection(url) as connection, connection.client() as client:
        # redis-py 8.2 reports the errors of every Sentinel it tried together.
        with pytest.raises((ResponseError, MasterNotFoundError)) as raised:
            await client.get("key")

    assert "secret-token" not in "".join(traceback.format_exception(raised.value))


async def test_the_cluster_topology_error_omits_the_credentials(without_hello: int):
    url = f"redis+cluster://alice:secret-token@127.0.0.1:{without_hello}?protocol=3"
    with pytest.raises(RedisClusterException) as raised:
        await RedisConnection(url).__aenter__()

    chain = "".join(traceback.format_exception(raised.value))
    assert "unknown command 'HELLO'" in chain
    assert "secret-token" not in chain


async def test_the_cluster_subscriber_omits_the_credentials(without_hello: int):
    provider = RotatingProvider("alice", "secret-token")
    connection = RedisConnection("redis+cluster://localhost?protocol=2", provider)
    async with aclosing(
        connection._create_node_pool("127.0.0.1", without_hello)
    ) as pool:
        with pytest.raises(ResponseError) as raised:
            await pool.get_connection()

    assert str(raised.value) == "unknown command 'HELLO'"
