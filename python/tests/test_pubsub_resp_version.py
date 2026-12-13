"""Regression tests for the RESP version of docket's pub/sub connections.

The subscription and worker tests need a real Redis. The URL tests can
inspect a connection before it opens a socket.
"""

import asyncio
from typing import Callable, cast

import pytest
import redis
from redis._parsers import _AsyncRESP3Parser
from redis.asyncio.connection import AbstractConnection, Connection

from docket import Worker
from docket._redis import RedisConnection
from docket.docket import Docket
from tests._container import PROVIDER_ENABLED
from tests._rotating_provider import RotatingProvider
from tests.conftest import skip_cluster, skip_memory, wait_until


async def subscribed_connection(docket: Docket) -> AbstractConnection:
    async with docket._redis.pubsub() as pubsub:
        await pubsub.subscribe(docket.key("resp-version"))
        return cast(AbstractConnection, getattr(pubsub, "connection"))


@skip_memory
@pytest.mark.skipif(PROVIDER_ENABLED, reason="every connection has a provider")
async def test_pubsub_connections_speak_resp2_without_a_streaming_provider(
    docket: Docket,
):
    """Without a provider that rotates, subscribers negotiate RESP2, where a
    message is not a push reply.

    Under RESP3 every pub/sub message arrives as a push reply, and hiredis-py
    3.4.1 and earlier leak a list for each one.  Docket's subscribers listen
    for the life of a worker, so that leak has no bound.
    """
    connection = await subscribed_connection(docket)

    assert connection.protocol == 2


@skip_memory
@pytest.mark.skipif(not PROVIDER_ENABLED, reason="needs a streaming provider")
async def test_pubsub_connections_speak_resp3_with_a_streaming_provider(
    docket: Docket,
):
    """A subscribed connection can send AUTH only under RESP3, and it reads
    with redis-py's Python parser, which doesn't leak push replies."""
    connection = await subscribed_connection(docket)

    assert connection.protocol == 3
    assert type(connection._parser) is _AsyncRESP3Parser


@skip_memory
@skip_cluster
async def test_data_connections_keep_the_client_default_resp_version(docket: Docket):
    """Only pub/sub chooses its RESP version; every other command keeps
    redis-py's default.

    The data pool must not carry an explicit ``protocol`` at all: redis-py 6
    turns ``protocol=None`` into a ``HELLO None`` handshake that fails on
    every connection, which the newer versions mask by normalizing None.
    """
    assert docket._redis._connection_pool is not None
    assert "protocol" not in docket._redis._connection_pool.connection_kwargs
    connection = docket._redis._connection_pool.make_connection()

    assert connection.protocol == Connection().protocol


# redis-py 8 added ``legacy_responses``; earlier versions refuse the option.
needs_legacy_responses = pytest.mark.skipif(
    int(redis.__version__.split(".")[0]) < 8,
    reason="redis-py 8 added legacy_responses",
)
STREAM_READ_QUERIES = [
    pytest.param("protocol=3", id="resp3"),
    pytest.param("legacy_responses=false", id="unified", marks=needs_legacy_responses),
    pytest.param(
        "protocol=3&legacy_responses=false",
        id="resp3-unified",
        marks=needs_legacy_responses,
    ),
]

ran: list[str] = []


async def stream_read_task() -> None:
    ran.append("ran")


@skip_memory
@skip_cluster
@pytest.mark.parametrize("query", STREAM_READ_QUERIES)
async def test_a_worker_runs_tasks_with_the_urls_stream_reply_shape(
    redis_url: str, make_docket_name: Callable[[], str], query: str
):
    """redis-py applies the URL's protocol and legacy_responses to the data
    pool, where they change the shape of a stream read's reply."""
    ran.clear()
    async with Docket(name=make_docket_name(), url=f"{redis_url}?{query}") as docket:
        await docket.add(stream_read_task)()
        async with Worker(docket) as worker:
            await asyncio.wait_for(worker.run_until_finished(), timeout=10)

    assert ran == ["ran"]


@skip_memory
@skip_cluster
@pytest.mark.parametrize("query", STREAM_READ_QUERIES)
async def test_the_strike_monitor_reads_strikes_with_the_urls_stream_reply_shape(
    redis_url: str, make_docket_name: Callable[[], str], query: str
):
    """The strike monitor reads the strike stream with XREAD: once without
    blocking for the strikes already sent, then blocking for new ones.  Each
    strike here comes from another Docket, so only that read can apply it."""
    name = make_docket_name()
    async with Docket(name=name, url=redis_url) as writer:
        await writer.strike(None, "customer", "==", "before")
        async with Docket(name=name, url=f"{redis_url}?{query}") as reader:
            await wait_until(
                lambda: reader.strike_list.is_stricken({"customer": "before"}),
                timeout=3,
                description="the initial read to apply the strike",
            )
            await writer.strike(None, "customer", "==", "after")
            await wait_until(
                lambda: reader.strike_list.is_stricken({"customer": "after"}),
                timeout=3,
                description="the blocking read to apply the strike",
            )


@pytest.mark.parametrize(
    "url", ["redis://localhost", "redis+sentinel://localhost/master"]
)
async def test_protocol_3_in_the_url_applies_only_to_data(url: str):
    async with RedisConnection(f"{url}?protocol=3") as connection:
        assert connection._connection_pool and connection._pubsub_pool
        assert int(connection._connection_pool.make_connection().protocol) == 3
        assert connection._pubsub_pool.make_connection().protocol == 2


@pytest.mark.parametrize(
    "url", ["redis://localhost", "redis+sentinel://localhost/master"]
)
async def test_the_subscriber_can_reauthenticate_despite_protocol_2_in_the_url(
    url: str,
):
    provider = RotatingProvider("alice", "secret-token")
    async with RedisConnection(f"{url}?protocol=2", provider) as connection:
        assert connection._connection_pool and connection._pubsub_pool
        assert int(connection._connection_pool.make_connection().protocol) == 2
        subscriber = connection._pubsub_pool.make_connection()
        assert subscriber.protocol == 3
        assert type(subscriber._parser) is _AsyncRESP3Parser
