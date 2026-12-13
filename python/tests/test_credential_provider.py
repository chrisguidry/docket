"""A redis-py CredentialProvider in place of credentials in the URL.

The first tests only build pools and clients, which redis-py does lazily, so
they need no Redis.  The last two authenticate against a real, standalone Redis.
"""

import asyncio
import socket
from typing import Any, Callable

import pytest
from redis.asyncio.connection import Connection
from redis.auth.token import SimpleToken
from redis.credentials import CredentialProvider, StreamingCredentialProvider
from redis.event import (
    AfterPubSubConnectionInstantiationEvent,
    ClientType,
    EventDispatcher,
)
from redis.exceptions import AuthenticationError, ConnectionError

from docket import Docket, Worker
from docket._redis import RedisConnection
from docket._redis_connection import docket_connection
from docket._redis_credentials import ReauthenticatingPool, WithoutPubSubReauth
from tests._container import ACLCredentials
from tests.conftest import skip_cluster, skip_memory


class StreamingProvider(StreamingCredentialProvider):
    """Records the re-auth callbacks redis-py registers for rotating tokens."""

    def __init__(self) -> None:
        self.callbacks: list[Callable[[Any], Any]] = []

    def get_credentials(self) -> tuple[str, str]:
        raise NotImplementedError  # pragma: no cover

    def on_next(self, callback: Callable[[Any], Any]) -> None:
        self.callbacks.append(callback)

    def on_error(self, callback: Callable[[Exception], Any]) -> None:
        pass

    def is_streaming(self) -> bool:
        return True  # pragma: no cover


class CountingProvider(CredentialProvider):
    """Only used by the real-Redis legs below."""

    def __init__(self, username: str, password: str) -> None:  # pragma: no cover
        self.credentials = (username, password)
        self.calls = 0

    async def get_credentials_async(self) -> tuple[str, str]:  # pragma: no cover
        self.calls += 1
        return self.credentials


async def test_standalone_pools_and_clients_get_the_provider():
    """Both pools carry the provider, and docket registers one re-auth callback
    with it, however many clients it opens on those pools."""
    provider = StreamingProvider()
    async with RedisConnection("redis://localhost:6379/0", provider) as connection:
        assert connection._connection_pool is not None
        assert connection._pubsub_pool is not None
        assert (
            connection._connection_pool.connection_kwargs["credential_provider"]
            is provider
        )
        assert (
            connection._pubsub_pool.connection_kwargs["credential_provider"] is provider
        )
        assert len(provider.callbacks) == 1

        async with connection.pubsub():
            pass
        assert len(provider.callbacks) == 1


async def test_pubsub_adds_no_reauth_callbacks():
    """The provider keeps every callback it is given, so a callback for each
    pubsub() call is a leak: get_result(), progress, and concurrency limits all
    open pub/sub."""
    provider = StreamingProvider()
    async with RedisConnection("redis://localhost:6379/0", provider) as connection:
        async with connection.pubsub():
            pass
        registered = len(provider.callbacks)

        for _ in range(10):
            async with connection.pubsub():
                pass

        assert len(provider.callbacks) == registered


@pytest.mark.parametrize(
    ("dispatcher", "registrations"),
    [
        pytest.param(EventDispatcher, 1, id="redis-py"),
        pytest.param(WithoutPubSubReauth, 0, id="docket"),
    ],
)
async def test_subscribing_registers_nothing_with_the_provider(
    dispatcher: type[EventDispatcher], registrations: int
):
    """redis-py registers a re-auth callback with the provider each time a
    RESP3 subscriber connects, which would take the refreshes away from
    docket's Rotation.  docket's pub/sub clients dispatch without it."""
    provider = StreamingProvider()
    connection = Connection(credential_provider=provider, protocol=3)
    event = AfterPubSubConnectionInstantiationEvent(
        connection, None, ClientType.ASYNC, asyncio.Lock()
    )

    dispatcher().dispatch(event)

    assert len(provider.callbacks) == registrations


async def test_connections_sharing_a_provider_register_one_callback():
    """A Docket and its strike list share a provider, and a provider like
    redis-entraid's keeps only the newest callback, so they must share one."""
    provider = StreamingProvider()
    async with (
        RedisConnection("redis://localhost:6379/0", provider),
        RedisConnection("redis://localhost:6379/0", provider),
    ):
        assert len(provider.callbacks) == 1


def test_url_credentials_and_a_provider_are_refused_together():
    """redis-py refuses the combination only at the first connection, far from
    the code that made the mistake, so docket refuses it up front."""
    with pytest.raises(ValueError):
        RedisConnection("redis://user:pass@localhost:6379/0", StreamingProvider())


async def test_no_provider_leaves_the_url_credentials_alone():
    async with RedisConnection("redis://user:pass@localhost:6379/0") as connection:
        assert connection._connection_pool is not None
        kwargs = connection._connection_pool.connection_kwargs
        assert "credential_provider" not in kwargs
        assert (kwargs["username"], kwargs["password"]) == ("user", "pass")


async def test_sentinel_pool_gets_the_provider():
    provider = StreamingProvider()
    connection = RedisConnection("redis+sentinel://sentinel-a/mymaster", provider)
    pool = await connection._connection_pool_from_url()
    assert pool.connection_kwargs["credential_provider"] is provider
    await pool.aclose()


@pytest.fixture
def pool() -> ReauthenticatingPool:
    """A pool for a port where nothing listens, so any connect fails."""
    with socket.socket() as closed:
        closed.bind(("localhost", 0))
        port = closed.getsockname()[1]
    return ReauthenticatingPool(host="localhost", port=port)


async def test_a_failed_reauthentication_leaves_nothing_to_resend(
    pool: ReauthenticatingPool,
):
    """A token's AUTH that fails as the connection comes back must not be sent
    again by redis-py's listener after the connection is available."""
    connection = pool.get_available_connection()
    # A socket whose peer has gone, so the AUTH fails on a connected connection
    ours, theirs = socket.socketpair()
    theirs.close()
    connection._reader, connection._writer = await asyncio.open_connection(sock=ours)
    connection.set_re_auth_token(SimpleToken("secret", -1, -1, {"oid": "user"}))

    with pytest.raises(ConnectionError):
        await pool.release(connection)

    assert connection in pool._available_connections
    assert connection._re_auth_token is None
    assert not connection.is_connected
    await pool.aclose()


async def test_a_rotation_during_a_failed_reauthentication_leaves_nothing_to_resend(
    pool: ReauthenticatingPool, monkeypatch: pytest.MonkeyPatch
):
    """A rotation that lands while a failed re-authentication is disconnecting
    queues its token on the connection, which is still in use.  That token must
    not survive the release: redis-py's listener would send its AUTH on a
    connection another task can already check out (redis/redis-py#4433)."""
    connection = pool.get_available_connection()
    # A socket whose peer has gone, so the AUTH fails on a connected connection
    ours, theirs = socket.socketpair()
    theirs.close()
    connection._reader, connection._writer = await asyncio.open_connection(sock=ours)
    connection.set_re_auth_token(SimpleToken("secret", -1, -1, {"oid": "user"}))

    disconnect = connection.disconnect

    async def rotate_then_disconnect(nowait: bool = False) -> None:
        connection.set_re_auth_token(SimpleToken("fresh", -1, -1, {"oid": "user"}))
        await disconnect(nowait=nowait)

    monkeypatch.setattr(connection, "disconnect", rotate_then_disconnect)

    with pytest.raises(ConnectionError):
        await pool.release(connection)

    assert connection in pool._available_connections
    assert connection._re_auth_token is None
    assert not connection.is_connected
    await pool.aclose()


async def test_a_rotation_during_the_auth_read_leaves_nothing_to_resend(
    pool: ReauthenticatingPool,
):
    """A rotation that lands while the release-time AUTH is waiting for its
    reply queues its token on the connection.  When the server then closes
    the connection instead of replying, that token must not survive the
    release: redis-py's listener would send its AUTH on a connection
    another task can already check out (redis/redis-py#4433)."""
    connection = pool.get_available_connection()
    ours, theirs = socket.socketpair()
    connection._reader, connection._writer = await asyncio.open_connection(sock=ours)
    connection._parser.on_connect(connection)
    peer_reader, peer_writer = await asyncio.open_connection(sock=theirs)
    connection.set_re_auth_token(SimpleToken("secret", -1, -1, {"oid": "user"}))

    async def rotate_then_close() -> None:
        # Wait for the AUTH to reach the peer, so the rotation lands while
        # re_auth() is suspended waiting for the reply, then close instead
        # of replying.
        await peer_reader.readuntil(b"AUTH")
        await pool.re_auth_callback(SimpleToken("fresh", -1, -1, {"oid": "user"}))
        peer_writer.close()

    try:
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            tasks.create_task(rotate_then_close())
            with pytest.raises(ConnectionError):
                await pool.release(connection)

        assert connection in pool._available_connections
        assert connection._re_auth_token is None
        assert not connection.is_connected
    finally:
        peer_writer.close()
        await peer_writer.wait_closed()
        await pool.aclose()


async def test_a_closed_connection_comes_back_without_sending_its_auth(
    pool: ReauthenticatingPool,
):
    """A closed connection authenticates with the provider's current
    credentials when it next connects, so it isn't reconnected to send a
    queued AUTH.  A subscriber's connection always comes back closed."""
    connection = pool.get_available_connection()
    connection.set_re_auth_token(SimpleToken("secret", -1, -1, {"oid": "user"}))

    await pool.release(connection)

    assert connection in pool._available_connections
    assert connection._re_auth_token is None
    assert not connection.is_connected
    await pool.aclose()


async def test_a_closed_connection_waiting_for_a_rotation_stays_closed(
    pool: ReauthenticatingPool,
):
    """A refresh can still queue AUTH while release waits for the pool lock."""
    pool.connection_class = docket_connection(Connection)
    returning = pool.get_available_connection()
    started = asyncio.Event()

    async def return_connection() -> None:
        started.set()
        await pool.release(returning)

    # redis-py holds this lock while refreshing idle sockets, then queues
    # the token on connections still in use before releasing the lock.
    async with asyncio.timeout(5):
        async with pool._lock:
            release = asyncio.create_task(return_connection())
            await started.wait()
            returning.set_re_auth_token(SimpleToken("fresh", -1, -1, {"oid": "user"}))
        await release

    assert returning in pool._available_connections
    assert returning._re_auth_token is None
    assert not returning.is_connected
    await pool.aclose()


def acl_provider(acl_credentials: ACLCredentials) -> CountingProvider:
    """The test suite's ACL user, or the default user when ACLs are off (the
    default user takes any password then)."""
    return CountingProvider(  # pragma: no cover
        acl_credentials.username or "default", acl_credentials.password or "unused"
    )


@skip_memory
@skip_cluster
async def test_docket_authenticates_through_the_provider(  # pragma: no cover
    credential_less_url: str,
    acl_credentials: ACLCredentials,
    make_docket_name: Callable[[], str],
):
    provider = acl_provider(acl_credentials)

    async def add(a: int, b: int) -> int:
        return a + b

    async with Docket(
        name=make_docket_name(), url=credential_less_url, credential_provider=provider
    ) as docket:
        execution = await docket.add(add)(1, 2)
        async with Worker(docket) as worker:
            await worker.run_until_finished()
        assert await execution.get_result() == 3

    assert provider.calls > 0


@skip_memory
@skip_cluster
async def test_wrong_provider_credentials_are_refused(  # pragma: no cover
    credential_less_url: str,
):
    provider = CountingProvider("no-such-user", "wrong")
    async with RedisConnection(credential_less_url, provider) as connection:
        async with connection.client() as r:
            with pytest.raises(AuthenticationError):
                await r.exists("any-key")
