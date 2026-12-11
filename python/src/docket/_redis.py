"""Redis connection management.

This module is the single point of control for Redis connections.

Redis Cluster support lives in the companion ``_redis_cluster.py`` module,
Redis Sentinel support in ``_redis_sentinel.py``, and the burner-redis backend
for ``memory://`` URLs in ``_redis_memory.py``; this module only detects those
schemes and dispatches there.
"""

from __future__ import annotations

import builtins
import logging
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timedelta
from types import TracebackType
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    AsyncIterator,
    Iterable,
    Literal,
    Mapping,
    Protocol,
    Sequence,
    TypeAlias,
    TypedDict,
    TypeVar,
    Unpack,
    cast,
    overload,
    runtime_checkable,
)
from urllib.parse import ParseResult, urlparse, urlunparse

from redis.asyncio import ConnectionPool, Redis
from redis.asyncio.cluster import RedisCluster
from redis.credentials import CredentialProvider
from redis.exceptions import ConnectionError, RedisError
from redis.exceptions import TimeoutError as RedisTimeoutError

from ._cancellation import keeping_cancels
from ._redis_backends import connection_pool_factory, refuse_streaming_provider
from ._redis_cluster_options import pubsub_options
from ._redis_credentials import (
    ProtocolOptions,
    ReauthenticatingPool,
    WithoutPubSubReauth,
    pubsub_protocol,
)

if TYPE_CHECKING:  # pragma: no cover
    from ._redis_cluster import DocketRedisCluster, PubSubNodes
    from ._subscription import Subscription

logger: logging.Logger = logging.getLogger(__name__)


# Docket performs long and unbounded blocking reads: the 60s strike-stream
# xread and the indefinite execution state/progress pubsub.listen.  redis-py
# 8.0.0 changed the client socket_timeout default to 5s, which aborts those
# reads mid-flight with a TimeoutError.  We disable the client read timeout so
# blocking reads wait for the server, and rely on TCP keepalive (on by default
# from redis-py 8.0) and Subscription's empty-read check to notice dead peers.
BLOCKING_READ_SOCKET_TIMEOUT: float | None = None

# TCP connects are different: a connect that stalls (dropped SYNs on an
# overloaded host) has no server-side work to wait for, so an unbounded hang
# is never useful.  Without an explicit value, redis-py inherits the read
# timeout above -- unbounded -- for connects too.  Bounding it lets redis-py's
# retry layer surface a stalled connect as an error instead of hanging the
# caller (a worker clearing its heartbeat during shutdown, for example).
CONNECT_TIMEOUT: float = 10.0

# ---------------------------------------------------------------------------
# Input type aliases (mirror redis-py's type domain)
# ---------------------------------------------------------------------------

KeyT: TypeAlias = str | bytes | memoryview
EncodableT: TypeAlias = str | bytes | bytearray | memoryview | int | float
StreamIDT: TypeAlias = str | bytes | int
ExpiryT: TypeAlias = int | timedelta
AbsExpiryT: TypeAlias = int | datetime


# ---------------------------------------------------------------------------
# Stream return-shape aliases
#
# docket always uses decode_responses=False, so stream-related responses are
# fully bytes-typed.  These aliases consolidate the shapes that stream-reading
# methods (xrange, xread, xreadgroup, xclaim, xautoclaim) return so callers
# can annotate their receivers without restating the nesting each time.
# ---------------------------------------------------------------------------

RedisStreamID: TypeAlias = bytes
RedisMessageID: TypeAlias = bytes
RedisMessage: TypeAlias = dict[bytes, bytes]
RedisMessages: TypeAlias = Sequence[tuple[RedisMessageID, RedisMessage]]
RedisStream: TypeAlias = tuple[RedisStreamID, RedisMessages]
RedisReadGroupResponse: TypeAlias = Sequence[RedisStream]


class RedisStreamPendingMessage(TypedDict):
    """One entry returned by XPENDING ... IDLE/RANGE."""

    message_id: bytes
    consumer: bytes
    time_since_delivered: int
    times_delivered: int


# ---------------------------------------------------------------------------
# Companion protocols
# ---------------------------------------------------------------------------


class AsyncCloseable(Protocol):
    """Protocol for objects with an async aclose() method."""

    async def aclose(self) -> None: ...


class Pipeline(Protocol):
    """The subset of pipeline operations docket actually invokes inside
    ``async with redis.pipeline() as pipeline:`` blocks.

    Pipeline command methods are synchronous: they queue the command and
    return the pipeline itself for chaining.  Only ``execute()`` is awaited,
    and it returns the heterogeneous results of the queued commands in
    order.
    """

    def delete(self, *names: KeyT) -> "Pipeline": ...
    def eval(
        self, script: str | bytes, numkeys: int, *keys_and_args: EncodableT
    ) -> "Pipeline": ...
    def evalsha(
        self, sha: str | bytes, numkeys: int, *keys_and_args: EncodableT
    ) -> "Pipeline": ...
    def expire(self, name: KeyT, time: ExpiryT) -> "Pipeline": ...
    def hget(self, name: KeyT, key: str) -> "Pipeline": ...
    def hgetall(self, name: KeyT) -> "Pipeline": ...
    def hincrby(self, name: KeyT, key: KeyT, amount: int = 1) -> "Pipeline": ...
    def hset(
        self,
        name: KeyT,
        key: KeyT | None = None,
        value: EncodableT | None = None,
        mapping: Mapping[KeyT, EncodableT] | None = None,
    ) -> "Pipeline": ...
    def publish(self, channel: KeyT, message: EncodableT) -> "Pipeline": ...
    def sadd(self, name: KeyT, *values: EncodableT) -> "Pipeline": ...
    def xack(self, name: KeyT, groupname: KeyT, *ids: StreamIDT) -> "Pipeline": ...
    def xdel(self, name: KeyT, *ids: StreamIDT) -> "Pipeline": ...
    def xlen(self, name: KeyT) -> "Pipeline": ...
    def xpending_range(
        self,
        name: KeyT,
        groupname: KeyT,
        min: StreamIDT,
        max: StreamIDT,
        count: int,
        consumername: KeyT | None = None,
        idle: int | None = None,
    ) -> "Pipeline": ...
    def xrange(
        self,
        name: KeyT,
        min: StreamIDT = "-",
        max: StreamIDT = "+",
        count: int | None = None,
    ) -> "Pipeline": ...
    def xtrim(
        self,
        name: KeyT,
        maxlen: int | None = None,
        approximate: bool = True,
        minid: StreamIDT | None = None,
        limit: int | None = None,
    ) -> "Pipeline": ...
    def zadd(
        self,
        name: KeyT,
        mapping: Mapping[EncodableT, float | int],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> "Pipeline": ...
    def zcard(self, name: KeyT) -> "Pipeline": ...
    def zcount(
        self,
        name: KeyT,
        min: float | str | bytes,
        max: float | str | bytes,
    ) -> "Pipeline": ...
    def zrange(
        self, name: KeyT, start: int, end: int, desc: bool = False
    ) -> "Pipeline": ...
    def zrem(self, name: KeyT, *values: EncodableT) -> "Pipeline": ...
    def zremrangebyscore(
        self,
        name: KeyT,
        min: float | str | bytes,
        max: float | str | bytes,
    ) -> "Pipeline": ...

    async def execute(self, raise_on_error: bool = True) -> list[Any]: ...

    async def __aenter__(self) -> "Pipeline": ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None: ...


class Lock(Protocol):
    """A distributed lock acquired via ``async with redis.lock(name):``."""

    async def __aenter__(self) -> "Lock": ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> bool | None: ...


@runtime_checkable
class PubSubClient(Protocol):
    """Protocol capturing the pub/sub interface that docket uses.

    This is the structural type shared by redis.asyncio.client.PubSub and
    burner_redis.pubsub.PubSub.
    """

    async def subscribe(self, *channels: KeyT) -> None: ...
    async def psubscribe(self, *patterns: KeyT) -> None: ...
    async def get_message(
        self,
        ignore_subscribe_messages: bool = False,
        timeout: float | None = 0.0,
    ) -> dict[str, Any] | None: ...
    def listen(self) -> AsyncIterator[dict[str, Any]]: ...
    async def aclose(self) -> None: ...


# ---------------------------------------------------------------------------
# RedisClient: the public surface advertised by docket.redis()
# ---------------------------------------------------------------------------


@runtime_checkable
class RedisClient(Protocol):
    """The Redis client surface docket uses and exposes via ``docket.redis()``.

    This is the structural type shared by ``redis.asyncio.Redis``,
    ``redis.asyncio.cluster.RedisCluster``, and ``burner_redis.BurnerRedis``.
    Signatures are async-only and committed to ``decode_responses=False``,
    so reads return ``bytes`` rather than the decoded ``str``.

    The protocol covers what docket itself calls plus the queue-pattern
    methods (the LPUSH/BRPOP family) that downstream consumers rely on.
    """

    # ----- Strings & generic key ops -----

    async def get(self, name: KeyT) -> bytes | None: ...
    async def set(
        self,
        name: KeyT,
        value: EncodableT,
        ex: ExpiryT | None = None,
        px: ExpiryT | None = None,
        nx: bool = False,
        xx: bool = False,
        keepttl: bool = False,
        get: bool = False,
        exat: AbsExpiryT | None = None,
        pxat: AbsExpiryT | None = None,
    ) -> bool | bytes | None: ...
    async def setex(self, name: KeyT, time: ExpiryT, value: EncodableT) -> bool: ...
    async def mget(self, keys: Sequence[KeyT]) -> list[bytes | None]: ...
    async def exists(self, *names: KeyT) -> int: ...
    async def keys(self, pattern: KeyT = "*") -> list[bytes]: ...
    async def type(self, name: KeyT) -> bytes: ...
    async def ttl(self, name: KeyT) -> int: ...
    async def delete(self, *names: KeyT) -> int: ...
    async def expire(self, name: KeyT, time: ExpiryT) -> bool: ...

    # ----- Lists -----

    async def blmove(
        self,
        first_list: KeyT,
        second_list: KeyT,
        timeout: float,
        src: Literal["LEFT", "RIGHT"] = "LEFT",
        dest: Literal["LEFT", "RIGHT"] = "RIGHT",
    ) -> bytes | None: ...
    async def blpop(
        self,
        keys: KeyT | Iterable[KeyT],
        timeout: float | None = 0,
    ) -> tuple[bytes, bytes] | None: ...
    async def brpop(
        self,
        keys: KeyT | Iterable[KeyT],
        timeout: float | None = 0,
    ) -> tuple[bytes, bytes] | None: ...
    async def lindex(self, name: KeyT, index: int) -> bytes | None: ...
    async def linsert(
        self,
        name: KeyT,
        where: Literal["BEFORE", "AFTER"],
        refvalue: EncodableT,
        value: EncodableT,
    ) -> int: ...
    async def llen(self, name: KeyT) -> int: ...
    async def lmove(
        self,
        first_list: KeyT,
        second_list: KeyT,
        src: Literal["LEFT", "RIGHT"] = "LEFT",
        dest: Literal["LEFT", "RIGHT"] = "RIGHT",
    ) -> bytes | None: ...
    @overload
    async def lpop(self, name: KeyT) -> bytes | None: ...
    @overload
    async def lpop(self, name: KeyT, count: int) -> list[bytes] | None: ...
    async def lpush(self, name: KeyT, *values: EncodableT) -> int: ...
    async def lrange(self, name: KeyT, start: int, end: int) -> list[bytes]: ...
    async def lrem(self, name: KeyT, count: int, value: EncodableT) -> int: ...
    async def lset(self, name: KeyT, index: int, value: EncodableT) -> bool: ...
    async def ltrim(self, name: KeyT, start: int, end: int) -> bool: ...
    @overload
    async def rpop(self, name: KeyT) -> bytes | None: ...
    @overload
    async def rpop(self, name: KeyT, count: int) -> list[bytes] | None: ...
    async def rpoplpush(self, src: KeyT, dst: KeyT) -> bytes | None: ...
    async def rpush(self, name: KeyT, *values: EncodableT) -> int: ...

    # ----- Hashes -----

    async def hget(self, name: KeyT, key: KeyT) -> bytes | None: ...
    async def hgetall(self, name: KeyT) -> dict[bytes, bytes]: ...
    async def hdel(self, name: KeyT, *keys: KeyT) -> int: ...
    async def hincrby(self, name: KeyT, key: KeyT, amount: int = 1) -> int: ...
    async def hset(
        self,
        name: KeyT,
        key: KeyT | None = None,
        value: EncodableT | None = None,
        mapping: Mapping[KeyT, EncodableT] | None = None,
    ) -> int: ...

    # ----- Sets -----

    async def sadd(self, name: KeyT, *values: EncodableT) -> int: ...
    async def srem(self, name: KeyT, *values: EncodableT) -> int: ...
    async def smembers(self, name: KeyT) -> builtins.set[bytes]: ...
    async def scard(self, name: KeyT) -> int: ...

    # ----- Sorted sets -----

    async def zadd(
        self,
        name: KeyT,
        mapping: Mapping[EncodableT, float | int],
        nx: bool = False,
        xx: bool = False,
        ch: bool = False,
        incr: bool = False,
        gt: bool = False,
        lt: bool = False,
    ) -> int | float | None: ...
    async def zrem(self, name: KeyT, *values: EncodableT) -> int: ...
    async def zcard(self, name: KeyT) -> int: ...
    @overload
    async def zrange(
        self,
        name: KeyT,
        start: int,
        end: int,
        desc: bool = False,
        *,
        withscores: Literal[True],
        score_cast_func: builtins.type[float] = float,
    ) -> list[tuple[bytes, float]]: ...
    @overload
    async def zrange(
        self,
        name: KeyT,
        start: int,
        end: int,
        desc: bool = False,
        withscores: Literal[False] = False,
        score_cast_func: builtins.type[float] = float,
    ) -> list[bytes]: ...
    @overload
    async def zrangebyscore(
        self,
        name: KeyT,
        min: float | str | bytes,
        max: float | str | bytes,
        start: int | None = None,
        num: int | None = None,
        *,
        withscores: Literal[True],
        score_cast_func: builtins.type[float] = float,
    ) -> list[tuple[bytes, float]]: ...
    @overload
    async def zrangebyscore(
        self,
        name: KeyT,
        min: float | str | bytes,
        max: float | str | bytes,
        start: int | None = None,
        num: int | None = None,
        withscores: Literal[False] = False,
        score_cast_func: builtins.type[float] = float,
    ) -> list[bytes]: ...
    async def zremrangebyscore(
        self,
        name: KeyT,
        min: float | str | bytes,
        max: float | str | bytes,
    ) -> int: ...
    async def zscore(self, name: KeyT, value: EncodableT) -> float | None: ...

    # ----- Streams -----

    async def xadd(
        self,
        name: KeyT,
        fields: Mapping[KeyT, EncodableT],
        id: StreamIDT = "*",
        maxlen: int | None = None,
        approximate: bool = True,
        nomkstream: bool = False,
        minid: StreamIDT | None = None,
        limit: int | None = None,
    ) -> bytes: ...
    async def xack(self, name: KeyT, groupname: KeyT, *ids: StreamIDT) -> int: ...
    async def xautoclaim(
        self,
        name: KeyT,
        groupname: KeyT,
        consumername: KeyT,
        min_idle_time: int,
        start_id: StreamIDT = "0-0",
        count: int | None = None,
        justid: bool = False,
    ) -> tuple[bytes, RedisMessages, list[bytes]]: ...
    async def xclaim(
        self,
        name: KeyT,
        groupname: KeyT,
        consumername: KeyT,
        min_idle_time: int,
        message_ids: Sequence[StreamIDT],
        idle: int | None = None,
        time: int | None = None,
        retrycount: int | None = None,
        force: bool = False,
        justid: bool = False,
    ) -> RedisMessages: ...
    async def xread(
        self,
        streams: Mapping[KeyT, StreamIDT],
        count: int | None = None,
        block: int | None = None,
    ) -> RedisReadGroupResponse | None: ...
    async def xreadgroup(
        self,
        groupname: KeyT,
        consumername: KeyT,
        streams: Mapping[KeyT, StreamIDT],
        count: int | None = None,
        block: int | None = None,
        noack: bool = False,
    ) -> RedisReadGroupResponse | None: ...
    async def xrange(
        self,
        name: KeyT,
        min: StreamIDT = "-",
        max: StreamIDT = "+",
        count: int | None = None,
    ) -> RedisMessages: ...
    async def xlen(self, name: KeyT) -> int: ...
    async def xtrim(
        self,
        name: KeyT,
        maxlen: int | None = None,
        approximate: bool = True,
        minid: StreamIDT | None = None,
        limit: int | None = None,
    ) -> int: ...
    async def xdel(self, name: KeyT, *ids: StreamIDT) -> int: ...
    async def xpending(self, name: KeyT, groupname: KeyT) -> dict[str, Any]: ...
    async def xpending_range(
        self,
        name: KeyT,
        groupname: KeyT,
        min: StreamIDT,
        max: StreamIDT,
        count: int,
        consumername: KeyT | None = None,
        idle: int | None = None,
    ) -> list[RedisStreamPendingMessage]: ...
    async def xinfo_groups(self, name: KeyT) -> list[dict[str, Any]]: ...
    async def xinfo_consumers(
        self, name: KeyT, groupname: KeyT
    ) -> list[dict[str, Any]]: ...
    async def xinfo_stream(self, name: KeyT) -> dict[str, Any]: ...
    async def xgroup_create(
        self,
        name: KeyT,
        groupname: KeyT,
        id: StreamIDT = "$",
        mkstream: bool = False,
        entries_read: int | None = None,
    ) -> bool: ...

    # ----- Server / pub-sub / scripting -----

    async def info(self, section: str | None = None) -> dict[str, Any]: ...
    async def publish(self, channel: KeyT, message: EncodableT) -> int: ...
    def pubsub(self, **kwargs: Any) -> PubSubClient: ...
    def scan_iter(
        self,
        match: KeyT | None = None,
        count: int | None = None,
        _type: str | None = None,
    ) -> AsyncIterator[bytes]: ...
    async def eval(
        self, script: str, numkeys: int, *keys_and_args: KeyT | EncodableT
    ) -> Any: ...
    async def evalsha(
        self, sha: str, numkeys: int, *keys_and_args: KeyT | EncodableT
    ) -> Any: ...
    async def script_load(self, script: str | bytes) -> str: ...
    def pipeline(
        self,
        transaction: bool = True,
        shard_hint: str | None = None,
    ) -> Pipeline: ...
    def lock(
        self,
        name: KeyT,
        timeout: float | None = None,
        sleep: float = 0.1,
        blocking: bool = True,
        blocking_timeout: float | None = None,
    ) -> Lock: ...


class MemoryRedisClient(RedisClient, AsyncCloseable, Protocol):
    """Protocol for the in-process Redis client used by memory:// URLs."""


def without_repeated_arguments(error: BaseException) -> str:
    """``error``'s message without the arguments that Redis repeats when it
    doesn't know a command.  A server without HELLO repeats HELLO's, and with
    a credential provider those are the username and password."""
    return str(error).split(", with args beginning with")[0]


def redis_is_unavailable(error: BaseException) -> bool:
    """Whether ``error`` is Redis trouble a caller should wait out and retry.

    redis-py reports trouble three ways: ``ConnectionError`` when the socket
    breaks, ``TimeoutError`` when a read or a connect runs out of time, and
    ``ResponseError`` when the server refuses a command (``NOREPLICAS`` and
    ``MISCONF`` when it cannot persist, ``READONLY`` after a failover,
    ``UNBLOCKED`` when a blocked read's node is demoted).  None is a subclass
    of another, and redis-py gives only some refusals their own class, so the
    whole ``RedisError`` family counts as Redis being unavailable.

    An error that escapes a TaskGroup arrives wrapped in an ExceptionGroup, so
    a group counts when every error inside it is a RedisError.  Anything else
    is a bug that has to reach the caller.
    """
    if isinstance(error, BaseExceptionGroup):
        _, other_errors = error.split(RedisError)
        return other_errors is None
    return isinstance(error, RedisError)


def is_cluster_client(redis: RedisClient) -> bool:
    """True when ``redis`` speaks to a Redis Cluster rather than a single server.

    Callers that only hold a client (not the :class:`RedisConnection` that
    created it, whose ``is_cluster`` answers this from the URL scheme) can
    use this to pick cluster-safe command strategies -- e.g. full-source
    ``EVAL`` instead of ``EVALSHA`` in pipelines, since a cluster node's
    script cache can't be relied upon across failover and resharding.
    """
    return isinstance(redis, RedisCluster)


def non_transactional_pipeline(redis: RedisClient) -> Pipeline:
    """Open a pipeline that sends its commands without MULTI/EXEC.

    Wrapping a batch in MULTI/EXEC would make it one uninterruptible block on
    the server, which delays worker claims and heartbeats.  The batch methods
    don't need it, because each command they send is atomic on its own.
    """
    try:
        return redis.pipeline(transaction=False)
    except TypeError:  # pragma: no cover - burner's pipeline() takes no arguments
        # The in-process memory backend executes commands sequentially
        # with no MULTI/EXEC concept, so its default pipeline already
        # behaves this way.
        return redis.pipeline()


async def close_resource(resource: AsyncCloseable, name: str) -> None:
    """Close a resource with error handling.

    Designed to be used with AsyncExitStack.push_async_callback().
    """
    try:
        await resource.aclose()
    except Exception:  # pragma: no cover
        logger.warning("Failed to close %s", name, exc_info=True)


_Client = TypeVar("_Client")


def require_open(client: _Client | None) -> _Client:
    """Return the client, or report that the connection is closed.

    A caller can reach a RedisConnection after its exit stack has torn the
    clients down; a worker on its way out still asks the docket for a client.
    ConnectionError puts that in the same family as a server that went away,
    which every caller already handles.
    """
    if client is None:
        raise ConnectionError("Redis connection is closed")
    return client


class RedisConnection:
    """Manages Redis connections for standalone, Sentinel, and cluster modes.

    This class encapsulates the lifecycle management of Redis connections,
    hiding whether the underlying connection is to a standalone Redis server,
    a Sentinel-monitored master, or a Redis Cluster. It provides a unified
    interface for getting Redis clients, pub/sub connections, and publishing
    messages.

    Example:
        async with RedisConnection("redis://localhost:6379/0") as connection:
            async with connection.client() as r:
                await r.set("key", "value")
    """

    # Standalone mode: connection pool for all Redis operations
    _connection_pool: ConnectionPool | None
    # Standalone mode: the one client every caller shares.  Building a redis-py
    # client copies its whole response-callback table, so a client per call
    # costs real CPU.
    _client: Redis | None
    # Standalone mode: a second pool for pub/sub only, at pubsub_protocol()
    _pubsub_pool: ConnectionPool | None
    # Cluster mode: the RedisCluster client for data operations
    _cluster_client: RedisCluster | None
    # Cluster mode: clients for pub/sub, one per node, because redis-py's
    # cluster client has no pub/sub that docket can use
    _pubsub_nodes: PubSubNodes | None
    # Memory mode: in-process BurnerRedis instance
    _memory_client: MemoryRedisClient | None
    _parsed: ParseResult
    _stack: AsyncExitStack

    def __init__(
        self, url: str, credential_provider: CredentialProvider | None = None
    ) -> None:
        """Initialize a Redis connection manager.

        Args:
            url: Redis URL (redis://, rediss://, redis+sentinel://,
                redis+cluster://, memory://, or an installed backend's scheme)
            credential_provider: A redis-py CredentialProvider that supplies the
                username and password for every Redis connection, in place of
                credentials in the URL.  Use it for rotating credentials such as
                Azure Entra ID tokens.  Ignored for memory:// URLs.

        Raises:
            ValueError: If the provider conflicts with the URL's credentials or scheme.
        """
        from ._redis_credentials import rotation_for
        from ._redis_sentinel import is_sentinel_url, urlparse_multihost

        self.url = url
        # Passed to every pool, and never to a client that wraps one, because a
        # client would register its own re-auth callback with the provider.
        # The Rotation re-authenticates the pools instead (see
        # _redis_credentials).
        self._credential_provider = credential_provider
        self._credential_kwargs: dict[str, CredentialProvider] = (
            {"credential_provider": credential_provider}
            if credential_provider is not None
            else {}
        )
        # Sentinel URLs list several daemons in the netloc, which urlparse can't
        # handle when a bracketed IPv6 member follows another; carve those by
        # hand and leave standalone, cluster, and memory URLs to urlparse.
        self._parsed = (
            urlparse_multihost(url) if is_sentinel_url(url) else urlparse(url)
        )
        # redis-py refuses both only at the first connection, far from the
        # code that passed them.
        if credential_provider is not None and (
            self._parsed.username or self._parsed.password
        ):
            raise ValueError(
                "Pass credentials in the URL or in credential_provider, not both"
            )
        refuse_streaming_provider(self._parsed.scheme, credential_provider)
        # Replaces a streaming provider's refresh callback, so the refusals come first
        self._rotation = rotation_for(credential_provider)
        self._connection_pool = None
        self._client = None
        self._pubsub_pool = None
        self._cluster_client = None
        self._pubsub_nodes = None
        self._memory_client = None

    async def __aenter__(self) -> "RedisConnection":
        """Connect to Redis, or close what did open if any part of that fails."""
        assert not self.is_connected, "RedisConnection is not reentrant"

        async with AsyncExitStack() as self._stack:
            await self._open()
            self._stack = self._stack.pop_all()
        return self

    async def _open(self) -> None:
        if self.is_cluster:  # pragma: no cover
            from ._redis_cluster import PubSubNodes

            cluster = self._cluster_client = await self._create_cluster_client()
            self._stack.callback(lambda: setattr(self, "_cluster_client", None))
            self._stack.push_async_callback(close_resource, cluster, "cluster client")
            self._stack.enter_context(self._rotation.following_cluster(cluster))

            self._pubsub_nodes = PubSubNodes(
                cluster, self._create_node_pool, self._rotation
            )
            self._stack.callback(lambda: setattr(self, "_pubsub_nodes", None))
            self._stack.push_async_callback(self._pubsub_nodes.aclose)
        elif self.is_memory:
            from ._redis_memory import get_or_create_memory_client

            self._memory_client = await get_or_create_memory_client(self.url)
            self._stack.callback(lambda: setattr(self, "_memory_client", None))
        else:
            self._connection_pool = await self._connection_pool_from_url()
            self._stack.callback(lambda: setattr(self, "_connection_pool", None))
            self._stack.push_async_callback(
                close_resource, self._connection_pool, "connection pool"
            )
            self._stack.enter_context(
                self._rotation.following_pool(self._connection_pool)
            )

            # Closing a client that was handed a pool releases the client's own
            # connection and leaves the pool alone, so the pool callback above
            # is still what closes the pool.
            self._client = Redis(connection_pool=self._connection_pool)
            self._stack.callback(lambda: setattr(self, "_client", None))
            self._stack.push_async_callback(close_resource, self._client, "client")

            self._pubsub_pool = await self._connection_pool_from_url(
                **pubsub_protocol(self._credential_provider)
            )
            self._stack.callback(lambda: setattr(self, "_pubsub_pool", None))
            self._stack.push_async_callback(
                close_resource, self._pubsub_pool, "pub/sub pool"
            )
            self._stack.enter_context(self._rotation.following_pool(self._pubsub_pool))

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        """Close the Redis connection when exiting the context."""
        try:
            await self._stack.__aexit__(exc_type, exc_val, exc_tb)
        finally:
            del self._stack

    @property
    def is_connected(self) -> bool:
        """Check if the connection is established."""
        return (
            self._connection_pool is not None
            or self._cluster_client is not None
            or self._memory_client is not None
        )

    @property
    def is_cluster(self) -> bool:
        """Check if this connection is to a Redis Cluster."""
        return self._parsed.scheme in ("redis+cluster", "rediss+cluster")

    @property
    def is_sentinel(self) -> bool:
        """Check if this connection discovers its master through Redis Sentinel."""
        return self._parsed.scheme in ("redis+sentinel", "rediss+sentinel")

    @property
    def is_memory(self) -> bool:
        """Check if this connection is to an in-memory backend."""
        return self._parsed.scheme == "memory"

    @property
    def cluster_client(self) -> RedisCluster | None:
        """Get the cluster client, if connected in cluster mode."""
        return self._cluster_client

    @property
    def memory_client(self) -> MemoryRedisClient | None:
        """Get the memory client, if connected in memory mode."""
        return self._memory_client

    def prefix(self, name: str) -> str:
        """Return a prefix, hash-tagged for cluster mode key slot hashing.

        In Redis Cluster mode, keys with the same hash tag {name} are
        guaranteed to be on the same slot, which is required for multi-key
        operations.

        Args:
            name: The base name for the prefix

        Returns:
            "{name}" for cluster mode, or just "name" for standalone mode
        """
        if self.is_cluster:
            return f"{{{name}}}"
        return name

    def _normalized_url(self) -> str:
        """Convert a cluster URL to a standard Redis URL for redis-py.

        redis-py doesn't support the redis+cluster:// scheme, so we normalize
        it to redis:// (or rediss://) before passing to RedisCluster.from_url().

        Returns:
            The URL with +cluster removed from the scheme if cluster mode,
            otherwise the original URL
        """
        if not self.is_cluster:
            return self.url
        new_scheme = self._parsed.scheme.replace("+cluster", "")
        return urlunparse(self._parsed._replace(scheme=new_scheme))

    async def _create_cluster_client(self) -> DocketRedisCluster:  # pragma: no cover
        """Create and initialize an async RedisCluster client.

        Returns:
            An initialized RedisCluster client ready for use
        """
        from ._redis_cluster import DocketRedisCluster
        from ._redis_credentials import WithoutRotation

        credential_kwargs: dict[str, CredentialProvider] = (
            {"credential_provider": WithoutRotation(self._credential_provider)}
            if self._credential_provider is not None
            else {}
        )
        client = DocketRedisCluster.from_url(
            self._normalized_url(),
            socket_timeout=BLOCKING_READ_SOCKET_TIMEOUT,
            socket_connect_timeout=CONNECT_TIMEOUT,
            **credential_kwargs,
        )
        await client.initialize()
        # from_url() is annotated as returning RedisCluster, but builds cls
        return cast(DocketRedisCluster, client)

    def _create_node_pool(
        self, host: str, port: int
    ) -> ConnectionPool:  # pragma: no cover
        """Create a connection pool to one cluster node, for pub/sub."""
        options = pubsub_options(self._normalized_url())
        options.setdefault("socket_connect_timeout", CONNECT_TIMEOUT)
        options.update(
            host=host,
            port=port,
            decode_responses=False,
            socket_timeout=BLOCKING_READ_SOCKET_TIMEOUT,
            **self._credential_kwargs,
            **pubsub_protocol(self._credential_provider),
        )
        return ReauthenticatingPool(**options)

    async def _connection_pool_from_url(
        self, decode_responses: bool = False, **protocol: Unpack[ProtocolOptions]
    ) -> ConnectionPool:
        """Create a Redis connection pool from the URL.

        This is for real Redis connections (redis://, rediss://, and the
        +sentinel variants) and for the schemes installed backends register
        (``_redis_backends``).  memory:// uses BurnerRedis, not a pool.

        Args:
            decode_responses: If True, decode Redis responses from bytes to strings
            protocol: The RESP version to negotiate and the parser to read it
                with, or nothing to leave redis-py's defaults alone.  redis-py
                6 sends ``HELLO None`` when the pool carries an explicit
                ``protocol=None``, so the pool gets only the keys given here.

        Returns:
            A ConnectionPool ready for use with Redis clients
        """
        if self.is_sentinel:
            from ._redis_sentinel import sentinel_connection_pool

            pool = sentinel_connection_pool(
                self.url,
                decode_responses=decode_responses,
                **protocol,
                **self._credential_kwargs,
                socket_timeout=BLOCKING_READ_SOCKET_TIMEOUT,
                socket_connect_timeout=CONNECT_TIMEOUT,
            )
        else:
            factory = connection_pool_factory(self._parsed.scheme)
            from_url = ReauthenticatingPool.from_url if factory is None else factory
            pool = from_url(
                self.url,
                decode_responses=decode_responses,
                **protocol,
                **self._credential_kwargs,
                socket_timeout=BLOCKING_READ_SOCKET_TIMEOUT,
                socket_connect_timeout=CONNECT_TIMEOUT,
            )
        # A socket_timeout in the URL replaces docket's None, and then redis-py
        # sends through asyncio.wait_for, which can lose a cancel.
        pool.connection_class = keeping_cancels(pool.connection_class)
        return pool

    @asynccontextmanager
    async def client(self) -> AsyncGenerator[RedisClient, None]:
        """Get the Redis client, handling standalone, cluster, and memory modes.

        The client lives as long as the connection does, and leaving this
        context leaves it open for the next caller.  Concurrent callers may
        hold it at the same time, because redis-py checks a connection out of
        the pool per command.  Pipelines, pub/sub objects, and locks are
        per-use and each caller must still close its own.  Once the connection
        has closed, this raises ConnectionError.

        Casts at the redis-py boundary translate from redis-py's
        ``Awaitable[T] | T`` dual-mode signatures into our async-only protocol.
        At runtime the awaitables resolve correctly; the cast just bridges
        the static-type mismatch.
        """
        if self._cluster_client is not None:  # pragma: no cover
            yield cast(RedisClient, self._cluster_client)
        elif self._memory_client is not None:
            yield self._memory_client
        else:
            yield cast(RedisClient, require_open(self._client))

    @asynccontextmanager
    async def pubsub(
        self, channel: str | None = None
    ) -> AsyncGenerator[PubSubClient, None]:
        """Get a pub/sub connection, handling standalone, cluster, and memory modes.

        On a cluster, the connection goes to the primary that owns
        ``channel``'s hash slot when it opens, or to the URL's address when
        ``channel`` is None or its owner isn't known.  While it is open, a
        credential rotation re-authenticates it in place (see
        ``_redis_credentials``)."""
        if self._cluster_client is not None:  # pragma: no cover
            async with require_open(self._pubsub_nodes).pubsub(channel) as ps:
                with self._rotation.following_subscriber(ps):
                    yield cast(PubSubClient, ps)
        elif self._memory_client is not None:
            ps = self._memory_client.pubsub()
            try:
                yield ps
            finally:
                await ps.aclose()
        else:  # pragma: no cover - needs a standalone Redis server
            async with (
                Redis(
                    connection_pool=require_open(self._pubsub_pool),
                    event_dispatcher=WithoutPubSubReauth(),
                ) as r,
                r.pubsub() as pubsub,
            ):
                with self._rotation.following_subscriber(pubsub):
                    yield cast(PubSubClient, pubsub)

    def subscription(
        self, *, channels: Iterable[str] = (), patterns: Iterable[str] = ()
    ) -> Subscription:
        """A Subscription to these channels and patterns, on a pub/sub
        connection of its own that it opens when entered."""
        from ._subscription import Subscription, no_probe, ping

        if self._cluster_client is not None:  # pragma: no cover
            from ._redis_cluster import ClusterSubscription

            return ClusterSubscription(
                require_open(self._pubsub_nodes),
                self.pubsub,
                channels=channels,
                patterns=patterns,
            )
        probe = no_probe if self._memory_client is not None else ping
        return Subscription(self.pubsub(), probe, channels=channels, patterns=patterns)

    async def publish(self, channel: str, message: str) -> int:
        """Publish a message to a pub/sub channel."""
        if self._cluster_client is not None:  # pragma: no cover
            nodes = require_open(self._pubsub_nodes)
            since = nodes.refreshes
            try:
                return await nodes.client_for(channel).publish(channel, message)
            except (ConnectionError, RedisTimeoutError):
                await nodes.refresh(channel, since)
                raise
        elif self._memory_client is not None:
            return await self._memory_client.publish(channel, message)
        else:  # pragma: no cover - needs a standalone Redis server
            client = require_open(self._client)
            return await client.publish(channel, message)

    async def publish_many(self, messages: Sequence[tuple[str, str]]) -> None:
        """Publish each ``(channel, message)`` pair in one pipelined round-trip.

        On a cluster this goes through the node client for the first channel,
        as ``publish`` does, because redis-py blocks PUBLISH in cluster
        pipelines.
        """
        nodes: PubSubNodes | None = None
        first = messages[0][0] if messages else None
        since = 0
        if self._cluster_client is not None:  # pragma: no cover
            nodes = require_open(self._pubsub_nodes)
            since = nodes.refreshes
            client = cast(RedisClient, nodes.client_for(first))
        elif self._memory_client is not None:
            client = self._memory_client
        else:  # pragma: no cover - needs a standalone Redis server
            client = cast(RedisClient, require_open(self._client))
        try:
            async with non_transactional_pipeline(client) as pipeline:
                for channel, message in messages:
                    pipeline.publish(channel, message)
                await pipeline.execute()
        except (ConnectionError, RedisTimeoutError):  # pragma: no cover
            if nodes is not None:
                await nodes.refresh(first, since)
            raise
