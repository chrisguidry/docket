"""A command can outlive its primary even when its TCP connection stays open."""

import asyncio
import functools
from collections.abc import Awaitable, Callable
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, TypeVar, cast

from redis.asyncio.cluster import ClusterNode, RedisCluster
from redis.asyncio.connection import Connection
from redis.cluster import get_node_name
from redis.exceptions import AskError, MovedError, RedisError, TryAgainError


async def until_failover(
    command: Awaitable[Any],
    node: str,
    after: float,
    replaced: Callable[[str], Awaitable[bool]],
) -> Any:
    """Wait as long as the command needs unless another primary took over.

    Only an overdue command starts a task or asks a peer for the topology.
    A slow script or a blocking read keeps its connection when the node
    still owns its slots, even if none of the peers answer.
    """
    loop = asyncio.get_running_loop()
    checking: asyncio.Task[None] | None = None
    deadline = asyncio.timeout(None)

    async def check() -> None:
        while True:
            try:
                if await replaced(node):
                    deadline.reschedule(loop.time())
                    return
            except (RedisError, OSError):
                pass
            await asyncio.sleep(after)

    def start() -> None:
        nonlocal checking
        checking = asyncio.create_task(check())

    timer = loop.call_later(after, start)
    try:
        async with deadline:
            return await command
    except TimeoutError as error:
        if not deadline.expired():
            raise
        # Redis might have applied a write before its reply froze. Neither
        # redis-py nor this client should send the command again.
        raise RedisError(
            f"Redis Cluster primary {node} lost its slots before it replied"
        ) from error
    finally:
        timer.cancel()
        if checking is not None:
            checking.cancel()
            await asyncio.wait([checking])


def blocking_time(args: tuple[Any, ...]) -> float:
    """The seconds a stream read asks Redis to wait before it replies."""
    start = {"XREAD": 1, "XREADGROUP": 4}.get(args[0])
    if start is None:
        return 0
    for key, value in zip(args[start:], args[start + 1 :]):
        if key in ("STREAMS", b"STREAMS"):
            break
        if key in ("BLOCK", b"BLOCK"):
            try:
                return int(value) / 1000
            except (ValueError, TypeError):
                break
    return 0


@dataclass
class Command:
    after: float
    replaced: Callable[[str], Awaitable[bool]]


# Only an individual routed command may follow an ASK redirect. A transaction
# or a pipeline has its own recovery rules and may already have run some writes.
routed: ContextVar[Command | None] = ContextVar("routed", default=None)


class Redirect(RedisError):
    def __init__(self, error: AskError, host: str) -> None:
        self.host = error.host or host
        self.port = error.port
        super().__init__(str(error))


class ChecksOwner(Connection):
    """Check the actual peer. A redirect can change it during one command."""

    async def read_response(
        self, *args: Any, **kwargs: Any
    ) -> Any:  # pragma: no cover - needs a cluster
        command = routed.get()
        reply = super().read_response(*args, **kwargs)
        if command is None:
            return await reply
        try:
            if self.socket_timeout is not None:
                return await reply
            name = get_node_name(self.host, self.port)
            return await until_failover(reply, name, command.after, command.replaced)
        except MovedError:
            raise
        except AskError as error:
            # redis-py checks out separate connections for ASKING and the
            # command. Pass the redirect out to the caller to keep them together.
            raise Redirect(error, self.host) from error


C = TypeVar("C", bound=Connection)


@functools.cache
def checking_owner(base: type[C]) -> type[C]:
    return cast("type[C]", type(f"ChecksOwner{base.__name__}", (ChecksOwner, base), {}))


async def asking(  # pragma: no cover - needs a cluster
    node: ClusterNode, args: tuple[Any, ...], kwargs: dict[str, Any]
) -> Any:
    """Send ASKING and the redirected command on one connection."""
    connection = node.acquire_connection()
    try:
        await connection.send_command("ASKING")
        await connection.read_response()
        # A health-check PING would consume the one-command ASKING grant.
        await connection.send_packed_command(connection.pack_command(*args), False)
        return await node.parse_response(connection, args[0], **kwargs)
    except BaseException:
        # An interrupted send can leave ASKING in effect for the next
        # borrower, or a reply waiting for the wrong command.
        await connection.disconnect(nowait=True)
        raise
    finally:
        node.release(connection)


async def on_owner(  # pragma: no cover - needs a cluster
    cluster: RedisCluster,
    owner: ClusterNode,
    execute: Callable[..., Awaitable[Any]],
    args: tuple[Any, ...],
    kwargs: dict[str, Any],
    command: Command,
) -> Any:
    """Retry a migration refusal for a bounded time. No lost replies are retried."""
    token = routed.set(command)
    try:
        for attempt in range(11):
            try:
                try:
                    return await execute(owner, *args, **kwargs)
                except Redirect as redirect:
                    host, port = cluster.nodes_manager.remap_host_port(
                        redirect.host, redirect.port
                    )
                    target = cluster.nodes_manager.get_node(host=host, port=port)
                    if target is None:
                        raise
                    return await asking(target, args, kwargs)
            except TryAgainError:
                if attempt == 10:
                    raise
                await asyncio.sleep(min(0.05 * 2**attempt, 0.5))
    finally:
        routed.reset(token)
