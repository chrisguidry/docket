"""Regression tests for redis-py client socket-timeout behavior (issue #425).

These need a real Redis, because the memory backend has no socket, and most
skip cluster mode, which uses a different connection path.  They run on the
real-Redis legs of the main matrix and across every redis-py major in the
test-redis-py job.
"""

import asyncio
import time
from typing import AsyncGenerator, Callable, Iterable

import pytest
from redis.asyncio.connection import Connection

from docket.docket import Docket
from tests.conftest import skip_cluster, skip_memory


@skip_memory
@skip_cluster
async def test_connection_pool_disables_socket_read_timeout(docket: Docket):
    """Docket's blocking reads must not be cut short by a client read timeout.

    redis-py 8 defaults socket_timeout to 5s, which would abort the 60s strike
    stream xread and the unbounded execution pubsub.listen.  Docket overrides
    socket_timeout to None so blocking reads wait for the server as intended.
    """
    assert docket._redis._connection_pool is not None
    connection = docket._redis._connection_pool.make_connection()
    assert connection.socket_timeout is None


@skip_memory
@skip_cluster
async def test_blocking_read_outlasts_redis_py_default_socket_timeout(docket: Docket):
    """A blocking xread longer than redis-py 8's 5s default socket_timeout waits
    for the full block instead of raising TimeoutError partway through."""
    stream = docket.key("absent-stream")
    async with docket._redis.client() as r:
        start = time.monotonic()
        result = await r.xread({stream: "$"}, block=6_000)
        elapsed = time.monotonic() - start

    assert not result
    assert elapsed >= 5.5


def packed(command: bytes | Iterable[bytes]) -> bytes:
    return command if isinstance(command, bytes) else b"".join(command)


@pytest.fixture
def blocking_reads_swallow_a_cancel(monkeypatch: pytest.MonkeyPatch) -> asyncio.Event:
    """Has redis-py's send of a blocking read wait for a cancel, take it, and
    send the read anyway, as asyncio.wait_for does on Python 3.11 with a cancel
    that arrives as the send finishes (python/cpython#86296).  The event it
    returns is set once such a send is waiting."""
    waiting = asyncio.Event()
    send = Connection.send_packed_command

    async def send_packed_command(
        self: Connection, command: bytes | Iterable[bytes], check_health: bool = True
    ) -> None:
        if b"BLOCK" in packed(command):
            waiting.set()
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                pass
        await send(self, command, check_health)

    monkeypatch.setattr(Connection, "send_packed_command", send_packed_command)
    return waiting


@pytest.fixture
async def leaving_a_docket(
    redis_url: str,
    make_docket_name: Callable[[], str],
    blocking_reads_swallow_a_cancel: asyncio.Event,
) -> AsyncGenerator[asyncio.Task[None], None]:
    """Enters a Docket and starts leaving it once its strike monitor's blocking
    read is waiting for a cancel.  A monitor that lost the exit's cancel goes
    on to that read, where a second cancel lands, so the teardown sends one to
    let the exit finish."""
    docket = Docket(name=make_docket_name(), url=redis_url)
    await docket.__aenter__()
    await asyncio.wait_for(blocking_reads_swallow_a_cancel.wait(), timeout=5)
    leaving = asyncio.create_task(docket.__aexit__(None, None, None))

    yield leaving

    for task in asyncio.all_tasks():
        if task.get_name() == f"{docket.name} - strike monitor":
            task.cancel()
    await leaving


@skip_memory
async def test_a_docket_closes_when_its_strike_monitor_loses_a_cancel(
    leaving_a_docket: asyncio.Task[None],
):
    """redis-py sends through wait_for whenever socket_timeout is set, as it is
    when the URL names one.  The strike monitor stops only when it is
    cancelled, and its blocking read waits 60 seconds for a strike."""
    left, _ = await asyncio.wait([leaving_a_docket], timeout=5)

    assert leaving_a_docket in left
