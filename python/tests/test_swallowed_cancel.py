"""A cancel that a Redis send swallows still cancels the task that sent it.

On Python 3.11, asyncio.wait_for returns a finished call's result in place of
a cancel that arrives in the same loop tick (python/cpython#86296), and
redis-py sends every command through wait_for whenever socket_timeout is set,
as it is when the URL names one.  The send here loses a cancel the same way on
every Python, without waiting for that tick.  test_socket_timeout.py has the
same loss in a Docket's own connections.
"""

import asyncio
from typing import Any

from redis.asyncio.connection import Connection

from docket._redis_connection import docket_connection


class SwallowsACancel(Connection):
    """A connection whose send waits for a cancel, takes it, and returns."""

    def __init__(self, **options: Any) -> None:
        super().__init__(**options)
        self.waiting = asyncio.Event()
        self.swallowed = False

    async def send_packed_command(self, *args: Any, **kwargs: Any) -> None:
        self.waiting.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.swallowed = True
        # On Python 3.11, coverage misses the lines that callers run after a
        # thrown cancel resumed them, here KeepsCancels raising; resuming once
        # more in the ordinary way lets it record them.
        await asyncio.sleep(0)


async def test_a_cancel_that_a_send_swallows_still_cancels_the_sender():
    connection = docket_connection(SwallowsACancel)()
    sending = asyncio.create_task(connection.send_packed_command(b"PING"))
    await asyncio.wait_for(connection.waiting.wait(), timeout=5)

    sending.cancel()
    await asyncio.wait([sending])

    assert connection.swallowed
    assert sending.cancelled()
