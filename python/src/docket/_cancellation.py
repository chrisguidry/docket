"""Cancellation-correct waiting primitives, and Redis connections that keep a
cancel.

When we cancel one of our own background tasks (a heartbeat, a monitor, a
renewal loop) and await it, the task's CancelledError surfaces in the awaiter
and must not propagate: we asked for it.  A CancelledError should only
propagate when it was delivered to the *caller* -- an external cancellation
that arrived while we were waiting.  The helpers here guarantee both halves
of that contract, which plain awaits and asyncio.wait_for do not.

Awaiting the task directly cannot tell those two apart: the cancel message
(task.cancel(msg=...)) is dropped when the awaited future completes in the
same event-loop tick as the cancellation (python/cpython#91048), and the
task's final state is ambiguous when both cancellations happen at once.
asyncio.wait() never raises the awaited task's CancelledError at all, so the
only CancelledError that can escape cancel_task() is one delivered to the
caller, which must propagate.
"""

import asyncio
import functools
from typing import Any, TypeVar, cast

from redis.asyncio.connection import AbstractConnection

# Sentinel message for internal cancellation during cleanup
CANCEL_MSG_CLEANUP = "docket:cleanup"


async def _wait_for_event(event: asyncio.Event, timeout: float) -> bool:
    """Wait up to ``timeout`` seconds for ``event``; True if it was set.

    asyncio.wait_for on Python 3.10 and 3.11 swallows a cancellation that is
    delivered to the caller in the same event-loop tick that the inner future
    completes (python/cpython#86296; the 3.12 rewrite fixed it).  The worker
    waits on events between polls, so a worker cancelled at that moment would
    lose the cancellation and run forever.  asyncio.wait never returns the
    inner task's result through the caller and never absorbs the caller's
    cancellation.
    """
    if event.is_set():
        return True
    waiter = asyncio.ensure_future(event.wait())
    try:
        done, _ = await asyncio.wait([waiter], timeout=timeout)
        return bool(done)
    finally:
        waiter.cancel()


async def cancel_task(task: "asyncio.Task[Any]", reason: str) -> None:
    """Cancel a task and await its completion, suppressing its cancellation.

    A CancelledError raised here was delivered to the caller, not the awaited
    task, and propagates.  If the task ended with a real exception instead of
    cancelling, that exception is re-raised.

    Args:
        task: The task to cancel
        reason: A description of why we're cancelling (e.g., CANCEL_MSG_CLEANUP)
    """
    task.cancel(reason)
    await asyncio.wait([task])
    if not task.cancelled() and (error := task.exception()) is not None:
        raise error


def cancelling(task: "asyncio.Task[Any] | None") -> int:
    """Return how many cancel requests ``task`` has pending, as
    Task.cancelling() does, or 0 when there is no task."""
    return task.cancelling() if task else 0


class KeepsCancels(AbstractConnection):
    """A connection whose sends never lose a cancel.

    redis-py bounds each send by ``socket_timeout`` with ``asyncio.wait_for``,
    and on Python 3.11 ``wait_for`` returns the finished send in place of a
    cancel that arrives in the same loop tick (python/cpython#86296).  The
    task's cancel count still rises, so a send that raised nothing while the
    count rose lost a cancel, and this raises it.  Without that, a loop that
    only a cancel ends, such as the strike monitor, would keep running, and
    leaving the Docket would wait on it forever.
    """

    async def send_packed_command(self, *args: Any, **kwargs: Any) -> None:
        task = asyncio.current_task()
        cancels = cancelling(task)
        await super().send_packed_command(*args, **kwargs)
        if cancelling(task) > cancels:
            # The command's reply is still unread, so the connection can't
            # serve another command.  redis-py closes it for the same reason
            # when a cancel interrupts a send.
            await self.disconnect(nowait=True)
            raise asyncio.CancelledError()


C = TypeVar("C", bound=AbstractConnection)


@functools.cache
def keeping_cancels(connection_class: type[C]) -> type[C]:
    """A subclass of ``connection_class`` that raises any cancel its send
    swallowed."""
    name = f"{KeepsCancels.__name__}{connection_class.__name__}"
    return cast("type[C]", type(name, (KeepsCancels, connection_class), {}))
