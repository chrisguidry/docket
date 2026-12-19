"""The tasks a worker is responsible for until its current Redis session ends."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Coroutine
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from redis.exceptions import RedisError

from ._cancellation import cancelling
from ._deliveries import read_delivery
from ._lua import Arg, Key, redis_script
from ._redis import RedisClient
from ._redis_streams import RedisMessage, RedisMessageID, RedisReadGroupResponse
from .dependencies import AdmissionBlocked

if TYPE_CHECKING:
    from .execution import Execution
    from .worker import Worker

logger = logging.getLogger("docket.worker")
ADMISSION_BLOCKED_RETRY_DELAY = timedelta(milliseconds=100)


@dataclass
class _ProcessingSession:
    """State scoped to one ready-to-claim Redis processing attempt."""

    stopping: asyncio.Event
    cancellation_ready: asyncio.Event
    draining: asyncio.Event = field(default_factory=asyncio.Event)
    active: dict[asyncio.Task[None], RedisMessageID] = field(default_factory=dict)
    executions: dict[asyncio.Task[None], Execution] = field(default_factory=dict)
    # The task that runs the worker loop, and its cancel requests when this session
    # started.  A graceful shutdown leaves its request in place, so the count starts
    # above zero when the same task runs the worker again.
    loop_task: asyncio.Task[Any] | None = None
    loop_task_cancelling: int = 0
    # The read the worker is waiting on, and the deliveries it has read but not
    # started.  Redis put every one of them in this worker's pending list, where
    # no other worker sees them until the redelivery timeout.
    reading: asyncio.Task[RedisReadGroupResponse] | None = None
    unstarted: dict[RedisMessageID, RedisMessage] = field(default_factory=dict)

    async def read(
        self, read: Coroutine[Any, Any, RedisReadGroupResponse]
    ) -> RedisReadGroupResponse:
        """Run a read that takes deliveries into this worker's pending list.

        A cancel interrupts the wait, never the read.  Redis puts a delivery in
        this worker's pending list when it serves the read, before the worker
        sees the reply, and cancelling the read does not withdraw it: redis-py
        closes the connection only after the cancel reaches it, and the memory
        backend keeps a cancelled read waiting for a few loop passes.  Whatever
        the read took would sit in the pending list with nobody to run it
        until the redelivery timeout.  So the read runs to the end, and
        ``hand_back_unstarted`` returns what it took.
        """
        self.reading = reading = asyncio.create_task(read)
        reply = await asyncio.shield(reading)
        self.reading = None
        self._track_unstarted(reply)
        return reply

    def _track_unstarted(self, reply: RedisReadGroupResponse) -> None:
        # Redis 6.2's XAUTOCLAIM returns a deleted message's entry with no
        # fields, and there is nothing in it to start or hand back.
        for _, messages in reply:
            self.unstarted.update(entry for entry in messages if entry[1])

    def hand_back_unstarted(
        self, worker: Worker, redis: RedisClient
    ) -> asyncio.Task[None]:
        """Start putting each delivery this worker took but never started back
        on the stream, so another worker can run it now.

        This first waits for the read in flight and hands back what it took
        too.  Redis answers a blocked read once its ``minimum_check_interval``
        block runs out, but a connection that a network partition cut silently
        never answers, because data connections have no read timeout.  So the
        wait lasts that block plus ``reconnection_delay``, the time the worker
        already gives an unresponsive Redis before trying it again, and the
        hand-backs get another ``reconnection_delay``.  Whatever is not back
        by then waits for the redelivery timeout, and a warning says so.
        """
        return asyncio.create_task(self._hand_back_unstarted(worker, redis))

    async def _hand_back_unstarted(self, worker: Worker, redis: RedisClient) -> None:
        patience = worker.reconnection_delay.total_seconds()
        reading, self.reading = self.reading, None
        if reading is not None:
            await asyncio.wait(
                [reading],
                timeout=worker.minimum_check_interval.total_seconds() + patience,
            )
            if not reading.done():
                reading.cancel()
                logger.warning(
                    "Redis did not answer the worker's last read within %s; any "
                    "task that read took waits in this worker's pending list for "
                    "the redelivery timeout",
                    worker.minimum_check_interval + worker.reconnection_delay,
                    extra=worker._log_context(),
                )
            elif not reading.cancelled() and reading.exception() is None:
                self._track_unstarted(reading.result())
        try:
            async with asyncio.timeout(patience):
                for message_id, message in list(self.unstarted.items()):
                    execution = await read_delivery(
                        worker.docket,
                        redis,
                        message_id,
                        message,
                        redelivered=b"redelivered" in message,
                        fallback_task=worker.fallback_task,
                        log_context=worker._log_context(),
                    )
                    if execution is not None and not await hand_back(
                        worker, execution, message_id
                    ):
                        await leave_for_the_next_sweep(worker, redis, message_id)
                    del self.unstarted[message_id]
        except TimeoutError:
            logger.warning(
                "Redis did not answer within %s, so the worker gave up handing "
                "back %s; they wait for the redelivery timeout",
                worker.reconnection_delay,
                list(self.unstarted),
                extra=worker._log_context(),
            )
        except RedisError:
            logger.warning(
                "Redis failed while handing back %s, leaving them for redelivery",
                list(self.unstarted),
                exc_info=True,
                extra=worker._log_context(),
            )
        self.unstarted.clear()

    async def drain(self, worker: Worker) -> None:
        # A first signal during an error drain should still let the running
        # tasks finish. Only a second signal interrupts them through gather.
        try:
            if worker._worker_stopping.is_set():
                await asyncio.gather(*self.active, return_exceptions=True)
            else:
                try:
                    await asyncio.wait(self.active)
                except asyncio.CancelledError:
                    worker._worker_stopping.set()
                    await asyncio.gather(*self.active, return_exceptions=True)
                    raise
        finally:
            await self.process_completed_tasks(worker)

    async def process_completed_tasks(self, worker: Worker) -> None:
        for task in [task for task in self.active if task.done()]:
            try:
                await self.finish(worker, task)
            except RedisError:
                if not self.draining.is_set():
                    raise
                # A refused acknowledgement leaves its message pending.
                # Finish the other deliveries and preserve the loop error
                # or cancellation that started this drain.
                logger.warning(
                    "Redis failed during the drain, leaving a task for redelivery",
                    exc_info=True,
                    extra=worker._log_context(),
                )

    async def finish(self, worker: Worker, task: asyncio.Task[None]) -> None:
        message_id = self.active.pop(task)
        execution = self.executions.pop(task)
        runs = worker._tasks_by_key[execution.key]
        runs.remove(task)
        if not runs:
            del worker._tasks_by_key[execution.key]
        cancelled_by_docket = task in worker._cancelled_by_docket
        worker._cancelled_by_docket.discard(task)
        if task.cancelled():
            # A cancellation can interrupt claim before _execute enters
            # its cancellation handler. Only docket.cancel() means the
            # caller no longer wants the task to run.
            if cancelled_by_docket:
                await execution.mark_as_cancelled()
            elif (
                self.draining.is_set()
                or cancelling(self.loop_task) > self.loop_task_cancelling
            ):
                await hand_back(worker, execution, message_id)
            return
        try:
            await task
        except AdmissionBlocked as e:
            if e.handled:
                # The admission gate already handled the task --
                # including acking the stream message -- so there is
                # nothing more to do here.
                return
            elif e.reschedule:
                delay = e.retry_delay or ADMISSION_BLOCKED_RETRY_DELAY
                logger.debug(
                    "⏳ Task %s blocked by admission control, rescheduling",
                    e.execution.key,
                    extra=worker._log_context(),
                )
                e.execution.when = datetime.now(UTC) + delay
                await e.execution.schedule(reschedule_message=message_id)
            else:
                logger.debug(
                    "⏭ Task %s blocked by admission control, dropping",
                    e.execution.key,
                    extra=worker._log_context(),
                )
                await e.execution.mark_as_cancelled()

        # Safety net: if nothing inside _execute or these except
        # handlers acked the stream message (e.g. a custom
        # FailureHandler that returned True without rescheduling or
        # calling a mark_as_* method), drive the terminal-state Lua
        # ourselves.  That atomically acks the stream entry, cleans
        # up progress, and either expires or deletes the runs hash --
        # everything a handler would have had to remember to do.
        # ``_terminal``'s supersession check makes this safe even
        # when a successor is already in flight.
        if not execution._acked:
            await execution.mark_as_failed(error=None)


async def wait_out(task: asyncio.Task[None]) -> None:
    """Wait for a task that a cancel must not interrupt, then raise any cancel
    that arrived meanwhile.  The task bounds its own run time, so a cancel waits
    at most that long."""
    interrupted = False
    while not task.done():
        try:
            await asyncio.wait([task])
        except asyncio.CancelledError:
            interrupted = True
    task.result()
    if interrupted:
        raise asyncio.CancelledError


async def leave_for_the_next_sweep(
    worker: Worker, redis: RedisClient, message_id: RedisMessageID
) -> None:
    """Make a delivery this worker holds look abandoned, so that the next
    redelivery sweep of any worker takes it.

    The requeue script refuses some deliveries, such as one whose run another
    worker claimed before it died, which the sweep that took it from that
    worker left with its idle time reset.  Without this it would wait a whole
    redelivery timeout again; with it, it waits only for the fleet's next
    sweep.  XCLAIM leaves alone a delivery that is no longer pending.
    """
    await redis.xclaim(
        worker.docket.stream_key,
        worker.docket.worker_group_name,
        worker.name,
        min_idle_time=0,
        message_ids=[message_id],
        idle=int(worker.redelivery_timeout.total_seconds() * 1000),
        justid=True,
    )
    logger.info(
        "Redis refused to put %r back on the stream; if it is still pending, "
        "the next redelivery sweep takes it",
        message_id,
        extra=worker._log_context(),
    )


async def hand_back(
    worker: Worker, execution: Execution, message_id: RedisMessageID
) -> bool:
    """Put a delivery back on the stream, and say whether Redis did."""
    docket = worker.docket
    async with docket.redis() as redis:
        return bool(
            await _requeue(
                redis,
                stream_key=docket.stream_key,
                runs_key=docket.runs_key(execution.key),
                progress_key=docket.key(f"progress:{execution.key}"),
                state_channel=docket.key(f"state:{execution.key}"),
                worker_group_name=docket.worker_group_name,
                message_id=message_id,
                worker=worker.name,
                generation=execution.generation,
                started_at=execution._claim_started_at,
                token=execution._claim_id,
                state_payload=json.dumps(
                    {
                        "type": "state",
                        "key": execution.key,
                        "state": "queued",
                        "when": execution.when.isoformat(),
                    }
                ),
            )
        )


@redis_script
async def _requeue(
    redis: RedisClient,
    *,
    stream_key: Key[str],
    runs_key: Key[str],
    progress_key: Key[str],
    state_channel: Key[str],
    worker_group_name: Arg[str],
    message_id: Arg[bytes],
    worker: Arg[str],
    generation: Arg[int],
    started_at: Arg[str],
    state_payload: Arg[str],
    token: Arg[str],
) -> int: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]
