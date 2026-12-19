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
from ._redis_streams import RedisMessageID, RedisReadGroupResponse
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
    reading: asyncio.Task[RedisReadGroupResponse] | None = None

    async def read(
        self, read: Coroutine[Any, Any, RedisReadGroupResponse]
    ) -> RedisReadGroupResponse:
        """Run a read that takes deliveries into this worker's pending list."""
        # The shield keeps a cancel from abandoning the read.  Redis can serve
        # an abandoned read before the connection closes, and that delivery
        # would wait in this worker's pending list for the redelivery timeout.
        self.reading = asyncio.create_task(read)
        reply = await asyncio.shield(self.reading)
        self.reading = None
        return reply

    async def hand_back_last_read(self, worker: Worker, redis: RedisClient) -> None:
        """Put back on the stream what a read returned after the worker stopped."""
        if self.reading is None:
            return
        try:
            reply = await self.reading
        except Exception:
            return
        try:
            for _, messages in reply:
                for message_id, message in messages:
                    execution = await read_delivery(
                        worker.docket,
                        redis,
                        message_id,
                        message,
                        redelivered=b"redelivered" in message,
                        fallback_task=worker.fallback_task,
                        log_context=worker._log_context(),
                    )
                    if execution is not None:  # pragma: no branch
                        await hand_back(worker, execution, message_id)
        except RedisError:
            # Raising would replace the cancel that is stopping the worker.
            logger.warning(
                "Could not hand back the worker's last read; its tasks wait for "
                "the redelivery timeout",
                exc_info=True,
                extra=worker._log_context(),
            )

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


async def hand_back(
    worker: Worker, execution: Execution, message_id: RedisMessageID
) -> None:
    docket = worker.docket
    async with docket.redis() as redis:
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
