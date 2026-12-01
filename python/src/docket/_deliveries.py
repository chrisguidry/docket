"""How a worker turns a stream message into an execution it can run.

A message for a task the worker does not know runs the fallback task, and a
message the worker cannot read ends without running, so that it never stops
the worker that receives it.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from ._redis import RedisClient
from .dependencies import CurrentExecution, TaskLogger
from .docket import Docket, Execution, RedisMessage, RedisMessageID
from .execution import TaskFunction
from .instrumentation import TASKS_FAILED

logger: logging.Logger = logging.getLogger(__name__)


async def default_fallback_task(
    *args: Any,
    execution: Execution = CurrentExecution(),
    logger: logging.LoggerAdapter[logging.Logger] = TaskLogger(),
    **kwargs: Any,
) -> None:
    """Default fallback that logs a warning and completes the task."""
    logger.warning(
        "Unknown task %r received - dropping. "
        "Register via CLI (--tasks your.module:tasks) or API (docket.register(func)).",
        execution.function_name,
    )


async def read_delivery(
    docket: Docket,
    redis: RedisClient,
    message_id: RedisMessageID,
    message: RedisMessage,
    *,
    redelivered: bool,
    fallback_task: TaskFunction,
    log_context: Mapping[str, Any],
) -> Execution | None:
    """The execution a delivered message carries, or None for a message whose
    key, schedule, attempt, or generation cannot be read.

    No run can be claimed or marked failed for such a message, so it is
    acknowledged and deleted: its redelivery would reach every other worker.
    """
    try:
        # No sync: the worker's claim reads the same hashes back.
        return await Execution.from_message(
            docket,
            message,
            redelivered=redelivered,
            fallback_task=fallback_task,
            message_id=message_id,
            sync=False,
        )
    except Exception:
        logger.exception(
            "Dropping message %r, which the worker cannot read",
            message_id,
            extra=log_context,
        )
    async with redis.pipeline() as pipeline:
        pipeline.xack(docket.stream_key, docket.worker_group_name, message_id)
        pipeline.xdel(docket.stream_key, message_id)
        await pipeline.execute()
    return None


async def fail_unreadable_arguments(
    execution: Execution,
    error: str,
    call: str,
    labels: Mapping[str, str],
    log_context: Mapping[str, Any],
) -> None:
    """Fail a claimed run whose arguments could not be unpickled, for the
    reason in ``error``.

    Every delivery reads the same bytes, so the run fails without running,
    and no retry or failure handler sees it.
    """
    TASKS_FAILED.add(1, labels)
    logger.error("↩ %s: %s", call, error, extra=log_context)
    await execution.mark_as_failed(error)
