"""How a worker turns a stream message into an execution it can run.

A message for a task the worker does not know runs the fallback task, and a
message the worker cannot read ends without running, so that it never stops
the worker that receives it.  A message whose arguments name a module or class
this worker cannot import stays pending for a worker that can.
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from typing import Any

from ._redis import RedisClient
from .dependencies import CurrentExecution, TaskLogger
from ._unpickling import MissingGlobal
from .docket import Docket, Execution, RedisMessage, RedisMessageID
from .execution import TaskFunction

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
    """The execution a delivered message carries, or None for a message this
    worker does not run.

    A message whose key, schedule, attempt, or generation cannot be read has
    no run to claim or mark failed, so it is acknowledged and deleted: its
    redelivery would reach every other worker.

    A message whose arguments need a module or class this worker cannot
    import is left pending without a claim: unpickling them raised an
    ImportError anywhere, as a lazy import in ``__setstate__`` can, or an
    AttributeError while it imported a module or looked up a module's class
    or function.  Another
    worker, or this one after a deploy, may import it, and the redelivery
    sweep hands the message out again once its redelivery timeout passes.
    Arguments that fail to unpickle for any other reason, including an
    AttributeError that an argument's own unpickling code raises, fail the
    same way everywhere, so the worker runs that execution, and its run
    fails.
    """
    try:
        # No sync: the worker's claim reads the same hashes back.
        execution = await Execution.from_message(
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
    else:
        error = execution.arguments_error
        if isinstance(error, MissingGlobal):
            error = error.__cause__
        elif not isinstance(error, ImportError):
            return execution
        logger.warning(
            "Leaving %s for another worker, because this worker cannot import "
            "its arguments: %s: %s",
            execution.call_repr(),
            type(error).__name__,
            error,
            extra={**log_context, **execution.specific_labels()},
        )
        return None
    async with redis.pipeline() as pipeline:
        pipeline.xack(docket.stream_key, docket.worker_group_name, message_id)
        pipeline.xdel(docket.stream_key, message_id)
        await pipeline.execute()
    return None
