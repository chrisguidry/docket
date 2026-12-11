"""Perpetual task dependency."""

from __future__ import annotations

import copy
import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Self

from ._base import (
    CompletionHandler,
    TaskOutcome,
    current_docket,
    current_execution,
    current_worker,
    format_duration,
)

if TYPE_CHECKING:  # pragma: no cover
    from .._redis import RedisClient
    from ..docket import Docket
    from ..execution import Execution

from .._exception_text import exception_message
from ..execution import Disposition, ExecutionState
from ..instrumentation import TASKS_PERPETUATED, TASKS_SUPERSEDED

logger = logging.getLogger("docket.dependencies")


async def perpetual_is_live(docket: Docket, redis: RedisClient, key: str) -> bool:
    """Whether an automatic perpetual already has a live schedule entry.

    A task is live in each state where the scheduling script refuses an add
    of its key: when ``known`` is set, as it is while the task is queued or
    scheduled, or while it is running.  A worker on 0.33.1 or earlier writes
    no ``known`` when it parks a run behind a concurrency limit, leaving it
    ``scheduled`` with a waiter entry, or when a release wakes that run into
    ``queued`` with a stream message, so those states are live too.
    """
    # Four HGETs in one pipeline rather than HGETALL, which would also read
    # the task's arguments on every reseed.
    runs_key = docket.runs_key(key)
    async with redis.pipeline() as pipe:
        for field in ("known", "state", "waiter_entry_id", "stream_id"):
            pipe.hget(runs_key, field)
        known, state, waiter_entry_id, stream_id = await pipe.execute()
    return (
        known is not None
        or state == b"running"
        or (state == b"scheduled" and waiter_entry_id is not None)
        or (state == b"queued" and stream_id is not None)
    )


class Perpetual(CompletionHandler["Perpetual"]):
    """Declare a task that should be run perpetually.  Perpetual tasks are automatically
    rescheduled for the future after they finish (whether they succeed or fail).  A
    perpetual task can be scheduled at worker startup with the `automatic=True`.

    Example:

    ```python
    async def my_task(perpetual: Perpetual = Perpetual()) -> None:
        ...
    ```

    When testing perpetuals, use `Worker.run_at_most({key: N})` to bound iterations.
    Unless the task cancels itself, `run_until_finished()` will not return for a task
    that uses `Perpetual`, since the task usually reschedules itself on completion.
    """

    every: timedelta
    automatic: bool

    args: tuple[Any, ...]
    kwargs: dict[str, Any]

    cancelled: bool
    _next_when: datetime | None

    def __init__(
        self,
        every: timedelta = timedelta(0),
        automatic: bool = False,
    ) -> None:
        """
        Args:
            every: The target interval between task executions.
            automatic: If set, this task will be automatically scheduled during worker
                startup and continually through the worker's lifespan.  This ensures
                that the task will always be scheduled despite crashes and other
                adverse conditions.  Automatic tasks must not require any arguments.
                Because a running worker keeps re-establishing them, cancelling an
                automatic task only pauses it until the next reseed; use
                `Docket.strike` to stop one durably.
        """
        self.every = every
        self.automatic = automatic
        self.cancelled = False
        self._next_when = None

    async def __aenter__(self) -> Self:
        # Each attempt gets a copy of the declared instance, so what the task
        # asks of it (cancel, perpetuate, after, at) applies to that attempt
        # alone.  Copying keeps a subclass and its state without calling its
        # constructor, whose arguments may differ from this class's.  A task
        # called directly, outside a worker, receives the declared instance
        # itself, so the copy resets what cancel(), after(), and at() set.
        execution = current_execution.get()
        perpetual = copy.copy(self)
        perpetual.cancelled = False
        perpetual._next_when = None
        perpetual.args = execution.args
        perpetual.kwargs = execution.kwargs
        return perpetual

    @property
    def initial_when(self) -> datetime | None:
        """Return None to schedule for immediate execution at worker startup."""
        return None

    def cancel(self) -> None:
        self.cancelled = True

    def perpetuate(self, *args: Any, **kwargs: Any) -> None:
        self.args = args
        self.kwargs = kwargs

    def after(self, delay: timedelta) -> None:
        """Schedule the next execution after the given delay."""
        self._next_when = datetime.now(timezone.utc) + delay

    def at(self, when: datetime) -> None:
        """Schedule the next execution at the given time."""
        self._next_when = when

    async def on_complete(self, execution: Execution, outcome: TaskOutcome) -> bool:
        """Handle completion by scheduling the next execution."""
        docket = current_docket.get()

        if self.cancelled:
            # Cancel under this attempt's generation, so a replace made while
            # it ran survives the stop.
            async with docket.redis() as redis:
                cancelled = await docket._cancel(
                    redis, execution.key, execution.generation
                )
            if not cancelled:
                await self._end_superseded(execution, outcome)
                return True
            return False

        worker = current_worker.get()

        if self._next_when:
            when = self._next_when
        else:
            now = datetime.now(timezone.utc)
            when = max(now, now + self.every - outcome.duration)

        # Reschedule under this attempt's generation, so the one script both
        # checks whether someone else has taken the key and, when nobody has,
        # schedules the next run.  This runs inside this run's span, so the
        # next run's message leaves out the trace context: otherwise every run
        # would link to (or, with parent_task_spans, nest under) the one
        # before it, and a perpetual task would grow one trace forever.  A
        # run whose arguments could not be unpickled never ran, so the next
        # run carries the same pickled arguments.
        successor = await docket._replace(
            execution.function,
            when,
            execution.key,
            execution.generation,
            propagate_trace=False,
            message_arguments=execution._message_arguments,
        )(
            *self.args,
            **self.kwargs,
        )

        if successor.disposition is Disposition.SUPERSEDED:
            await self._end_superseded(execution, outcome)
            return True

        TASKS_PERPETUATED.add(1, {**worker.labels(), **execution.general_labels()})

        if outcome.exception:
            logger.error(
                "↩ [%s] %s",
                format_duration(outcome.duration.total_seconds()),
                execution.call_repr(),
                exc_info=outcome.exception,
            )

        logger.info(
            "↫ [%s] %s",
            format_duration(outcome.duration.total_seconds()),
            execution.call_repr(),
        )

        return True

    async def _end_superseded(self, execution: Execution, outcome: TaskOutcome) -> None:
        """Ends a run whose stop or reschedule gave way to a replace.  It
        publishes no state, so a caller waiting on the key waits for the
        replacement instead of taking this run as its end."""
        worker = current_worker.get()
        TASKS_SUPERSEDED.add(
            1,
            {
                **worker.labels(),
                **execution.general_labels(),
                "docket.where": "on_complete",
            },
        )
        logger.info(
            "↬ [%s] %s (superseded)",
            format_duration(outcome.duration.total_seconds()),
            execution.call_repr(),
        )
        exception = outcome.exception
        if exception is None:
            await execution._mark_as_terminal(ExecutionState.COMPLETED, publish=False)
        else:
            await execution._mark_as_terminal(
                ExecutionState.FAILED,
                error=f"{type(exception).__name__}: {exception_message(exception)}",
                publish=False,
            )
