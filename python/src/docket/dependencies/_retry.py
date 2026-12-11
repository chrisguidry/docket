"""Retry strategies for tasks."""

from __future__ import annotations

import copy
import logging
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, NoReturn, Self

from ._base import (
    FailureHandler,
    TaskOutcome,
    current_execution,
    current_worker,
    format_duration,
)

if TYPE_CHECKING:  # pragma: no cover
    from ..execution import Execution

from .._exception_text import exception_message
from ..execution import Disposition, ExecutionState
from ..instrumentation import TASKS_RETRIED, TASKS_SUPERSEDED

logger = logging.getLogger("docket.dependencies")


class ForcedRetry(Exception):
    """Raised when a task requests a retry via `after` or `at`"""


class Retry(FailureHandler["Retry"]):
    """Configures linear retries for a task.  You can specify the total number of
    attempts (or `None` to retry indefinitely), and the delay between attempts.

    With `Perpetual` or `Cron`, the attempts apply within one run, and each run
    starts again at attempt 1.

    Subclasses can override `handle_failure` to decide which failures are
    retried.  Each attempt receives a shallow copy of the declared instance, so
    state a subclass sets in its constructor is kept, and an attribute an
    attempt assigns on its copy is not carried to the next attempt.

    Examples:

    ```python
    async def my_task(retry: Retry = Retry(attempts=3)) -> None:
        ...

    async def critical_task(retry: Retry = Retry.forever(delay=timedelta(minutes=5))) -> None:
        ...
    ```
    """

    attempts: int | None
    delay: timedelta
    attempt: int

    def __init__(
        self, attempts: int | None = 1, delay: timedelta = timedelta(0)
    ) -> None:
        """
        Args:
            attempts: The total number of attempts to make.  If `None`, the task will
                be retried indefinitely.
            delay: The delay between attempts.
        """
        self.attempts = attempts
        self.delay = delay
        self.attempt = 1

    @classmethod
    def forever(cls, delay: timedelta = timedelta(0)) -> Self:
        """Create a retry that retries indefinitely until the task succeeds.

        Example:

        ```python
        async def my_task(retry: Retry = Retry.forever(delay=timedelta(minutes=5))) -> None:
            ...
        ```
        """
        return cls(attempts=None, delay=delay)

    async def __aenter__(self) -> Self:
        # Each attempt gets a copy of the retry the task declared, so a delay
        # the task sets with after() or at() applies to that attempt alone.
        # Copying keeps the subclass and its state without calling its
        # constructor, whose arguments may differ from this class's.
        execution = current_execution.get()
        retry = copy.copy(self)
        retry.attempt = execution.attempt
        return retry

    def after(self, delay: timedelta) -> NoReturn:
        """Request a retry after the given delay."""
        self.delay = delay
        raise ForcedRetry()

    def at(self, when: datetime) -> NoReturn:
        """Request a retry at the given time."""
        now = datetime.now(timezone.utc)
        diff = when - now
        diff = diff if diff.total_seconds() >= 0 else timedelta(0)
        self.after(diff)

    def in_(self, delay: timedelta) -> NoReturn:
        """Deprecated: use after() instead."""
        self.after(delay)

    async def handle_failure(self, execution: Execution, outcome: TaskOutcome) -> bool:
        """Handle failure by scheduling a retry if attempts remain."""
        assert outcome.exception

        if self.attempts is not None and execution.attempt >= self.attempts:
            return False

        execution.when = datetime.now(timezone.utc) + self.delay
        execution.attempt += 1
        # Pass both replace=True and the original message_id.  The reschedule
        # branch handles the ACK+XDEL of the failed message when message_id is
        # set; replace=True keeps correct behavior in the (otherwise
        # impossible) case where message_id is None.  The retry carries this
        # attempt's generation, so a replace made while it ran keeps its own
        # time and arguments instead of giving way to the retry.
        disposition = await execution.schedule(
            replace=True,
            reschedule_message=execution.message_id,
            expected_generation=execution.generation,
        )

        worker = current_worker.get()
        logger.error(
            "↩ [%s] %s",
            format_duration(outcome.duration.total_seconds()),
            execution.call_repr(),
            exc_info=outcome.exception,
        )

        if disposition is Disposition.SUPERSEDED:
            TASKS_SUPERSEDED.add(
                1,
                {
                    **worker.labels(),
                    **execution.general_labels(),
                    "docket.where": "retry",
                },
            )
            logger.info(
                "↬ [%s] %s (superseded)",
                format_duration(outcome.duration.total_seconds()),
                execution.call_repr(),
            )
            # The schedule left the failed delivery pending; ending it as
            # failed acknowledges it without touching the newer run's state.
            # It publishes no state, so a caller waiting on the key waits for
            # the replacement instead of taking this failure as its end.
            exception = outcome.exception
            await execution._mark_as_terminal(
                ExecutionState.FAILED,
                error=f"{type(exception).__name__}: {exception_message(exception)}",
                publish=False,
            )
            return True

        TASKS_RETRIED.add(1, {**worker.labels(), **execution.general_labels()})

        logger.info(
            "↫ [%s] %s",
            format_duration(outcome.duration.total_seconds()),
            execution.call_repr(),
        )

        return True


class ExponentialRetry(Retry):
    """Configures exponential retries for a task.  You can specify the total number
    of attempts (or `None` to retry indefinitely), and the minimum and maximum delays
    between attempts.

    With `Perpetual` or `Cron`, the attempts apply within one run, and each run
    starts again at attempt 1.

    Examples:

    ```python
    async def my_task(retry: ExponentialRetry = ExponentialRetry(attempts=3)) -> None:
        ...

    async def critical_task(
        retry: Retry = ExponentialRetry.forever(delay=timedelta(seconds=1))
    ) -> None:
        ...
    ```
    """

    def __init__(
        self,
        attempts: int | None = 1,
        minimum_delay: timedelta = timedelta(seconds=1),
        maximum_delay: timedelta = timedelta(seconds=64),
    ) -> None:
        """
        Args:
            attempts: The total number of attempts to make.  If `None`, the task will
                be retried indefinitely.
            minimum_delay: The minimum delay between attempts.
            maximum_delay: The maximum delay between attempts.
        """
        super().__init__(attempts=attempts, delay=minimum_delay)
        self.maximum_delay = maximum_delay

    @classmethod
    def forever(
        cls,
        delay: timedelta = timedelta(seconds=1),
        maximum_delay: timedelta = timedelta(seconds=64),
    ) -> Self:
        """Create an exponential retry that retries indefinitely.

        Args:
            delay: The minimum delay between attempts (doubles each time).
            maximum_delay: The maximum delay between attempts.

        Example:

        ```python
        async def my_task(
            retry: Retry = ExponentialRetry.forever(
                delay=timedelta(seconds=1),
                maximum_delay=timedelta(minutes=10),
            )
        ) -> None:
            ...
        ```
        """
        return cls(attempts=None, minimum_delay=delay, maximum_delay=maximum_delay)

    async def __aenter__(self) -> Self:
        execution = current_execution.get()

        retry = await super().__aenter__()

        if execution.attempt > 1:
            exponent = execution.attempt - 1
            # Cap before constructing a huge integer or overflowing timedelta.
            if (
                self.delay > timedelta(0)
                and exponent >= (self.maximum_delay // self.delay).bit_length()
            ):
                retry.delay = self.maximum_delay
            else:
                calculated_delay = (
                    self.delay * (2**exponent) if self.delay else self.delay
                )
                retry.delay = min(calculated_delay, self.maximum_delay)

        return retry
