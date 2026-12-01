"""Timeout dependency for tasks."""

from __future__ import annotations

import asyncio
import copy
import time
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Self

if TYPE_CHECKING:  # pragma: no cover
    from ..execution import Execution

from .._cancellation import cancel_task
from ._base import Runtime, current_docket


class Timeout(Runtime["Timeout"]):
    """Configures a timeout for a task.  You can specify the base timeout, and the
    task will be cancelled if it exceeds this duration.  The timeout may be extended
    within the context of a single running task.

    Example:

    ```python
    async def my_task(timeout: Timeout = Timeout(timedelta(seconds=10))) -> None:
        ...
    ```
    """

    base: timedelta
    _deadline: float

    def __init__(self, base: timedelta) -> None:
        """
        Args:
            base: The base timeout duration.
        """
        self.base = base

    async def __aenter__(self) -> Self:
        # Each execution gets a copy of the declared instance, with its own
        # deadline.  Copying keeps a subclass and its state without calling
        # its constructor, whose arguments may differ from this class's.
        return copy.copy(self)

    def start(self) -> None:
        self._deadline = time.monotonic() + self.base.total_seconds()

    def expired(self) -> bool:
        return time.monotonic() >= self._deadline

    def remaining(self) -> timedelta:
        """Get the remaining time until the timeout expires."""
        return timedelta(seconds=self._deadline - time.monotonic())

    def extend(self, by: timedelta | None = None) -> None:
        """Extend the timeout by a given duration.  If no duration is provided, the
        base timeout will be used.

        Args:
            by: The duration to extend the timeout by.
        """
        if by is None:
            by = self.base
        self._deadline += by.total_seconds()

    async def run(
        self,
        execution: Execution,
        function: Callable[..., Awaitable[Any]],
        args: tuple[Any, ...],
        kwargs: dict[str, Any],
    ) -> Any:
        """Execute the function with timeout enforcement."""
        self.start()

        docket = current_docket.get()
        task = asyncio.create_task(
            function(*args, **kwargs),  # ty: ignore[invalid-argument-type]
            name=f"{docket.name} - task:{execution.key}",
        )

        timed_out = False
        try:
            while True:
                if self.expired():
                    timed_out = True
                    break

                try:
                    return await asyncio.wait_for(
                        asyncio.shield(task), timeout=self.remaining().total_seconds()
                    )
                except asyncio.TimeoutError:
                    # Either the task raised TimeoutError itself, or it finished
                    # as the deadline fired; report its own outcome.
                    if task.done():
                        return task.result()
                    continue
        finally:
            if not task.done():
                timeout_reason = (
                    f"Docket task {execution.key} exceeded "
                    f"timeout of {self.base.total_seconds()}s"
                )
                await cancel_task(task, timeout_reason)
                if timed_out:  # pragma: no branch
                    raise asyncio.TimeoutError(timeout_reason)
                # Otherwise let the original exception (e.g. CancelledError) propagate
