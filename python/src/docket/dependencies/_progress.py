"""Progress reporting dependency."""

from __future__ import annotations

import copy
from typing import TYPE_CHECKING, Self

from ._base import Dependency, current_execution

if TYPE_CHECKING:  # pragma: no cover
    from ..execution import ExecutionProgress


class Progress(Dependency["Progress"]):
    """A dependency to report progress updates for the currently executing task.

    Tasks can use this to report their current progress (current/total values) and
    status messages to external observers.

    Example:

    ```python
    async def process_records(records: list, progress: Progress = Progress()) -> None:
        await progress.set_total(len(records))
        for i, record in enumerate(records):
            await process(record)
            await progress.increment()
            await progress.set_message(f"Processed {record.id}")
    ```
    """

    def __init__(self) -> None:
        self._progress: ExecutionProgress | None = None

    async def __aenter__(self) -> Self:
        # Each execution gets a copy of the declared instance, so concurrent
        # executions of the same task each report on their own progress
        # instead of whichever execution entered last.  Copying keeps a
        # subclass and its state without calling its constructor, whose
        # arguments may differ from this class's.
        progress = copy.copy(self)
        progress._progress = current_execution.get().progress
        return progress

    @property
    def _read_tracker(self) -> ExecutionProgress:
        if self._progress is not None:
            return self._progress

        # AsyncExitStack calls __aexit__ on the shared declaration. Resolve
        # the tracker in the exiting task's context so concurrent executions
        # can read their own progress. Writes still require the injected copy
        # because a late write can recreate a completed task's progress hash.
        execution = current_execution.get(None)
        assert execution is not None, "Progress must be used as a dependency"
        return execution.progress

    @property
    def current(self) -> int | None:
        """Current progress value."""
        return self._read_tracker.current

    @property
    def total(self) -> int:
        """Total/target value for progress tracking."""
        return self._read_tracker.total

    @property
    def message(self) -> str | None:
        """User-provided status message."""
        return self._read_tracker.message

    async def set_total(self, total: int) -> None:
        """Set the total/target value for progress tracking."""
        assert self._progress is not None, "Progress must be used as a dependency"
        await self._progress.set_total(total)

    async def increment(self, amount: int = 1) -> None:
        """Atomically increment the current progress value."""
        assert self._progress is not None, "Progress must be used as a dependency"
        await self._progress.increment(amount)

    async def set_message(self, message: str | None) -> None:
        """Update the progress status message."""
        assert self._progress is not None, "Progress must be used as a dependency"
        await self._progress.set_message(message)
