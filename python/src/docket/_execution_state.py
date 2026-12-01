"""The lifecycle states of a task execution."""

import enum


class ExecutionState(enum.Enum):
    """Lifecycle states for task execution."""

    SCHEDULED = "scheduled"
    """Task is scheduled and waiting in the queue for its execution time."""

    QUEUED = "queued"
    """Task has been moved to the stream and is ready to be claimed by a worker."""

    RUNNING = "running"
    """Task is currently being executed by a worker."""

    COMPLETED = "completed"
    """Task execution finished successfully."""

    FAILED = "failed"
    """Task execution failed."""

    CANCELLED = "cancelled"
    """Task was explicitly cancelled before completion."""


# Pickles name a class by its module.  Releases before this module existed
# defined the enum in docket.execution and can only unpickle it from there,
# and docket.execution still exports it, so pickles keep that name.
ExecutionState.__module__ = "docket.execution"
