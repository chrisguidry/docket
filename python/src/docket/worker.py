from __future__ import annotations

import asyncio
import base64
import importlib
import logging
import os
import signal
import socket
import time
from asyncio import TaskGroup
from contextlib import AsyncExitStack, contextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from types import TracebackType
from typing import (
    Any,
    Generator,
    Mapping,
    Sequence,
    TypeAlias,
    TypedDict,
)

import cloudpickle
from opentelemetry import trace
from opentelemetry.trace import Status, StatusCode, Tracer

from ._deliveries import default_fallback_task, read_delivery
from ._cancellation import CANCEL_MSG_CLEANUP, _wait_for_event, cancel_task, cancelling
from ._lua import Arg, Key, redis_script
from ._redelivery import RedeliverySweep, renew_leases
from ._redis import RedisClient, redis_is_unavailable, without_repeated_arguments
from ._redis_streams import (
    RedisMessage,
    RedisMessageID,
    RedisReadGroupResponse,
    stream_reads,
)
from ._telemetry import suppress_instrumentation
from redis.exceptions import LockError, RedisError, ResponseError
from typing_extensions import Self

from .dependencies import (
    AdmissionBlocked,
    CompletionHandler,
    Dependency,
    FailedDependency,
    FailureHandler,
    ForcedRetry,
    Perpetual,
    Runtime,
    SharedContext,
    TaskOutcome,
    current_docket,
    current_worker,
    format_duration,
    get_annotation_dependencies,
    get_dependency_parameters,
    get_single_dependency_of_type,
    get_single_dependency_parameter_of_type,
    resolved_dependencies,
)
from .dependencies._concurrency import PARKED_DEPTH_BATCH, parked_depth
from .dependencies._perpetual import perpetual_is_live
from .dependencies._resolution import (
    detect_single_conflicts,
    prepare_task_arguments,
    validate_worker_dependencies,
)
from .docket import Docket, Execution
from ._exception_text import exception_message, record_exception
from .execution import TaskFunction, compact_signature, pickle_exception
from .instrumentation import (
    PARKED_DEPTH,
    QUEUE_DEPTH,
    REDIS_DISRUPTIONS,
    SCHEDULE_DEPTH,
    TASK_DURATION,
    TASK_PUNCTUALITY,
    TASKS_COMPLETED,
    TASKS_FAILED,
    TASKS_REDELIVERED,
    TASKS_RUNNING,
    TASKS_STARTED,
    TASKS_STRICKEN,
    TASKS_SUCCEEDED,
    TASKS_SUPERSEDED,
    healthcheck_server,
    metrics_server,
)

# Delay before retrying a task blocked by admission control (e.g., concurrency limits)
# Must be larger than redelivery_timeout to ensure atomic reschedule+ACK completes
# before Redis would consider redelivering the message
ADMISSION_BLOCKED_RETRY_DELAY = timedelta(milliseconds=100)

# Lock timeout for coordinating automatic perpetual task scheduling at startup.
# If a worker crashes while holding this lock, it expires after this many seconds.
AUTOMATIC_PERPETUAL_LOCK_TIMEOUT_SECONDS = 10
AUTOMATIC_PERPETUAL_RESEED_INTERVAL_SECONDS = 60

# Minimum TTL in seconds for Redis keys to avoid immediate expiration when
# redelivery_timeout is very small (e.g., in tests with 200ms timeouts).
MINIMUM_TTL_SECONDS = 1

# The most messages one Redis command may claim, for the delivery read and for
# the redelivery sweep's claim alike.  A larger batch trades fewer round trips
# for bigger single replies.
MESSAGE_BATCH = 1000

TaskKey: TypeAlias = str


class PubSubMessage(TypedDict):
    """Message received from Redis pub/sub pattern subscription."""

    type: str
    pattern: bytes
    channel: bytes
    data: bytes | str


@dataclass
class _ProcessingSession:
    """State scoped to one ready-to-claim Redis processing attempt."""

    stopping: asyncio.Event
    cancellation_ready: asyncio.Event
    # The task that runs the worker loop, and its cancel requests when this session
    # started.  A graceful shutdown leaves its request in place, so the count starts
    # above zero when the same task runs the worker again.
    loop_task: asyncio.Task[Any] | None = None
    loop_task_cancelling: int = 0


def _is_requested_retry(exception: BaseException) -> bool:
    """Whether the exception is a retry from `Retry.after()` or `Retry.at()`, or
    a group, such as one from an `asyncio.TaskGroup`, whose exceptions are all
    such retries."""
    if isinstance(exception, BaseExceptionGroup):
        _, others = exception.split(ForcedRetry)
        return others is None
    return isinstance(exception, ForcedRetry)


logger: logging.Logger = logging.getLogger(__name__)
tracer: Tracer = trace.get_tracer(__name__)


@redis_script
async def _stream_due_tasks(
    redis: RedisClient,
    *,
    queue_key: Key[str],
    stream_key: Key[str],
    now_timestamp: Arg[float],
    docket_prefix: Arg[str],
    batch: Arg[int],
    completed_at: Arg[str],
    ttl_seconds: Arg[int],
) -> tuple[int, int, int]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


# How many queue entries one stream_due_tasks.lua call scans, so that no one
# call blocks Redis for long.
DUE_TASKS_BATCH = 1000


class Worker:
    """A Worker executes tasks on a Docket.  You may run as many workers as you like
    to work a single Docket.

    Example:

    ```python
    async with Docket() as docket:
        async with Worker(docket) as worker:
            await worker.run_forever()
    ```

    ``message_batch`` caps how many messages one Redis command may claim: both
    the delivery read and the redelivery sweep's claim.  A larger batch costs
    fewer round trips.  It also makes Redis serialize that many whole messages
    into one reply, and makes each sweep read about ten times the batch in
    pending-list entries.  A burst larger than one batch still drains in full,
    because the poll loop reads again while slots stay free.

    By default each task's span starts a new trace and links back to the span
    that scheduled it.  With ``parent_task_spans=True`` the task's span is a
    child of the scheduling span instead, so the task appears inside the trace
    that scheduled it.  The link is kept either way.
    """

    docket: Docket
    name: str
    concurrency: int
    message_batch: int
    redelivery_timeout: timedelta
    reconnection_delay: timedelta
    minimum_check_interval: timedelta
    scheduling_resolution: timedelta
    schedule_automatic_tasks: bool
    enable_internal_instrumentation: bool
    parent_task_spans: bool
    fallback_task: TaskFunction
    dependencies: dict[str, Dependency[Any]]
    _single_conflicts: dict[TaskFunction, dict[str, FailedDependency]]

    def __init__(
        self,
        docket: Docket,
        name: str | None = None,
        concurrency: int = 10,
        redelivery_timeout: timedelta = timedelta(minutes=5),
        reconnection_delay: timedelta = timedelta(seconds=5),
        minimum_check_interval: timedelta = timedelta(milliseconds=250),
        scheduling_resolution: timedelta = timedelta(milliseconds=250),
        schedule_automatic_tasks: bool = True,
        enable_internal_instrumentation: bool = False,
        fallback_task: TaskFunction | None = None,
        dependencies: (Mapping[str, Any] | Sequence[Any] | None) = None,
        # Last in the list so that every positional call written against an
        # earlier version keeps its meaning.
        message_batch: int = MESSAGE_BATCH,
        parent_task_spans: bool = False,
    ) -> None:
        if message_batch < 1:
            raise ValueError(f"message_batch must be at least 1, got {message_batch}")

        self.docket = docket
        self.name = name or f"{socket.gethostname()}#{os.getpid()}"
        self.concurrency = concurrency
        self.message_batch = message_batch
        self.redelivery_timeout = redelivery_timeout
        self.reconnection_delay = reconnection_delay
        self.minimum_check_interval = minimum_check_interval
        self.scheduling_resolution = scheduling_resolution
        self.schedule_automatic_tasks = schedule_automatic_tasks
        self.enable_internal_instrumentation = enable_internal_instrumentation
        self.parent_task_spans = parent_task_spans
        self.fallback_task = fallback_task or default_fallback_task
        self.dependencies = validate_worker_dependencies(dependencies)
        self._single_conflicts = {}

    @contextmanager
    def _maybe_suppress_instrumentation(self) -> Generator[None, None, None]:
        """Suppress OTel auto-instrumentation for internal Redis operations.

        When enable_internal_instrumentation is False (default), this context manager
        suppresses OpenTelemetry auto-instrumentation spans for internal Redis polling
        operations like XREADGROUP, XAUTOCLAIM, and Lua script evaluations. This prevents
        thousands of noisy spans per minute from overwhelming trace storage.

        Task execution spans and user-facing operations (schedule, cancel, etc.) are
        NOT suppressed.
        """
        if not self.enable_internal_instrumentation:
            with suppress_instrumentation():
                yield
        else:  # pragma: no cover
            yield

    async def __aenter__(self) -> Self:
        self._stack = AsyncExitStack()
        await self._stack.__aenter__()

        # Events for coordinating worker loop shutdown (cleaned up last)
        self._worker_stopping = asyncio.Event()
        self._stack.callback(lambda: delattr(self, "_worker_stopping"))
        self._worker_done = asyncio.Event()
        self._stack.callback(lambda: delattr(self, "_worker_done"))
        self._worker_done.set()  # Initially done (not running)

        self._execution_counts: dict[str, int] = {}
        self._stack.callback(lambda: delattr(self, "_execution_counts"))
        self._tasks_by_key: dict[TaskKey, asyncio.Task[None]] = {}
        self._stack.callback(lambda: delattr(self, "_tasks_by_key"))
        self._cancelled_by_docket: set[asyncio.Task[None]] = set()
        self._stack.callback(lambda: delattr(self, "_cancelled_by_docket"))

        # The heartbeat task is owned by each processing attempt, not the
        # Worker context.  It starts only after that attempt can claim work.
        self._heartbeat_task: asyncio.Task[None] | None = None
        self._stack.callback(lambda: delattr(self, "_heartbeat_task"))
        self._processing_session: _ProcessingSession | None = None
        self._stack.callback(lambda: delattr(self, "_processing_session"))

        # Worker-scoped ContextVars for ambient access to docket/worker
        self._docket_token = current_docket.set(self.docket)
        self._stack.callback(lambda: current_docket.reset(self._docket_token))
        self._worker_token = current_worker.set(self)
        self._stack.callback(lambda: current_worker.reset(self._worker_token))

        # Shared context is set up last, so it's cleaned up first (LIFO)
        self._shared_context = SharedContext()
        self._stack.callback(lambda: delattr(self, "_shared_context"))
        await self._stack.enter_async_context(self._shared_context)

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        # Signal worker loop to stop and wait for it to drain
        self._worker_stopping.set()
        await self._worker_done.wait()

        # Stack handles LIFO cleanup: shared context first, then attributes
        try:
            await self._stack.__aexit__(exc_type, exc_value, traceback)
        finally:
            del self._stack

    def validate_task_dependencies(
        self,
        function: TaskFunction,
        arguments: dict[str, Any],
        annotations: Mapping[str, Sequence[Dependency[Any]]],
    ) -> dict[str, FailedDependency]:
        """Detect conflicts between task and worker ``single=True`` dependencies.

        Task-only conflicts are caught at registration by
        ``validate_dependencies``; only the task-vs-worker cross-check runs
        here.  Result is stable per ``(worker, function)``, so memoize and
        reuse on subsequent executions.
        """
        if not self.dependencies:
            return {}
        conflicts = self._single_conflicts.get(function)
        if conflicts is None:
            conflicts = detect_single_conflicts(arguments, annotations)
            self._single_conflicts[function] = conflicts
        return conflicts

    def labels(self) -> Mapping[str, str]:
        return {
            **self.docket.labels(),
            "docket.worker": self.name,
        }

    def _log_context(self) -> Mapping[str, str]:
        return {
            **self.labels(),
            "docket.queue_key": self.docket.queue_key,
            "docket.stream_key": self.docket.stream_key,
        }

    @classmethod
    async def run(
        cls,
        docket_name: str = "docket",
        url: str = "redis://localhost:6379/0",
        name: str | None = None,
        concurrency: int = 10,
        redelivery_timeout: timedelta = timedelta(minutes=5),
        reconnection_delay: timedelta = timedelta(seconds=5),
        minimum_check_interval: timedelta = timedelta(milliseconds=100),
        scheduling_resolution: timedelta = timedelta(milliseconds=250),
        schedule_automatic_tasks: bool = True,
        enable_internal_instrumentation: bool = False,
        until_finished: bool = False,
        healthcheck_port: int | None = None,
        metrics_port: int | None = None,
        tasks: list[str] = ["docket.tasks:standard_tasks"],
        fallback_task: str | None = None,
        # Append new options so that existing positional calls keep their meaning.
        message_batch: int = MESSAGE_BATCH,
        dependencies: (Mapping[str, Any] | Sequence[Any] | str | None) = None,
        parent_task_spans: bool = False,
    ) -> None:
        """Run a worker as the main entry point (CLI).

        ``dependencies`` accepts the same mapping or sequence of dependency
        instances as the constructor, or a ``module:member`` path to such a
        collection. These dependencies run around every task the worker executes.

        This method installs signal handlers for graceful shutdown since it
        assumes ownership of the event loop. When embedding Docket in another
        framework (e.g., FastAPI with uvicorn), use Worker.run_forever() or
        Worker.run_until_finished() directly - those methods do not install
        signal handlers and rely on the framework to handle shutdown signals.
        """
        # Parse fallback_task string if provided (module:function format)
        resolved_fallback_task: TaskFunction | None = None
        if fallback_task:
            module_name, _, member_name = fallback_task.rpartition(":")
            module = importlib.import_module(module_name)
            resolved_fallback_task = getattr(module, member_name)

        if dependencies == "":
            dependencies = None
        elif isinstance(dependencies, str):
            module_name, _, member_name = dependencies.rpartition(":")
            module = importlib.import_module(module_name)
            dependencies = getattr(module, member_name)

        with (
            healthcheck_server(port=healthcheck_port),
            metrics_server(port=metrics_port),
        ):
            async with Docket(
                name=docket_name,
                url=url,
                enable_internal_instrumentation=enable_internal_instrumentation,
            ) as docket:
                for task_path in tasks:
                    docket.register_collection(task_path)

                async with (
                    Worker(  # pragma: no branch - context manager exit varies across interpreters
                        docket=docket,
                        name=name,
                        concurrency=concurrency,
                        message_batch=message_batch,
                        redelivery_timeout=redelivery_timeout,
                        reconnection_delay=reconnection_delay,
                        minimum_check_interval=minimum_check_interval,
                        scheduling_resolution=scheduling_resolution,
                        schedule_automatic_tasks=schedule_automatic_tasks,
                        enable_internal_instrumentation=enable_internal_instrumentation,
                        fallback_task=resolved_fallback_task,
                        dependencies=dependencies,
                        parent_task_spans=parent_task_spans,
                    ) as worker
                ):
                    # Install signal handlers for graceful shutdown.
                    # This is only appropriate when we own the event loop (CLI entry point).
                    # Embedded usage should let the framework handle signals.
                    loop = asyncio.get_running_loop()
                    run_task: asyncio.Task[None] | None = None

                    def handle_shutdown(sig_name: str) -> None:  # pragma: no cover
                        logger.info(
                            "Received %s, initiating graceful shutdown...", sig_name
                        )
                        if run_task and not run_task.done():
                            run_task.cancel()

                    try:  # pragma: no cover
                        loop.add_signal_handler(
                            signal.SIGTERM, lambda: handle_shutdown("SIGTERM")
                        )
                        loop.add_signal_handler(
                            signal.SIGINT, lambda: handle_shutdown("SIGINT")
                        )
                    except NotImplementedError:  # pragma: no cover
                        pass  # Windows doesn't support loop signal handlers

                    try:
                        if until_finished:
                            run_task = asyncio.create_task(
                                worker.run_until_finished(),
                                name=f"{docket_name} - worker",
                            )
                        else:
                            run_task = asyncio.create_task(
                                worker.run_forever(),
                                name=f"{docket_name} - worker",
                            )  # pragma: no cover
                        await run_task
                    except asyncio.CancelledError:  # pragma: no cover
                        pass
                    finally:
                        try:  # pragma: no cover
                            loop.remove_signal_handler(signal.SIGTERM)
                            loop.remove_signal_handler(signal.SIGINT)
                        except NotImplementedError:  # pragma: no cover
                            pass

    async def run_until_finished(self) -> None:
        """Run the worker until there are no more tasks to process.

        Note: this will not return if any task uses the `Perpetual` dependency
        and does not cancel itself, since perpetuals usually reschedule themselves
        on completion.  For testing perpetual tasks, use `run_at_most` to bound
        iterations per key.
        """
        return await self._run(forever=False)

    async def run_forever(self) -> None:
        """Run the worker indefinitely."""
        return await self._run(forever=True)  # pragma: no cover

    _execution_counts: dict[str, int]

    async def run_at_most(self, iterations_by_key: Mapping[str, int]) -> None:
        """
        Run the worker until there are no more tasks to process, but limit specified
        task keys to a maximum number of iterations.

        This is particularly useful for testing self-perpetuating tasks that would
        otherwise run indefinitely.

        Args:
            iterations_by_key: Maps task keys to their maximum allowed executions

        Example:

        ```python
        execution = await docket.add(my_perpetual)()
        await worker.run_at_most({execution.key: 3})
        ```
        """
        self._execution_counts = {key: 0 for key in iterations_by_key}

        def has_reached_max_iterations(execution: Execution) -> bool:
            key = execution.key

            if key not in iterations_by_key:
                return False

            if self._execution_counts[key] >= iterations_by_key[key]:
                return True

            return False

        self.docket.strike_list.add_condition(has_reached_max_iterations)
        try:
            await self.run_until_finished()
        finally:
            self.docket.strike_list.remove_condition(has_reached_max_iterations)
            self._execution_counts = {}

    async def _run(self, forever: bool = False) -> None:
        self._startup_log()
        self._worker_stopping.clear()
        self._worker_done.clear()
        stopping = self._worker_stopping
        try:
            while not stopping.is_set():  # pragma: no branch
                try:
                    async with self.docket.redis() as redis:
                        return await self._worker_loop(redis, forever=forever)
                except (RedisError, BaseExceptionGroup) as error:
                    # Redis trouble never ends the worker: it logs, counts
                    # the disruption, waits out the delay, and tries again
                    # for as long as the outage lasts.  Only a bug, a
                    # non-Redis error, reaches the caller.
                    if not redis_is_unavailable(error):
                        raise
                    if stopping.is_set():
                        return
                    if not self.docket._redis.is_connected:
                        # The docket closed while this worker was still
                        # running, so there is nothing to reconnect to.
                        logger.debug(
                            "Docket connection is closed, stopping worker",
                            extra=self._log_context(),
                        )
                        return
                    REDIS_DISRUPTIONS.add(1, self.labels())
                    logger.warning(
                        "Redis is unavailable, retrying in %s...",
                        self.reconnection_delay,
                        exc_info=True,
                    )
                    if await _wait_for_event(
                        stopping, self.reconnection_delay.total_seconds()
                    ):
                        return
        finally:
            self._worker_done.set()

    def _dependency_lifecycle_classes(self) -> list[type[Dependency[Any]]]:
        """Discover Dependency subclasses (used by registered tasks or worker
        dependencies) that declare a ``worker_lifecycle`` classmethod.

        The hook lets dependencies do worker-scoped setup/teardown -- start
        background subscribers, register internal tasks, etc. -- without the
        Worker needing to know anything specific about them.  Each class's
        lifecycle is invoked at most once per worker lifetime, regardless of
        how many tasks reference it.
        """
        seen: set[type[Dependency[Any]]] = set()
        ordered: list[type[Dependency[Any]]] = []

        def consider(dep: Dependency[Any]) -> None:
            cls = type(dep)
            if cls in seen or not hasattr(cls, "worker_lifecycle"):
                return
            seen.add(cls)
            ordered.append(cls)

        for task_func in self.docket.tasks.values():
            try:
                supplied = get_dependency_parameters(task_func)
            except (ValueError, TypeError):  # pragma: no cover
                continue
            for dep in supplied.values():
                consider(dep)
            for deps in get_annotation_dependencies(task_func).values():
                for dep in deps:
                    consider(dep)

        for dep in (self.dependencies or {}).values():
            consider(dep)

        return ordered

    async def _worker_loop(self, redis: RedisClient, forever: bool = False):
        session = _ProcessingSession(
            stopping=asyncio.Event(),
            cancellation_ready=asyncio.Event(),
            loop_task=asyncio.current_task(),
            loop_task_cancelling=cancelling(asyncio.current_task()),
        )
        self._processing_session = session
        stopping = self._worker_stopping
        active_tasks: dict[asyncio.Task[None], RedisMessageID] = {}
        task_executions: dict[asyncio.Task[None], Execution] = {}
        available_slots = self.concurrency
        redelivery_sweep = RedeliverySweep(
            self.docket,
            worker_name=self.name,
            redelivery_timeout=self.redelivery_timeout,
            message_batch=self.message_batch,
        )
        log_context = self._log_context()

        async def check_for_work() -> bool:
            logger.debug("Checking for work", extra=log_context)
            async with redis.pipeline() as pipeline:
                pipeline.xlen(self.docket.stream_key)
                pipeline.zcard(self.docket.queue_key)
                results: list[int] = await pipeline.execute()
                stream_len = results[0]
                queue_len = results[1]
                return stream_len > 0 or queue_len > 0

        async def get_redeliveries(redis: RedisClient) -> RedisReadGroupResponse:
            logger.debug("Getting redeliveries", extra=log_context)
            with self._maybe_suppress_instrumentation():
                redeliveries = await redelivery_sweep.claim(redis, available_slots)
            # The poll loop reads this sentinel stream name to mark the
            # messages it starts as redeliveries.
            return [(b"__redelivery__", redeliveries)]

        async def get_new_deliveries(redis: RedisClient) -> RedisReadGroupResponse:
            logger.debug("Getting new deliveries", extra=log_context)
            try:
                with self._maybe_suppress_instrumentation():
                    result = await redis.xreadgroup(
                        groupname=self.docket.worker_group_name,
                        consumername=self.name,
                        streams={self.docket.stream_key: ">"},
                        block=int(self.minimum_check_interval.total_seconds() * 1000),
                        count=min(available_slots, self.message_batch),
                    )
            except ResponseError as e:
                if "NOGROUP" in str(e):
                    await self.docket._ensure_stream_and_group()
                    return await get_new_deliveries(redis)
                raise  # pragma: no cover
            return stream_reads(result)

        async def start_task(
            message_id: RedisMessageID,
            message: RedisMessage,
            is_redelivery: bool = False,
        ) -> None:
            execution = await read_delivery(
                self.docket,
                redis,
                message_id,
                message,
                redelivered=is_redelivery,
                fallback_task=self.fallback_task,
                log_context=log_context,
            )
            if execution is None:
                return

            task = asyncio.create_task(
                self._execute(execution, session),
                name=f"{self.docket.name} - task:{execution.key}",
            )
            active_tasks[task] = message_id
            task_executions[task] = execution
            self._tasks_by_key[execution.key] = task

            nonlocal available_slots
            available_slots -= 1

        async def process_completed_tasks() -> None:
            completed_tasks = {task for task in active_tasks if task.done()}
            for task in completed_tasks:
                message_id = active_tasks.pop(task)
                execution = task_executions.pop(task)
                # A replacement or a perpetual task's next run may hold this
                # key's entry by now, and docket.cancel() finds that run by it.
                if self._tasks_by_key.get(execution.key) is task:
                    del self._tasks_by_key[execution.key]
                cancelled_by_docket = task in self._cancelled_by_docket
                self._cancelled_by_docket.discard(task)
                if task.cancelled():
                    # A cancel before the claim, or one during shutdown that
                    # docket.cancel() did not send, ends the task cancelled.
                    # Awaiting the task would raise that CancelledError here,
                    # and this loop would stop as if it were shut down.  For a
                    # docket.cancel(), marking the task cancelled acknowledges
                    # its message.  It also publishes the cancelled state, which
                    # docket.cancel() leaves to the worker once the claim has
                    # run.  After any other cancel, the loop writes nothing, and
                    # the message stays pending for redelivery.
                    if cancelled_by_docket:
                        await execution.mark_as_cancelled()
                    continue
                try:
                    await task
                except AdmissionBlocked as e:
                    if e.handled:
                        # The admission gate already handled the task --
                        # including acking the stream message -- so there is
                        # nothing more to do here.
                        continue
                    elif e.reschedule:
                        delay = e.retry_delay or ADMISSION_BLOCKED_RETRY_DELAY
                        logger.debug(
                            "⏳ Task %s blocked by admission control, rescheduling",
                            e.execution.key,
                            extra=log_context,
                        )
                        e.execution.when = datetime.now(timezone.utc) + delay
                        await e.execution.schedule(reschedule_message=message_id)
                    else:
                        logger.debug(
                            "⏭ Task %s blocked by admission control, dropping",
                            e.execution.key,
                            extra=log_context,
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

        redis_error: RedisError | None = None
        try:
            async with AsyncExitStack() as dependency_stack:
                # Each Dependency class used by a registered task may declare
                # a ``worker_lifecycle`` classmethod that returns an async
                # context manager.  We enter all of them around the worker's
                # main loop so dependency-owned background work (subscribers,
                # housekeeping tasks, etc.) gets started up and torn down in
                # lockstep with the worker.  Worker stays dependency-agnostic.
                for dep_cls in self._dependency_lifecycle_classes():
                    cm = dep_cls.worker_lifecycle(self.docket, self)  # ty: ignore[missing-attribute]
                    if cm is not None:
                        await dependency_stack.enter_async_context(cm)

                async with TaskGroup() as infra, AsyncExitStack() as on_exit:
                    # However this block ends, the infrastructure tasks see
                    # session.stopping before the group waits for them.  They
                    # must not depend on the group's cancel: on Python 3.10,
                    # redis-py's read timeout can swallow a cancel that lands
                    # in the same step, and the group would wait forever.
                    on_exit.callback(session.stopping.set)

                    # Start cancellation listener and wait for it to be ready
                    infra.create_task(
                        self._cancellation_listener(),
                        name=f"{self.docket.name} - cancellation listener",
                    )
                    while (
                        not session.cancellation_ready.is_set()
                        and not stopping.is_set()
                    ):
                        await _wait_for_event(session.cancellation_ready, 0.1)
                    if stopping.is_set():
                        return
                    # A strike written before the worker started must stop
                    # its tasks, so nothing runs until the strike stream is
                    # read.  That takes as long as Redis is unreachable, so
                    # a stopping worker does not wait for it.
                    strikes_loaded = asyncio.ensure_future(
                        self.docket.wait_for_strikes_loaded()
                    )
                    try:
                        while not strikes_loaded.done() and not stopping.is_set():
                            await asyncio.wait([strikes_loaded], timeout=0.1)
                    finally:
                        strikes_loaded.cancel()
                    if stopping.is_set():
                        return
                    if self.schedule_automatic_tasks:
                        try:
                            await self._schedule_all_automatic_perpetual_tasks()
                        except RedisError as error:
                            # Seeding could not use Redis.  Hold the error,
                            # skip the rest of the startup so no infrastructure
                            # task starts against a Redis that just failed,
                            # and re-raise it bare below for _run to retry.
                            redis_error = error
                        else:
                            infra.create_task(
                                self._reseed_automatic_perpetual_tasks_loop(),
                                name=f"{self.docket.name} - automatic perpetual reseed",
                            )
                    # The false branch jumps to the end of the async with,
                    # and how coverage sees that exit varies across interpreters.
                    if redis_error is None:  # pragma: no branch
                        infra.create_task(
                            self._scheduler_loop(redis),
                            name=f"{self.docket.name} - scheduler",
                        )
                        infra.create_task(
                            self._renew_leases(redis, active_tasks),
                            name=f"{self.docket.name} - lease renewal",
                        )
                        self._heartbeat_task = asyncio.create_task(
                            self._heartbeat(),
                            name=f"{self.docket.name} - heartbeat",
                        )
                        has_work: bool = True
                        while (
                            forever or has_work or active_tasks
                        ) and not stopping.is_set():
                            try:
                                await process_completed_tasks()
                                available_slots = self.concurrency - len(active_tasks)
                                if available_slots <= 0:
                                    # Wake as soon as a task frees a slot.
                                    await asyncio.wait(
                                        active_tasks,
                                        timeout=self.minimum_check_interval.total_seconds(),
                                        return_when=asyncio.FIRST_COMPLETED,
                                    )
                                    continue
                                sources = [get_new_deliveries]
                                with self._maybe_suppress_instrumentation():
                                    sweep_due = await redelivery_sweep.due(redis)
                                if sweep_due:
                                    sources.insert(0, get_redeliveries)
                                for source in sources:
                                    for stream_key, messages in await source(redis):
                                        is_redelivery = stream_key == b"__redelivery__"
                                        for message_id, message in messages:
                                            if not message:  # pragma: no cover
                                                continue

                                            await start_task(
                                                message_id, message, is_redelivery
                                            )

                                    if available_slots <= 0:
                                        break

                                if not forever and not active_tasks:
                                    has_work = await check_for_work()
                            except RedisError as error:
                                # Redis dropped, timed out, or refused one of
                                # the worker's own calls: the polling read, the
                                # redelivery sweep, or the acknowledgement of a
                                # finished task.  Stop the loop and let _run
                                # wait and reconnect; in-flight tasks still
                                # drain in the finally below, and a message
                                # whose acknowledgement failed stays pending
                                # until the redelivery sweep claims it again.
                                redis_error = error
                                break

            # A Redis error caught above leaves the TaskGroup intact (no
            # exception escaped it), so re-raise it here on its own for _run
            # to catch and retry on.
            if redis_error is not None:
                raise redis_error
        except asyncio.CancelledError:
            if active_tasks:  # pragma: no cover
                logger.info(
                    "Shutdown requested, finishing %d active tasks...",
                    len(active_tasks),
                    extra=log_context,
                )
            raise
        finally:
            session.stopping.set()
            if self._heartbeat_task is not None:
                await cancel_task(self._heartbeat_task, CANCEL_MSG_CLEANUP)
            self._heartbeat_task = None
            await self._remove_heartbeat()
            if active_tasks:
                await asyncio.gather(*active_tasks, return_exceptions=True)
                await process_completed_tasks()
            if self._processing_session is session:  # pragma: no branch
                self._processing_session = None

    async def _scheduler_loop(self, redis: RedisClient) -> None:
        session = self._processing_session
        if session is None:
            return  # pragma: no cover

        log_context = self._log_context()
        while not session.stopping.is_set():  # pragma: no branch
            try:
                logger.debug("Scheduling due tasks", extra=log_context)
                # A call that scans less than one batch found every due
                # task, so the loop waits for the next tick.
                scanned = DUE_TASKS_BATCH
                while scanned >= DUE_TASKS_BATCH and not session.stopping.is_set():
                    with self._maybe_suppress_instrumentation():
                        total_work, due_work, scanned = await _stream_due_tasks(
                            redis,
                            queue_key=self.docket.queue_key,
                            stream_key=self.docket.stream_key,
                            now_timestamp=datetime.now(timezone.utc).timestamp(),
                            docket_prefix=self.docket.prefix,
                            batch=DUE_TASKS_BATCH,
                            completed_at=datetime.now(timezone.utc).isoformat(),
                            ttl_seconds=int(self.docket.execution_ttl.total_seconds()),
                        )

                    if due_work > 0:
                        logger.debug(
                            "Moved %d/%d due tasks from %s to %s",
                            due_work,
                            total_work,
                            self.docket.queue_key,
                            self.docket.stream_key,
                            extra=log_context,
                        )
            except Exception:  # pragma: no cover
                logger.exception(
                    "Error in scheduler loop",
                    exc_info=True,
                    extra=log_context,
                )

            if await _wait_for_event(
                session.stopping, self.scheduling_resolution.total_seconds()
            ):
                return

    async def _renew_leases(
        self,
        redis: RedisClient,
        active_messages: dict[asyncio.Task[None], RedisMessageID],
    ) -> None:
        """Periodically renew leases on stream messages.

        See _redelivery for how a renewal keeps XAUTOCLAIM from reclaiming a
        message that this worker is still processing.
        """
        session = self._processing_session
        if session is None:
            return  # pragma: no cover

        # Renew leases 4 times per redelivery_timeout period
        renewal_interval = self.redelivery_timeout.total_seconds() / 4

        while not session.stopping.is_set():  # pragma: no branch
            if await _wait_for_event(session.stopping, renewal_interval):
                return

            message_ids = list(active_messages.values())
            if not message_ids:
                continue

            with self._maybe_suppress_instrumentation():
                await renew_leases(
                    redis,
                    stream_key=self.docket.stream_key,
                    group_name=self.docket.worker_group_name,
                    consumer_name=self.name,
                    message_ids=message_ids,
                )

    async def _reseed_automatic_perpetual_tasks_loop(self) -> None:
        """Periodically re-sow automatic perpetuals so a chain severed after
        startup is recovered without a full restart.

        A perpetual reschedules itself from its own completion handler, but an
        execution consumed through the unknown-task fallback (e.g. by an old
        worker mid-deploy that hasn't registered the task yet) completes without
        that handler, leaving nothing scheduled.  Re-seeding heals it: a
        ``docket.add`` under the deterministic key dedups against a live
        perpetual and only takes effect once the chain has actually been lost.
        """
        session = self._processing_session
        if session is None:
            return  # pragma: no cover

        log_context = self._log_context()

        while not session.stopping.is_set():  # pragma: no branch
            if await _wait_for_event(
                session.stopping, AUTOMATIC_PERPETUAL_RESEED_INTERVAL_SECONDS
            ):
                return

            try:
                await self._schedule_all_automatic_perpetual_tasks()
            except Exception:  # pragma: no cover
                logger.exception(
                    "Error re-seeding automatic perpetual tasks",
                    extra=log_context,
                )

    async def _schedule_all_automatic_perpetual_tasks(self) -> None:
        # Wait for strikes to be fully loaded before scheduling to avoid
        # scheduling struck tasks or missing restored tasks
        await self.docket.wait_for_strikes_loaded()

        async with self.docket.redis() as redis:
            try:
                async with redis.lock(
                    self.docket.key("perpetual:lock"),
                    timeout=AUTOMATIC_PERPETUAL_LOCK_TIMEOUT_SECONDS,
                    blocking=False,
                ):
                    for task_function in self.docket.tasks.values():
                        perpetual = get_single_dependency_parameter_of_type(
                            task_function, Perpetual
                        )

                        if perpetual is not None and perpetual.automatic:
                            key = task_function.__name__  # ty: ignore[missing-attribute]
                            # Skip tasks that already have a live schedule entry.
                            # add() would dedup them, but evaluating
                            # ``initial_when`` first has side effects: a Cron's
                            # iterator advances on every call, so reseeding a
                            # healthy cron would drift its schedule into the
                            # future.  Only touch a task once its chain is gone.
                            if await perpetual_is_live(self.docket, redis, key):
                                continue
                            await self.docket.add(
                                task_function, when=perpetual.initial_when, key=key
                            )()
            except LockError:  # pragma: no cover
                return

    async def _delete_known_task(
        self, redis: RedisClient, execution: Execution
    ) -> None:
        logger.debug("Deleting known task", extra=self._log_context())
        # Delete known/stream_id from runs hash to allow task rescheduling
        runs_key = self.docket.runs_key(execution.key)
        await redis.hdel(runs_key, "known", "stream_id")

        # TODO: Remove in next breaking release (v0.14.0) - legacy key cleanup
        known_task_key = self.docket.known_task_key(execution.key)
        stream_id_key = self.docket.stream_id_key(execution.key)
        await redis.delete(known_task_key, stream_id_key)

    async def _execute(self, execution: Execution, session: _ProcessingSession) -> None:
        log_context = {**self._log_context(), **execution.specific_labels()}
        counter_labels = {**self.labels(), **execution.general_labels()}

        call = execution.call_repr()

        if self.docket.strike_list.is_stricken(execution):
            async with self.docket.redis() as redis:
                await self._delete_known_task(redis, execution)

            await execution.mark_as_cancelled()
            logger.warning("🗙 %s", call, extra=log_context)
            TASKS_STRICKEN.add(1, counter_labels | {"docket.where": "worker"})
            return

        # Atomically check supersession and claim task in a single round-trip.
        # docket.cancel() already counted a cancelled task, so skip the counter.
        if not await execution.claim(self.name):
            if execution._refused_as_cancelled:
                logger.info("✗ %s (cancelled)", call, extra=log_context)
                return
            logger.info("↬ %s (superseded)", call, extra=log_context)
            TASKS_SUPERSEDED.add(1, counter_labels | {"docket.where": "worker"})
            return

        if execution.key in self._execution_counts:
            self._execution_counts[execution.key] += 1

        start = time.time()
        punctuality = start - execution.when.timestamp()
        log_context = {**log_context, "punctuality": punctuality}
        duration = 0.0

        TASKS_STARTED.add(1, counter_labels)
        if execution.redelivered:
            TASKS_REDELIVERED.add(1, counter_labels)
        TASKS_RUNNING.add(1, counter_labels)
        TASK_PUNCTUALITY.record(punctuality, counter_labels)

        arrow = "↬" if execution.attempt > 1 else "↪"
        logger.info(
            "%s [%s] %s", arrow, format_duration(punctuality), call, extra=log_context
        )

        dependencies: dict[str, Dependency] = {}

        with tracer.start_as_current_span(
            execution.function_name,
            context=execution.trace_context if self.parent_task_spans else None,
            kind=trace.SpanKind.CONSUMER,
            attributes={
                **self.labels(),
                **execution.specific_labels(),
                "code.function.name": execution.function_name,
            },
            links=execution.incoming_span_links(),
        ) as span:
            try:
                async with resolved_dependencies(self, execution) as dependencies:
                    dependency_failures = {
                        k: v
                        for k, v in dependencies.items()
                        if isinstance(v, FailedDependency)
                    }

                    # Check for AdmissionBlocked - re-raise directly (not wrapped in ExceptionGroup)
                    # This happens when ConcurrencyLimit couldn't acquire a slot
                    for failure in dependency_failures.values():
                        if isinstance(failure.error, AdmissionBlocked):
                            raise failure.error

                    # Arguments that could not be unpickled fail the run as
                    # the task would by raising, so its Retry and Perpetual
                    # act on the failure.  This comes before the dependency
                    # failures, which the missing arguments can cause.
                    if execution.arguments_error is not None:
                        raise execution.arguments_error

                    if dependency_failures:
                        raise ExceptionGroup(
                            (
                                "Failed to resolve dependencies for parameter(s): "
                                + ", ".join(
                                    failure.parameter
                                    for failure in dependency_failures.values()
                                )
                            ),
                            [
                                dependency.error
                                for dependency in dependency_failures.values()
                            ],
                        )

                    # Worker-level deps live in the resolved dict under synthetic
                    # ``__worker_dep__`` keys and must not be passed to the task body.
                    task_dependencies = {
                        k: v
                        for k, v in dependencies.items()
                        if not k.startswith("__worker_dep__")
                    }
                    final_args, final_kwargs = prepare_task_arguments(
                        execution, task_dependencies
                    )
                    # Check for a Runtime dependency (e.g., Timeout) that controls execution
                    runtime = get_single_dependency_of_type(dependencies, Runtime)
                    if runtime:
                        result = await runtime.run(
                            execution,
                            execution.function,
                            final_args,
                            final_kwargs,
                        )
                    else:
                        result = await execution.function(*final_args, **final_kwargs)

                    duration = log_context["duration"] = time.time() - start
                    TASKS_SUCCEEDED.add(1, counter_labels)

                    span.set_status(Status(StatusCode.OK))

                    # Check for completion handler (e.g., Perpetual)
                    completion_handler = get_single_dependency_of_type(
                        dependencies, CompletionHandler
                    )
                    outcome = TaskOutcome(
                        duration=timedelta(seconds=duration),
                        result=result,
                    )
                    if completion_handler and await completion_handler.on_complete(
                        execution, outcome
                    ):
                        # Handler took responsibility (rescheduled, logged, recorded
                        # metrics).  A handler that already ended the run, as a
                        # superseded Perpetual does, must not publish a second end.
                        if not execution._ended:
                            await execution.mark_as_completed(result_key=None)
                    else:
                        # No handler or handler didn't handle - normal completion
                        result_key = None
                        if result is not None and self.docket.execution_ttl:
                            # Serialize and store result
                            pickled_result = cloudpickle.dumps(result)
                            # Base64-encode for JSON serialization
                            encoded_result = base64.b64encode(pickled_result).decode(
                                "ascii"
                            )
                            # Each run stores under its own generation, so a replaced run
                            # that finishes last writes where nobody reads: terminal.lua
                            # leaves a superseded run's result_key out of the run state.
                            result_key = f"{execution.key}:{execution.generation}"
                            ttl_seconds = int(self.docket.execution_ttl.total_seconds())
                            await self.docket.result_storage.put(
                                result_key, {"data": encoded_result}, ttl=ttl_seconds
                            )
                        await execution.mark_as_completed(result_key=result_key)
                        logger.info(
                            "↩ [%s] %s",
                            format_duration(duration),
                            call,
                            extra=log_context,
                        )
            except AdmissionBlocked:
                # Admission control (e.g. ConcurrencyLimit) is a rescheduling
                # signal, not a task failure. Mark the span OK before re-raising
                # so the default `set_status_on_exception` behavior of
                # `start_as_current_span` doesn't leave these executions tagged
                # ERROR in tracing backends.
                span.set_status(Status(StatusCode.OK))
                raise
            except asyncio.CancelledError:
                duration = log_context["duration"] = time.time() - start
                # A cancel during shutdown leaves the message pending for redelivery,
                # unless docket.cancel() sent it.  asyncio.run() cancels the loop task
                # and this task at once, before the drain starts.
                if asyncio.current_task() not in self._cancelled_by_docket and (
                    session.stopping.is_set()
                    or cancelling(session.loop_task) > session.loop_task_cancelling
                ):
                    raise
                span.set_status(Status(StatusCode.OK))
                await execution.mark_as_cancelled()
                logger.info(
                    "✗ [%s] %s (cancelled)",
                    format_duration(duration),
                    call,
                    extra=log_context,
                )
            except Exception as e:
                duration = log_context["duration"] = time.time() - start
                TASKS_FAILED.add(1, counter_labels)

                # A requested retry is ERROR only when no handler takes it
                requested_retry = _is_requested_retry(e)
                if not requested_retry:
                    record_exception(span, e)
                    span.set_status(Status(StatusCode.ERROR, exception_message(e)))

                outcome = TaskOutcome(
                    duration=timedelta(seconds=duration),
                    exception=e,
                )

                # Check for failure handler (e.g., Retry)
                failure_handler = get_single_dependency_of_type(
                    dependencies, FailureHandler
                )
                if failure_handler and await failure_handler.handle_failure(
                    execution, outcome
                ):
                    # Handler took responsibility: it scheduled a retry or gave way
                    # to a newer run of the key, so the run is not marked failed
                    if requested_retry:
                        span.set_status(Status(StatusCode.OK))
                else:
                    if requested_retry:
                        record_exception(span, e)
                        span.set_status(Status(StatusCode.ERROR, exception_message(e)))

                    # Not retried - check for completion handler (e.g., Perpetual)
                    completion_handler = get_single_dependency_of_type(
                        dependencies, CompletionHandler
                    )
                    if completion_handler and await completion_handler.on_complete(
                        execution, outcome
                    ):
                        # Handler took responsibility (rescheduled, logged, recorded metrics)
                        pass
                    else:
                        # No handler took responsibility - log normally
                        logger.exception(
                            "↩ [%s] %s",
                            format_duration(duration),
                            call,
                            extra=log_context,
                        )

                    # A handler that already ended the run, as a superseded
                    # Perpetual does, must not publish a second end.
                    if not execution._ended:
                        # Store exception in result_storage (only when not retrying)
                        result_key = None
                        if self.docket.execution_ttl:
                            pickled_exception = pickle_exception(e)
                            # Base64-encode for JSON serialization
                            encoded_exception = base64.b64encode(
                                pickled_exception
                            ).decode("ascii")
                            result_key = f"{execution.key}:{execution.generation}"
                            ttl_seconds = int(self.docket.execution_ttl.total_seconds())
                            await self.docket.result_storage.put(
                                result_key, {"data": encoded_exception}, ttl=ttl_seconds
                            )

                        # Mark execution as failed with error message
                        error_msg = f"{type(e).__name__}: {exception_message(e)}"
                        await execution.mark_as_failed(error_msg, result_key=result_key)
            finally:
                TASKS_RUNNING.add(-1, counter_labels)
                TASKS_COMPLETED.add(1, counter_labels)
                TASK_DURATION.record(duration, counter_labels)

    def _startup_log(self) -> None:
        logger.info("Starting worker %r with the following tasks:", self.name)
        for task_name, task in self.docket.tasks.items():
            logger.info("* %s(%s)", task_name, compact_signature(task))

    @property
    def workers_set(self) -> str:
        return self.docket.workers_set

    def worker_tasks_set(self, worker_name: str) -> str:
        return self.docket.worker_tasks_set(worker_name)

    def task_workers_set(self, task_name: str) -> str:
        return self.docket.task_workers_set(task_name)

    async def _remove_heartbeat(self) -> None:
        try:
            async with self.docket.redis() as r, r.pipeline() as pipeline:
                pipeline.zrem(self.workers_set, self.name)
                for task_name in self.docket.tasks:
                    pipeline.zrem(self.task_workers_set(task_name), self.name)
                pipeline.delete(self.worker_tasks_set(self.name))
                await pipeline.execute()
        except RedisError:
            # A worker that loses Redis on the way out ages out on its own:
            # every other heartbeat prunes members older than the missed
            # heartbeat window, and the worker's task set carries a TTL.
            logger.debug(
                "Could not clear worker heartbeat, Redis is unavailable",
                extra=self._log_context(),
            )
        except Exception:
            logger.exception(
                "Error clearing worker heartbeat",
                exc_info=True,
                extra=self._log_context(),
            )

    async def _heartbeat(self) -> None:
        session = self._processing_session
        if session is None:
            return  # pragma: no cover

        parked_cursor = 0
        while not session.stopping.is_set():  # pragma: no branch
            try:
                now = datetime.now(timezone.utc).timestamp()
                maximum_age = (
                    self.docket.heartbeat_interval * self.docket.missed_heartbeats
                )
                oldest = now - maximum_age.total_seconds()

                task_names = list(self.docket.tasks)

                async with self.docket.redis() as r:
                    with self._maybe_suppress_instrumentation():
                        async with r.pipeline() as pipeline:
                            pipeline.zremrangebyscore(self.workers_set, 0, oldest)
                            pipeline.zadd(self.workers_set, {self.name: now})

                            for task_name in task_names:
                                task_workers_set = self.task_workers_set(task_name)
                                pipeline.zremrangebyscore(task_workers_set, 0, oldest)
                                pipeline.zadd(task_workers_set, {self.name: now})

                            pipeline.sadd(self.worker_tasks_set(self.name), *task_names)
                            pipeline.expire(
                                self.worker_tasks_set(self.name),
                                max(
                                    maximum_age, timedelta(seconds=MINIMUM_TTL_SECONDS)
                                ),
                            )

                            await pipeline.execute()

                        async with r.pipeline() as pipeline:
                            pipeline.xlen(self.docket.stream_key)
                            pipeline.zcount(self.docket.queue_key, 0, now)
                            pipeline.zcount(self.docket.queue_key, now, "+inf")

                            results: list[int] = await pipeline.execute()

                    stream_depth = results[0]
                    overdue_depth = results[1]
                    schedule_depth = results[2]

                    QUEUE_DEPTH.set(stream_depth + overdue_depth, self.docket.labels())
                    SCHEDULE_DEPTH.set(schedule_depth, self.docket.labels())

                    # After the other depths, so that a failure here leaves
                    # them reported.
                    with self._maybe_suppress_instrumentation():
                        parked = await parked_depth(self.docket, r, parked_cursor)
                    PARKED_DEPTH.set(parked, self.docket.labels())

            except asyncio.CancelledError:  # pragma: no cover
                return
            except RedisError:
                REDIS_DISRUPTIONS.add(1, self.labels())
                logger.exception(
                    "Error sending worker heartbeat",
                    exc_info=True,
                    extra=self._log_context(),
                )
            except Exception:  # pragma: no cover
                logger.exception(
                    "Error sending worker heartbeat",
                    exc_info=True,
                    extra=self._log_context(),
                )

            # Advances on every beat, so a batch whose read fails is skipped
            # on the next beat instead of being retried forever.
            parked_cursor += PARKED_DEPTH_BATCH

            if await _wait_for_event(
                session.stopping, self.docket.heartbeat_interval.total_seconds()
            ):
                return

    async def _cancellation_listener(self) -> None:
        session = self._processing_session
        if session is None:
            return  # pragma: no cover

        cancel_pattern = self.docket.key("cancel:*")
        log_context = self._log_context()
        while not session.stopping.is_set():
            try:
                async with self.docket._subscription(
                    patterns=[cancel_pattern]
                ) as subscription:
                    # The server has confirmed the subscription, so
                    # cancellations published from here on will be delivered.
                    session.cancellation_ready.set()
                    while not session.stopping.is_set():  # pragma: no branch
                        message = await subscription.get_message(timeout=0.1)
                        if message is None:
                            continue  # pragma: no cover - CPython gh-106749
                        await self._handle_cancellation(message)  # ty: ignore[invalid-argument-type]
            except RedisError as error:
                if session.stopping.is_set():
                    return  # pragma: no cover
                REDIS_DISRUPTIONS.add(1, self.labels())
                logger.warning(
                    "Redis error in cancellation listener, reconnecting... (%s: %s)",
                    type(error).__name__,
                    without_repeated_arguments(error),
                    extra=log_context,
                )
                if await _wait_for_event(session.stopping, 1):
                    return
            except Exception:
                if session.stopping.is_set():
                    return  # pragma: no cover
                logger.exception("Error in cancellation listener", extra=log_context)
                if await _wait_for_event(session.stopping, 1):
                    return

    async def _handle_cancellation(self, message: PubSubMessage) -> None:
        """Handle a cancellation message by cancelling the matching task."""
        data = message["data"]
        try:
            key: TaskKey = data.decode() if isinstance(data, bytes) else data
        except UnicodeDecodeError:  # Docket publishes task keys, which are text
            return

        task = self._tasks_by_key.get(key)
        # A cancel can arrive twice: once from Docket.cancel() and once from a
        # worker that refuses to claim the cancelled task.  A second
        # Task.cancel() would interrupt the task's cleanup.
        if task is None or task in self._cancelled_by_docket:
            return
        logger.info("Cancelling running task %r", key, extra=self._log_context())
        self._cancelled_by_docket.add(task)
        task.cancel()
