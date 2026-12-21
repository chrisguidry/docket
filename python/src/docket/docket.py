import importlib
import json
import logging
from contextlib import AsyncExitStack, asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import TracebackType
from typing import (
    Any,
    AsyncGenerator,
    Awaitable,
    Callable,
    Hashable,
    Iterable,
    Mapping,
    ParamSpec,
    TypeVar,
    overload,
)

import redis.exceptions
from key_value.aio.protocols.key_value import AsyncKeyValue
from opentelemetry import trace
from redis.credentials import CredentialProvider
from typing_extensions import Self

from ._docket_snapshot import DocketSnapshot as DocketSnapshot
from ._docket_snapshot import DocketSnapshotMixin
from ._docket_snapshot import RunningExecution as RunningExecution
from ._docket_snapshot import WorkerInfo as WorkerInfo
from ._execution_scripts import _cancel_task
from ._lua import Arg, Key, redis_script
from ._redis import (
    RedisClient,
    RedisConnection,
    RedisMessage as RedisMessage,
    RedisMessageID as RedisMessageID,
    RedisMessages as RedisMessages,
    RedisReadGroupResponse as RedisReadGroupResponse,
    RedisStream as RedisStream,
    RedisStreamID as RedisStreamID,
    RedisStreamPendingMessage as RedisStreamPendingMessage,
    is_cluster_client,
    non_transactional_pipeline,
)
from ._result_store import ResultStorage
from ._subscription import Subscription
from ._uuid7 import uuid7
from .execution import (
    Disposition,
    Execution,
    ExecutionState,
    TaskCall,
    TaskFunction,
    schedule_many,
)
from .instrumentation import (
    TASKS_ADDED,
    TASKS_CANCELLED,
    TASKS_REPLACED,
    TASKS_SCHEDULED,
    TASKS_STRICKEN,
)
from .strikelist import (
    LiteralOperator,
    Operator,
    Restore,
    Strike,
    StrikeList,
)

logger: logging.Logger = logging.getLogger(__name__)
tracer: trace.Tracer = trace.get_tracer(__name__)


@redis_script
async def _clear(
    redis: RedisClient,
    *,
    stream_key: Key[str],
    queue_key: Key[str],
    docket_prefix: Arg[str],
    completed_at: Arg[str],
    ttl_seconds: Arg[int],
    batch: Arg[int],
) -> int: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


# How many queue entries and stream messages one clear.lua call removes, so
# that no one call blocks Redis for long.
CLEAR_BATCH = 1000


P = ParamSpec("P")
R = TypeVar("R")

TaskCollection = Iterable[TaskFunction]


class Docket(DocketSnapshotMixin):
    """A Docket represents a collection of tasks that may be scheduled for later
    execution.  With a Docket, you can add, replace, and cancel tasks.
    Example:

    ```python
    async def my_task(greeting: str, recipient: str) -> None:
        print(f"{greeting}, {recipient}!")

    async with Docket() as docket:
        await docket.add(my_task)("Hello", recipient="world")
    ```
    """

    tasks: dict[str, TaskFunction]
    strike_list: StrikeList

    _redis: RedisConnection
    _result_storage: ResultStorage | None
    _stack: AsyncExitStack

    def __init__(
        self,
        name: str = "docket",
        url: str = "redis://localhost:6379/0",
        heartbeat_interval: timedelta = timedelta(seconds=2),
        missed_heartbeats: int = 5,
        execution_ttl: timedelta = timedelta(minutes=15),
        result_storage: AsyncKeyValue | None = None,
        enable_internal_instrumentation: bool = False,
        credential_provider: CredentialProvider | None = None,
    ) -> None:
        """
        Args:
            name: The name of the docket.
            url: The URL of the Redis server or in-memory backend.  For example:
                - "redis://localhost:6379/0"
                - "redis://user:password@localhost:6379/0"
                - "redis://user:password@localhost:6379/0?ssl=true"
                - "rediss://localhost:6379/0"
                - "redis+sentinel://sentinel-a:26379,sentinel-b:26379/mymaster/0"
                  (Redis Sentinel master discovery)
                - "unix:///path/to/redis.sock"
                - "memory://" (in-memory backend for testing)
                - a scheme an installed package registers as a backend in the
                  "docket.backends" entry-point group
            heartbeat_interval: How often workers send heartbeat messages to the docket.
            missed_heartbeats: How many heartbeats a worker can miss before it is
                considered dead.
            execution_ttl: How long to keep completed or failed execution state records
                in Redis before they expire. Defaults to 15 minutes.
            enable_internal_instrumentation: Whether to enable OpenTelemetry spans
                for internal Redis polling operations like strike stream monitoring.
                Defaults to False.
            credential_provider: A redis-py ``CredentialProvider`` that supplies
                the username and password for every Redis connection, in place of
                credentials in the URL.  Use it for rotating credentials such as
                Azure Entra ID tokens from ``redis-entraid``.  Ignored for
                "memory://" URLs.
        """
        self.name = name
        self.url = url
        self.heartbeat_interval = heartbeat_interval
        self.missed_heartbeats = missed_heartbeats
        self.execution_ttl = execution_ttl
        self.enable_internal_instrumentation = enable_internal_instrumentation
        self._user_result_storage = result_storage
        self.credential_provider = credential_provider
        self._redis = RedisConnection(url, credential_provider)

        from .tasks import standard_tasks

        self.tasks: dict[str, TaskFunction] = {fn.__name__: fn for fn in standard_tasks}  # ty: ignore[missing-attribute]

    @property
    def worker_group_name(self) -> str:
        return "docket-workers"

    @property
    def prefix(self) -> str:
        """Return the key prefix for this docket.

        All Redis keys for this docket are prefixed with this value.

        For Redis Cluster mode, returns a hash-tagged prefix like "{myapp}"
        to ensure all keys hash to the same slot.
        """
        return self._redis.prefix(self.name)

    def key(self, suffix: str) -> str:
        """Return a Redis key with the docket prefix.

        Args:
            suffix: The key suffix (e.g., "queue", "stream", "runs:task-123")

        Returns:
            Full Redis key like "docket:queue" or "docket:stream"
        """
        return f"{self.prefix}:{suffix}"

    async def __aenter__(self) -> Self:
        # Checked before anything changes, so that a Docket that is already open
        # keeps the strike list that is following its strikes.
        assert not self._redis.is_connected, "Docket is not reentrant"

        self.strike_list = StrikeList(
            url=self.url,
            name=self.name,
            enable_internal_instrumentation=self.enable_internal_instrumentation,
            credential_provider=self.credential_provider,
        )

        # If a step fails, the stack closes what the earlier steps opened.
        async with AsyncExitStack() as stack:
            # Connect to Redis (handles cluster vs standalone)
            await stack.enter_async_context(self._redis)

            # Connect the strike list to Redis and start monitoring
            await stack.enter_async_context(self.strike_list)

            # Initialize result storage
            if self._user_result_storage is not None:
                self.result_storage: AsyncKeyValue = self._user_result_storage
                self._result_storage = None
                # User-provided storage should handle its own initialization
                if hasattr(self.result_storage, "setup"):
                    await self.result_storage.setup()  # ty: ignore[not-callable]
            else:
                results = ResultStorage(self._redis, self.results_collection)
                await stack.enter_async_context(results)
                stack.callback(lambda: setattr(self, "_result_storage", None))
                self.result_storage = self._result_storage = results
            self._stack = stack.pop_all()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            await self._stack.__aexit__(exc_type, exc_value, traceback)
        finally:
            del self._stack

    @asynccontextmanager
    async def redis(self) -> AsyncGenerator[RedisClient, None]:
        async with self._redis.client() as r:
            yield r

    def _subscription(
        self, *, channels: Iterable[str] = (), patterns: Iterable[str] = ()
    ) -> Subscription:
        return self._redis.subscription(channels=channels, patterns=patterns)

    async def _publish(self, channel: str, message: str) -> int:
        """Publish a message to a pub/sub channel.

        This handles both standalone and cluster modes transparently.

        Args:
            channel: The pub/sub channel to publish to
            message: The message to publish

        Returns:
            Number of subscribers that received the message
        """
        return await self._redis.publish(channel, message)

    def register(self, function: TaskFunction, names: list[str] | None = None) -> None:
        """Register a task with the Docket.

        Args:
            function: The task to register.
            names: Names to register the task under. Defaults to [function.__name__].
        """
        from .dependencies import validate_dependencies

        validate_dependencies(function)

        if not names:
            names = [function.__name__]  # ty: ignore[missing-attribute]

        for name in names:
            self.tasks[name] = function

    def register_collection(self, collection_path: str) -> None:
        """
        Register a collection of tasks.

        Args:
            collection_path: A path in the format "module:collection".
        """
        module_name, _, member_name = collection_path.rpartition(":")
        module = importlib.import_module(module_name)
        collection = getattr(module, member_name)
        for function in collection:
            self.register(function)

    def labels(self) -> Mapping[str, str]:
        return {
            "docket.name": self.name,
        }

    @overload
    def add(
        self,
        function: Callable[P, Awaitable[R]],
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[P, Awaitable[Execution]]:
        """Add a task to the Docket.

        If a task with the same key is already scheduled or running, this is
        a no-op; use `replace()` to overwrite.

        Args:
            function: The task function to add.
            when: The time to schedule the task.
            key: The key to schedule the task under.
        """

    @overload
    def add(
        self,
        function: str,
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[..., Awaitable[Execution]]:
        """Add a task to the Docket.

        If a task with the same key is already scheduled or running, this is
        a no-op; use `replace()` to overwrite.

        Args:
            function: The name of a task to add.
            when: The time to schedule the task.
            key: The key to schedule the task under.
        """

    def add(
        self,
        function: Callable[P, Awaitable[R]] | str,
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[..., Awaitable[Execution]]:
        """Add a task to the Docket.

        If a task with the same key is already scheduled or running, this is
        a no-op; use `replace()` to overwrite.

        Args:
            function: The task to add.
            when: The time to schedule the task.
            key: The key to schedule the task under.

        Returns:
            A callable that, when invoked with the task's arguments, returns
            an :class:`Execution`. The returned execution's ``disposition``
            reports the outcome of the scheduling attempt:
            ``Disposition.SCHEDULED`` if the task was placed,
            ``Disposition.ALREADY_SCHEDULED`` if a task with the same key was
            already known and the prior schedule was preserved, or
            ``Disposition.STRUCK`` if a strike rule blocked the call.
        """
        function_name: str | None = None
        if isinstance(function, str):
            function_name = function
            function = self.tasks[function]
        else:
            self.register(function)

        async def scheduler(*args: P.args, **kwargs: P.kwargs) -> Execution:
            # Defaults are generated per invocation, so a stored scheduler
            # can be reused: each call is a fresh execution scheduled for
            # the moment it is made, not a duplicate of the first.
            execution = Execution(
                self,
                function,
                args,
                kwargs,
                key if key is not None else str(uuid7()),
                when if when is not None else datetime.now(timezone.utc),
                attempt=1,
                function_name=function_name,
            )

            with tracer.start_as_current_span(
                "docket.add",
                attributes={
                    **self.labels(),
                    **execution.specific_labels(),
                    "code.function.name": execution.function_name,
                },
            ) as span:
                if self._check_stricken(execution):
                    span.set_attribute(
                        "docket.disposition", execution.disposition.value
                    )
                    return execution

                # Schedule atomically (includes state record write)
                await execution.schedule(replace=False)
                span.set_attribute("docket.disposition", execution.disposition.value)

            self._record_schedule_metrics(execution, replace=False)

            return execution

        return scheduler

    @overload
    def replace(
        self,
        function: Callable[P, Awaitable[R]],
        when: datetime,
        key: str,
    ) -> Callable[P, Awaitable[Execution]]:
        """Replace a previously scheduled task on the Docket.

        Args:
            function: The task function to replace.
            when: The time to schedule the task.
            key: The key to schedule the task under.
        """

    @overload
    def replace(
        self,
        function: str,
        when: datetime,
        key: str,
    ) -> Callable[..., Awaitable[Execution]]:
        """Replace a previously scheduled task on the Docket.

        Args:
            function: The name of a task to replace.
            when: The time to schedule the task.
            key: The key to schedule the task under.
        """

    def replace(
        self,
        function: Callable[P, Awaitable[R]] | str,
        when: datetime,
        key: str,
    ) -> Callable[..., Awaitable[Execution]]:
        """Replace a previously scheduled task on the Docket.

        Args:
            function: The task to replace.
            when: The time to schedule the task.
            key: The key to schedule the task under.

        Returns:
            A callable that, when invoked with the task's arguments, returns
            an :class:`Execution`. The returned execution's ``disposition`` is
            ``Disposition.SCHEDULED`` if the task was placed (overwriting any
            prior schedule for ``key``), or ``Disposition.STRUCK`` if a strike
            rule blocked the call.
        """
        return self._replace(function, when, key)

    def _replace(
        self,
        function: Callable[P, Awaitable[R]] | str,
        when: datetime,
        key: str,
        expected_generation: int = 0,
        *,
        propagate_trace: bool = True,
        message_arguments: tuple[bytes, bytes] | None = None,
    ) -> Callable[..., Awaitable[Execution]]:
        """Replace a task, optionally only while the caller still holds the key.

        ``expected_generation`` is the generation the caller believes holds
        ``key``.  When it is non-zero and Redis holds a newer one, the schedule
        script leaves the key alone and the returned execution's disposition is
        ``Disposition.SUPERSEDED``.  ``Perpetual`` passes the generation of the
        attempt that just finished, so its reschedule and its supersession
        check are one round-trip.  ``Docket.replace`` passes 0, which skips the
        check entirely.  ``propagate_trace`` is as ``Execution.schedule``'s.
        ``message_arguments`` are the pickled args and kwargs to send in place
        of the call's, for a run whose own arguments could not be unpickled.
        """
        function_name: str | None = None
        if isinstance(function, str):
            function_name = function
            function = self.tasks[function]
        else:
            self.register(function)

        async def scheduler(*args: P.args, **kwargs: P.kwargs) -> Execution:
            execution = Execution(
                self,
                function,
                args,
                kwargs,
                key,
                when,
                attempt=1,
                function_name=function_name,
            )
            execution._message_arguments = message_arguments

            with tracer.start_as_current_span(
                "docket.replace",
                attributes={
                    **self.labels(),
                    **execution.specific_labels(),
                    "code.function.name": execution.function_name,
                },
            ) as span:
                if self._check_stricken(execution):
                    span.set_attribute(
                        "docket.disposition", execution.disposition.value
                    )
                    return execution

                # Schedule atomically (includes state record write)
                await execution.schedule(
                    replace=True,
                    expected_generation=expected_generation,
                    propagate_trace=propagate_trace,
                )
                span.set_attribute("docket.disposition", execution.disposition.value)

            self._record_schedule_metrics(execution, replace=True)

            return execution

        return scheduler

    @overload
    def call(
        self,
        function: Callable[P, Awaitable[R]],
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[P, TaskCall]:
        """Build a TaskCall for batch scheduling.

        Args:
            function: The task function to call.
            when: The time to schedule the task.
            key: The key to schedule the task under.
        """

    @overload
    def call(
        self,
        function: str,
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[..., TaskCall]:
        """Build a TaskCall for batch scheduling.

        Args:
            function: The name of a task to call.
            when: The time to schedule the task.
            key: The key to schedule the task under.
        """

    def call(
        self,
        function: Callable[P, Awaitable[R]] | str,
        when: datetime | None = None,
        key: str | None = None,
    ) -> Callable[..., TaskCall]:
        """Build a :class:`TaskCall` for :meth:`add_many` / :meth:`replace_many`.

        Mirrors the currying of :meth:`add` and :meth:`replace`, but instead
        of scheduling immediately, the returned callable captures the task's
        arguments into a ``TaskCall`` spec.  Nothing touches Redis until the
        spec is passed to a batch method.

        Args:
            function: The task (or registered task name) to call.
            when: The time to schedule the task.  Defaults to now.
            key: The key to schedule the task under.  Defaults to a fresh
                uuid7, exactly like :meth:`add`.

        Returns:
            A callable that, when invoked with the task's arguments, returns
            a ``TaskCall``.

        Raises:
            KeyError: If ``function`` is a name that isn't registered.
        """
        function_name: str | None = None
        if isinstance(function, str):
            function_name = function
            function = self.tasks[function]
        else:
            self.register(function)

        def specifier(*args: P.args, **kwargs: P.kwargs) -> TaskCall:
            # As in add(), defaults are generated per invocation so a
            # stored specifier produces a fresh key (and time) each call.
            return TaskCall(
                function=function,
                args=args,
                kwargs=kwargs,
                key=key if key is not None else str(uuid7()),
                when=when if when is not None else datetime.now(timezone.utc),
                function_name=function_name,
            )

        return specifier

    async def add_many(
        self, calls: Iterable[TaskCall], *, chunk_size: int | None = 1000
    ) -> list[Execution]:
        """Add a batch of tasks to the Docket in pipelined round-trips.

        Semantically equivalent to awaiting :meth:`add` for each
        :class:`TaskCall`, but schedules travel to Redis in pipelined chunks
        of ``chunk_size``, so a batch of N costs O(N / chunk_size)
        round-trips instead of O(N).  Per-execution semantics are unchanged:
        each task is individually checked against the strike list,
        deduplicated by key (an already-known key preserves its prior
        schedule), and scheduled atomically.  There is no atomicity across
        the batch, and a Redis error for one task marks only that execution
        failed.

        Args:
            calls: TaskCall specs built with :meth:`call`.
            chunk_size: How many schedules to buffer client-side and send
                per round-trip; ``None`` sends the whole batch as one
                pipeline (fastest, but buffers every task's payload in
                memory at once).

        Returns:
            One :class:`Execution` per call, in input order.  Each
            execution's ``disposition`` reports its own outcome:
            ``Disposition.SCHEDULED``, ``Disposition.ALREADY_SCHEDULED``,
            ``Disposition.STRUCK``, or ``Disposition.FAILED`` (with the
            error attached as ``Execution.schedule_exception``).
        """
        return await self._schedule_many(calls, replace=False, chunk_size=chunk_size)

    async def replace_many(
        self, calls: Iterable[TaskCall], *, chunk_size: int | None = 1000
    ) -> list[Execution]:
        """Replace a batch of tasks on the Docket in pipelined round-trips.

        Semantically equivalent to awaiting :meth:`replace` for each
        :class:`TaskCall`, but schedules travel to Redis in pipelined chunks
        of ``chunk_size``, so a batch of N costs O(N / chunk_size)
        round-trips instead of O(N).  Each task's prior schedule (if any) is
        cancelled and overwritten individually and atomically; there is no
        atomicity across the batch, and a Redis error for one task marks
        only that execution failed.

        Args:
            calls: TaskCall specs built with :meth:`call`.  Pass an explicit
                ``key`` to :meth:`call` to target the schedule to replace.
            chunk_size: How many schedules to buffer client-side and send
                per round-trip; ``None`` sends the whole batch as one
                pipeline (fastest, but buffers every task's payload in
                memory at once).

        Returns:
            One :class:`Execution` per call, in input order, with
            ``disposition`` set to ``Disposition.SCHEDULED``,
            ``Disposition.STRUCK``, or ``Disposition.FAILED`` (with the
            error attached as ``Execution.schedule_exception``).
        """
        return await self._schedule_many(calls, replace=True, chunk_size=chunk_size)

    def _check_stricken(self, execution: Execution) -> bool:
        """Mark and count an execution blocked by a strike rule.

        Shared by every scheduling path (``add``, ``replace``, ``schedule``,
        and the batch methods) so the warning, the ``TASKS_STRICKEN``
        counter, and the ``STRUCK`` disposition stay identical everywhere.
        Returns True when the execution was blocked.
        """
        if not self.strike_list.is_stricken(execution):
            return False

        logger.warning(
            "%r is stricken, skipping schedule of %r",
            execution.function_name,
            execution.key,
        )
        TASKS_STRICKEN.add(
            1,
            {
                **self.labels(),
                **execution.general_labels(),
                "docket.where": "docket",
            },
        )
        execution.disposition = Disposition.STRUCK
        return True

    def _record_schedule_metrics(self, execution: Execution, *, replace: bool) -> None:
        """Increment the scheduling counters for one non-stricken execution,
        exactly as the single-call ``add`` / ``replace`` paths always have.

        Executions whose Redis command failed during a batch don't count, and
        neither do those a newer generation superseded: nothing was added,
        replaced, or scheduled for them.
        """
        if execution.disposition in (Disposition.FAILED, Disposition.SUPERSEDED):
            return

        labels = {**self.labels(), **execution.general_labels()}
        if replace:
            TASKS_REPLACED.add(1, labels)
            TASKS_CANCELLED.add(1, labels)
            TASKS_SCHEDULED.add(1, labels)
        else:
            TASKS_ADDED.add(1, labels)
            if execution.disposition is Disposition.SCHEDULED:
                TASKS_SCHEDULED.add(1, labels)

    async def _schedule_many(
        self, calls: Iterable[TaskCall], *, replace: bool, chunk_size: int | None
    ) -> list[Execution]:
        # Validate here as well as in schedule_many(), so a bad chunk_size is
        # rejected even when the batch is empty or entirely stricken and
        # nothing ever reaches Redis.
        if chunk_size is not None and chunk_size < 1:
            raise ValueError(f"chunk_size must be at least 1, got {chunk_size}")

        executions = [
            Execution(
                self,
                task_call.function,
                task_call.args,
                task_call.kwargs,
                task_call.key,
                task_call.when,
                attempt=1,
                function_name=task_call.function_name,
            )
            for task_call in calls
        ]

        span_name = "docket.replace_many" if replace else "docket.add_many"
        with tracer.start_as_current_span(
            span_name,
            attributes={**self.labels(), "docket.batch.count": len(executions)},
        ) as span:
            to_schedule = [
                execution
                for execution in executions
                if not self._check_stricken(execution)
            ]

            if to_schedule:
                async with self.redis() as redis:
                    await schedule_many(
                        redis, to_schedule, replace=replace, chunk_size=chunk_size
                    )

            span.set_attribute(
                "docket.batch.stricken", len(executions) - len(to_schedule)
            )

        for execution in executions:
            if execution.disposition is not Disposition.STRUCK:
                self._record_schedule_metrics(execution, replace=replace)

        return executions

    async def schedule(self, execution: Execution) -> None:
        with tracer.start_as_current_span(
            "docket.schedule",
            attributes={
                **self.labels(),
                **execution.specific_labels(),
                "code.function.name": execution.function_name,
            },
        ) as span:
            if self._check_stricken(execution):
                span.set_attribute("docket.disposition", execution.disposition.value)
                return

            # Schedule atomically (includes state record write)
            await execution.schedule(replace=False)
            span.set_attribute("docket.disposition", execution.disposition.value)

        if execution.disposition is Disposition.SCHEDULED:
            TASKS_SCHEDULED.add(1, {**self.labels(), **execution.general_labels()})

    async def cancel(self, key: str) -> None:
        """Cancel a previously scheduled task on the Docket.

        If the task is scheduled (in the queue or stream), it will be removed.
        Each worker attempts to cancel every task still running under this key,
        including a run that a replacement overtook. A task that finishes
        before the signal arrives keeps its result.

        Args:
            key: The key of the task to cancel.
        """
        with tracer.start_as_current_span(
            "docket.cancel",
            attributes={**self.labels(), "docket.key": key},
        ):
            async with self.redis() as redis:
                await self._cancel(redis, key)

            # Publish cancellation signal for running tasks (best-effort)
            await self._publish(self.cancel_channel(key), key)

        TASKS_CANCELLED.add(1, self.labels())

    async def cancel_many(
        self, keys: Iterable[str], *, chunk_size: int | None = 1000
    ) -> None:
        """Cancel a batch of tasks on the Docket in pipelined round-trips.

        Semantically equivalent to awaiting :meth:`cancel` for each key, but
        the cancels travel to Redis in pipelined chunks of ``chunk_size``, so
        a batch of N costs O(N / chunk_size) round-trips instead of O(N).
        Each key is cancelled individually and atomically, and each chunk's
        running tasks get their cancellation signals in one more round-trip.
        There is no atomicity across the batch: when Redis fails a command,
        the rest of that chunk is still cancelled and signalled, then this
        raises the first error, the chunks before it stay cancelled, and the
        chunks after it are not sent.

        Args:
            keys: The keys of the tasks to cancel.
            chunk_size: How many cancels to send per round-trip; ``None``
                sends the whole batch as one pipeline.
        """
        if chunk_size is not None and chunk_size < 1:
            raise ValueError(f"chunk_size must be at least 1, got {chunk_size}")

        keys = list(keys)
        with tracer.start_as_current_span(
            "docket.cancel_many",
            attributes={**self.labels(), "docket.batch.count": len(keys)},
        ):
            if not keys:
                return

            async with self.redis() as redis:
                # A conditional expression (not an if/else) so each CI backend
                # leg can still reach 100% branch coverage: only cluster legs
                # take the EVAL arm.
                enqueue_cancel = (
                    _cancel_task.enqueue_eval
                    if is_cluster_client(redis)
                    else _cancel_task.enqueue
                )
                await redis.script_load(_cancel_task.lua)

                per_round_trip = chunk_size if chunk_size is not None else len(keys)
                for chunk_start in range(0, len(keys), per_round_trip):
                    chunk = keys[chunk_start : chunk_start + per_round_trip]
                    async with non_transactional_pipeline(redis) as pipeline:
                        for key in chunk:
                            enqueue_cancel(pipeline, **self._cancel_script_args(key))
                            if self.execution_ttl:
                                ttl_seconds = int(self.execution_ttl.total_seconds())
                                pipeline.expire(self.runs_key(key), ttl_seconds)
                            else:
                                pipeline.delete(self.runs_key(key))
                        replies = await pipeline.execute(raise_on_error=False)

                    # Redis runs every command of the chunk even when one
                    # fails, so the keys whose cancel went through get their
                    # signals before the first error is raised.
                    errors = [
                        reply for reply in replies if isinstance(reply, Exception)
                    ]
                    cancelled = [
                        key
                        for key, script_reply in zip(chunk, replies[::2], strict=True)
                        if not isinstance(script_reply, Exception)
                    ]
                    if cancelled:
                        await self._redis.publish_many(
                            [(self.cancel_channel(key), key) for key in cancelled]
                        )
                        TASKS_CANCELLED.add(len(cancelled), self.labels())
                    if errors:
                        raise errors[0]

    async def get_execution(self, key: str) -> Execution | None:
        """Look up the current execution by key, or return None if it is gone.

        The arguments, attempt, generation and state come from one read.
        Call ``await execution.is_superseded()`` to check for a later schedule.

        Example:
            # Claim check pattern: schedule a task, save the key,
            # then retrieve the execution later to check status or get results
            execution = await docket.add(my_task, key="important-task")(args)
            task_key = execution.key

            # Later, retrieve the execution by key
            execution = await docket.get_execution(task_key)
            if execution:
                await execution.get_result()
        """
        import cloudpickle

        async with self.redis() as redis:
            # A replacement between two reads of the run could pair the
            # original arguments with the replacement's state and result key.
            async with redis.pipeline() as pipe:  # pragma: no branch
                pipe.hgetall(self.runs_key(key))
                pipe.hgetall(self.key(f"progress:{key}"))
                data, progress = await pipe.execute()

            if not data:
                return None

            function_name = data.get(b"function")
            args_data = data.get(b"args")
            kwargs_data = data.get(b"kwargs")

            if not function_name or not args_data or not kwargs_data:
                return None

            function_name_str = function_name.decode()
            function = self.tasks.get(function_name_str)
            if not function:
                # Create a placeholder function for display purposes (e.g., CLI watch)
                # This allows viewing task state even if function isn't registered
                async def placeholder() -> None:
                    pass  # pragma: no cover

                placeholder.__name__ = function_name_str
                function = placeholder

            args = cloudpickle.loads(args_data)
            kwargs = cloudpickle.loads(kwargs_data)

            when_str = data.get(b"when")
            if not when_str:  # pragma: no cover
                return None
            when = datetime.fromtimestamp(float(when_str.decode()), tz=timezone.utc)

            from docket.execution import Execution

            execution = Execution(
                docket=self,
                function=function,
                args=args,
                kwargs=kwargs,
                key=key,
                when=when,
                attempt=int(data.get(b"attempt", b"1")),
                generation=int(data.get(b"generation", b"0")),
            )

            execution._apply_runs_data(data)
            execution.progress._apply(progress)
            return execution

    @property
    def queue_key(self) -> str:
        return self.key("queue")

    @property
    def stream_key(self) -> str:
        return self.key("stream")

    @property
    def redelivery_sweep_key(self) -> str:
        # Under `leases:` rather than beside the task keys, because a parked
        # task lives at `{docket}:{task_key}` and one keyed `redelivery-sweep`
        # would otherwise write over the lease.
        return self.key("leases:redelivery-sweep")

    @property
    def waiter_index_key(self) -> str:
        # Under `indexes:` for the reason the sweep lease is under `leases:`.
        return self.key("indexes:concurrency-waiters")

    @property
    def parked_total_key(self) -> str:
        return self.key("indexes:concurrency-waiters:total")

    def known_task_key(self, task_key: str) -> str:
        return self.key(f"known:{task_key}")

    def parked_task_key(self, task_key: str) -> str:
        return self.key(task_key)

    def stream_id_key(self, task_key: str) -> str:
        return self.key(f"stream-id:{task_key}")

    def runs_key(self, task_key: str) -> str:
        """Return the Redis key for storing execution state for a task."""
        return self.key(f"runs:{task_key}")

    def cancel_channel(self, task_key: str) -> str:
        """Return the Redis pub/sub channel for cancellation signals for a task."""
        return self.key(f"cancel:{task_key}")

    @property
    def results_collection(self) -> str:
        """Return the collection name for result storage."""
        return self.key("results")

    async def _ensure_stream_and_group(self) -> None:
        """Create stream and consumer group if they don't exist (idempotent).

        This is safe to call from multiple workers racing to initialize - the
        BUSYGROUP error is silently ignored since it just means another worker
        created the group first.
        """
        try:
            async with self.redis() as r:
                await r.xgroup_create(
                    groupname=self.worker_group_name,
                    name=self.stream_key,
                    id="0-0",
                    mkstream=True,
                )
        except redis.exceptions.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise  # pragma: no cover

    async def _cancel(
        self, redis: RedisClient, key: str, expected_generation: int = 0
    ) -> bool:
        """Cancel a task atomically.

        Handles cancellation regardless of task location:
        - From the stream (using stored message ID)
        - From the queue (scheduled tasks)
        - Cleans up all associated metadata keys
        - Publishes the cancelled state for a task that has not started

        Dependencies that park tasks on side channels (e.g. ConcurrencyLimit's
        waiter streams) clean up via the cancel pub/sub channel
        published by ``Docket.cancel`` -- Docket itself stays unaware of any
        dependency-specific storage.

        Args:
            redis: The connection to run the cancel on.
            key: The key of the task to cancel.
            expected_generation: The generation the caller believes holds
                ``key``.  When it is non-zero and Redis holds a newer one,
                the cancel leaves the key alone.  0 skips the check.

        Returns:
            False when a newer generation holds the key and nothing changed,
            otherwise True.
        """
        task_runs_key = self.runs_key(key)
        reply = await _cancel_task(
            redis, **self._cancel_script_args(key, expected_generation)
        )
        # The runs hash belongs to the newer generation, so it keeps its own
        # lifetime.
        if reply in (b"SUPERSEDED", "SUPERSEDED"):
            return False

        # Apply TTL or delete tombstone based on execution_ttl
        if self.execution_ttl:
            ttl_seconds = int(self.execution_ttl.total_seconds())
            await redis.expire(task_runs_key, ttl_seconds)
        else:
            # execution_ttl=0 means no observability - delete tombstone immediately
            await redis.delete(task_runs_key)
        return True

    def _cancel_script_args(
        self, key: str, expected_generation: int = 0
    ) -> dict[str, Any]:
        """The keys and arguments of the ``_cancel_task`` script for ``key``,
        which writes a tombstone with the CANCELLED state."""
        completed_at = datetime.now(timezone.utc).isoformat()
        state_payload = json.dumps(
            {
                "type": "state",
                "key": key,
                "state": ExecutionState.CANCELLED.value,
                "completed_at": completed_at,
            }
        )
        return {
            "stream_key": self.stream_key,
            "known_key": self.known_task_key(key),
            "parked_key": self.parked_task_key(key),
            "queue_key": self.queue_key,
            "stream_id_key": self.stream_id_key(key),
            "runs_key": self.runs_key(key),
            "progress_key": self.key(f"progress:{key}"),
            "state_channel": self.key(f"state:{key}"),
            "task_key": key,
            "completed_at": completed_at,
            "state_payload": state_payload,
            "expected_generation": expected_generation,
        }

    async def strike(
        self,
        function: Callable[P, Awaitable[R]] | str | None = None,
        parameter: str | None = None,
        operator: Operator | LiteralOperator = "==",
        value: Hashable | None = None,
    ) -> None:
        """Strike a task from the Docket.

        Args:
            function: The task to strike (function or name), or None for all tasks.
            parameter: The parameter to strike on, or None for entire task.
            operator: The comparison operator to use.
            value: The value to strike on.
        """
        function_name = function.__name__ if callable(function) else function  # ty: ignore[missing-attribute]

        instruction = Strike(function_name, parameter, Operator(operator), value)
        with tracer.start_as_current_span(
            "docket.strike",
            attributes={**self.labels(), **instruction.labels()},
        ):
            await self.strike_list.send_instruction(instruction)

    async def restore(
        self,
        function: Callable[P, Awaitable[R]] | str | None = None,
        parameter: str | None = None,
        operator: Operator | LiteralOperator = "==",
        value: Hashable | None = None,
    ) -> None:
        """Restore a previously stricken task to the Docket.

        Args:
            function: The task to restore (function or name), or None for all tasks.
            parameter: The parameter to restore on, or None for entire task.
            operator: The comparison operator to use.
            value: The value to restore on.
        """
        function_name = function.__name__ if callable(function) else function  # ty: ignore[missing-attribute]

        instruction = Restore(function_name, parameter, Operator(operator), value)
        with tracer.start_as_current_span(
            "docket.restore",
            attributes={**self.labels(), **instruction.labels()},
        ):
            await self.strike_list.send_instruction(instruction)

    async def wait_for_strikes_loaded(self) -> None:
        """Wait for all existing strikes to be loaded from the stream.

        This method blocks until the strike monitor has completed its initial
        non-blocking read of all existing strike messages. Call this before
        making decisions that depend on the current strike state, such as
        scheduling automatic perpetual tasks.
        """
        await self.strike_list.wait_for_strikes_loaded()

    async def clear(self) -> int:
        """Clear all queued and scheduled tasks from the docket.

        This removes all tasks from the stream (immediate tasks) and queue
        (scheduled tasks), along with their associated parked data, and
        cancels each task that has not started, as ``cancel()`` does: its
        key is free for a new task at once, and a caller waiting on its
        result receives ``ExecutionCancelled``.  Running tasks are not
        affected, and neither are tasks that wait for a ``ConcurrencyLimit``
        slot, which are in neither the stream nor the queue.

        It clears the docket in batches, so other clients can use Redis
        between them.  A worker can start a task between two batches, and
        that task then runs.  A task added during a clear may or may not be
        cleared.

        Returns:
            The total number of tasks that were cleared.
        """
        with tracer.start_as_current_span(
            "docket.clear",
            attributes=self.labels(),
        ):
            total_cleared = 0
            async with self.redis() as redis:
                # A call that clears less than one batch emptied the stream
                # and the queue, so the clear ends there even while new tasks
                # keep arriving.
                cleared = CLEAR_BATCH
                while cleared >= CLEAR_BATCH:
                    cleared = await _clear(
                        redis,
                        stream_key=self.stream_key,
                        queue_key=self.queue_key,
                        docket_prefix=self.prefix,
                        completed_at=datetime.now(timezone.utc).isoformat(),
                        ttl_seconds=int(self.execution_ttl.total_seconds()),
                        batch=CLEAR_BATCH,
                    )
                    total_cleared += cleared
            return total_cleared
