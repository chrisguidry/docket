"""Concurrency limiting dependency."""

from __future__ import annotations

import asyncio
import copy
import json
import logging
import uuid
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, AsyncGenerator, Self, overload

from opentelemetry import propagate
from redis.exceptions import RedisError

from uncalled_for import current_frame

from .._cancellation import CANCEL_MSG_CLEANUP, cancel_task
from .._lua import Arg, Args, Key, redis_script
from .._redis import RedisClient, without_repeated_arguments
from .._subscription import Message
from ..execution import Disposition, Execution, ExecutionState
from ..instrumentation import message_setter
from ._base import (
    AdmissionBlocked,
    Dependency,
    current_docket,
    current_execution,
    current_worker,
)

logger = logging.getLogger("docket.dependencies")

if TYPE_CHECKING:  # pragma: no cover
    from ..docket import Docket
    from ..worker import Worker


# Lease renewal happens this many times per redelivery_timeout period.
# Concurrency slot TTLs are set to this many redelivery_timeout periods.
# A factor of 4 means we renew 4x per period and TTLs last 4 periods.
LEASE_RENEWAL_FACTOR = 4

# Minimum TTL in seconds for Redis keys to avoid immediate expiration when
# redelivery_timeout is very small (e.g., in tests with 200ms timeouts).
MINIMUM_TTL_SECONDS = 1

# The replies of the acquire-or-park script other than 1, which acquired.
SUPERSEDED = 0
PARKED = 2

# How long the cancel subscriber waits after a Redis error before it subscribes
# again, the same as the worker's cancellation listener.
RESUBSCRIBE_DELAY: float = 1.0

# How long the cancel subscriber waits for a message before it reads again.  A
# read that ends without one lets a subscription on a cluster move to the
# slot's new primary, so this is also how often it looks for one.
CANCEL_READ_TIMEOUT: float = 1.0


@redis_script
async def _acquire_or_park(
    redis: RedisClient,
    *,
    slots_key: Key[str],
    waiters_stream: Key[str],
    stream_key: Key[str],
    runs_key: Key[str],
    waiter_index: Key[str],
    parked_total: Key[str],
    queue_key: Key[str],
    safeguard_parked_key: Key[str],
    safeguard_runs_key: Key[str],
    max_concurrent: Arg[int],
    task_key: Arg[str],
    current_time: Arg[float],
    is_redelivery: Arg[bool],
    stale_threshold: Arg[float],
    key_ttl: Arg[int],
    message_id: Arg[bytes],
    worker_group_name: Arg[str],
    state_channel: Arg[str],
    state_payload: Arg[str],
    token: Arg[str],
    safeguard_when: Arg[float],
    safeguard_state_channel: Arg[str],
    safeguard_state_payload: Arg[str],
    safeguard_length: Arg[int],
    fields: Args[list[bytes]],
) -> int: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _release_and_wake(
    redis: RedisClient,
    *,
    slots_key: Key[str],
    waiters_stream: Key[str],
    stream_key: Key[str],
    queue_key: Key[str],
    waiter_index: Key[str],
    parked_total: Key[str],
    task_key: Arg[str],
    max_concurrent: Arg[int],
    stale_threshold: Arg[float],
    runs_prefix: Arg[str],
    state_prefix: Arg[str],
    parked_prefix: Arg[str],
) -> None: ...


@redis_script
async def _scavenge_and_wake(
    redis: RedisClient,
    *,
    slots_key: Key[str],
    waiters_stream: Key[str],
    stream_key: Key[str],
    queue_key: Key[str],
    waiter_index: Key[str],
    parked_total: Key[str],
    max_concurrent: Arg[int],
    stale_threshold: Arg[float],
    runs_prefix: Arg[str],
    state_prefix: Arg[str],
    parked_prefix: Arg[str],
) -> int: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


@redis_script
async def _cancel_cleanup(
    redis: RedisClient,
    *,
    waiters_stream: Key[str],
    progress_key: Key[str],
    runs_key: Key[str],
    waiter_index: Key[str],
    parked_total: Key[str],
    waiter_entry_id: Arg[str],
) -> int | None: ...


@redis_script
async def _parked_depth(
    redis: RedisClient,
    *,
    waiter_index: Key[str],
    parked_total: Key[str],
    cursor: Arg[int],
    batch: Arg[int],
) -> int: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


# How many waiter streams one heartbeat compares with their counts.
PARKED_DEPTH_BATCH = 16


async def parked_depth(docket: Docket, redis: RedisClient, cursor: int) -> int:
    """Read how many tasks wait on the docket's concurrency waiter streams.

    The concurrency scripts keep this total as tasks park and leave, so it
    includes a cancelled task until its entry leaves its stream.  Each read
    also compares ``PARKED_DEPTH_BATCH`` of the indexed streams with their
    counts, starting at ``cursor``, and corrects the total.  A caller that
    adds ``PARKED_DEPTH_BATCH`` to ``cursor`` on each read reaches every
    stream in turn.
    """
    return await _parked_depth(
        redis,
        waiter_index=docket.waiter_index_key,
        parked_total=docket.parked_total_key,
        cursor=cursor,
        batch=PARKED_DEPTH_BATCH,
    )


def _cancelled_task_key(message: Message | None) -> str | None:
    """The task key that a cancel message names.  Docket publishes task keys,
    so a message that is not text names no task."""
    data = message["data"] if message else None
    if isinstance(data, str):  # pragma: no cover - a client that decodes replies
        return data
    try:
        return data.decode() if isinstance(data, bytes) else None
    except UnicodeDecodeError:
        return None


class ConcurrencyBlocked(AdmissionBlocked):
    """Raised when a task cannot start due to concurrency limits.

    ``__aenter__`` raises it after the admission script has acked and
    deleted the task's stream message, so the worker's exception handler
    sees ``handled=True`` and does nothing further.  Usually the script
    moved the task onto the waiter stream at ``_waiter_key``, where a
    release wakes it.  When a newer delivery superseded this one, the
    script only acked and deleted the message, and the newer delivery runs
    instead.
    """

    def __init__(self, execution: Execution, concurrency_key: str, max_concurrent: int):
        self.concurrency_key = concurrency_key
        self.max_concurrent = max_concurrent
        self._waiter_key = f"{concurrency_key}:waiters"
        reason = f"concurrency limit ({max_concurrent} max) on {concurrency_key}"
        super().__init__(execution, reason=reason, handled=True)


class ConcurrencyLimit(Dependency["ConcurrencyLimit"]):
    """Configures concurrency limits for task execution.

    Can limit concurrency globally for a task, or per specific argument value.

    Works both as a default parameter and as ``Annotated`` metadata::

        # Default-parameter style
        async def process_customer(
            customer_id: int,
            concurrency: ConcurrencyLimit = ConcurrencyLimit("customer_id", 1),
        ) -> None: ...

        # Annotated style (parameter name auto-inferred)
        async def process_customer(
            customer_id: Annotated[int, ConcurrencyLimit(1)],
        ) -> None: ...

        # Per-task (no argument grouping)
        async def expensive(
            concurrency: ConcurrencyLimit = ConcurrencyLimit(max_concurrent=3),
        ) -> None: ...
    """

    single: bool = True

    @overload
    def __init__(
        self,
        max_concurrent: int,
        /,
        *,
        scope: str | None = None,
    ) -> None:
        """Annotated style: ``Annotated[int, ConcurrencyLimit(1)]``."""

    @overload
    def __init__(
        self,
        argument_name: str,
        max_concurrent: int = 1,
        scope: str | None = None,
    ) -> None:
        """Default-param style with per-argument grouping."""

    @overload
    def __init__(
        self,
        *,
        max_concurrent: int = 1,
        scope: str | None = None,
    ) -> None:
        """Per-task concurrency (no argument grouping)."""

    def __init__(
        self,
        argument_name: str | int | None = None,
        max_concurrent: int = 1,
        scope: str | None = None,
    ) -> None:
        if isinstance(argument_name, int):
            self.argument_name: str | None = None
            self.max_concurrent: int = argument_name
        else:
            self.argument_name = argument_name
            self.max_concurrent = max_concurrent
        self.scope = scope
        self._concurrency_key: str | None = None
        self._initialized: bool = False
        self._task_key: str | None = None
        self._renewal_task: asyncio.Task[None] | None = None
        self._redelivery_timeout: timedelta | None = None

    def bind_to_parameter(self, name: str, value: Any) -> Self:
        """Bind to an ``Annotated`` parameter, inferring argument_name if not set."""
        bound = copy.copy(self)
        if bound.argument_name is None:
            bound.argument_name = name
        return bound

    async def __aenter__(self) -> Self:
        from ._functional import _Depends

        execution = current_execution.get()
        docket = current_docket.get()
        worker = current_worker.get()

        assert execution.message_id is not None, (
            "ConcurrencyLimit requires an inflight stream message; acquire-or-park "
            "atomically ACKs the message when the task is blocked."
        )

        # Build the concurrency key.  Always anchored under ``docket.prefix``
        # so the slot, waiter, stream, parked, and runs keys touched by the
        # Lua script share the same hash slot in Redis Cluster mode.  A
        # user-supplied ``scope`` is treated as a sub-namespace within the
        # docket; it cannot bypass the docket prefix because the
        # acquire/release/scavenge scripts now also reference the docket's
        # ``stream_key`` and ``runs:*`` keys, which would CROSSSLOT against
        # any independent prefix in cluster mode.
        scope = f"{docket.prefix}:{self.scope}" if self.scope else docket.prefix
        if self.argument_name is not None:
            # The frame returns the value the task receives: the caller's
            # argument, the value a dependency supplies, or the default.
            try:
                argument_value = await current_frame().resolve(self.argument_name)
            except LookupError as e:
                raise ValueError(
                    f"ConcurrencyLimit argument '{self.argument_name}' not found in "
                    f"task arguments. Available: {list(execution.kwargs.keys())}"
                ) from e
            concurrency_key = (
                f"{scope}:concurrency:{self.argument_name}:{argument_value}"
            )
        else:
            concurrency_key = f"{scope}:concurrency:{execution.function_name}"

        # Copy the instance for this specific task execution.  The original
        # (the default parameter value) is shared across all calls, so its
        # attributes must not be mutated.  Copying keeps a subclass and its
        # state without calling its constructor.
        limit = copy.copy(self)
        limit._concurrency_key = concurrency_key
        limit._initialized = True
        limit._task_key = execution.key
        limit._redelivery_timeout = worker.redelivery_timeout

        waiters_stream = f"{concurrency_key}:waiters"
        redelivery_timeout = worker.redelivery_timeout

        message: dict[bytes, bytes] = execution.as_message()
        propagate.inject(message, setter=message_setter)

        current_time = datetime.now(timezone.utc).timestamp()
        stale_threshold = current_time - redelivery_timeout.total_seconds()
        key_ttl = max(
            MINIMUM_TTL_SECONDS,
            int(redelivery_timeout.total_seconds() * LEASE_RENEWAL_FACTOR),
        )

        # The safeguard task that the script schedules if it parks this task,
        # as an add of it would: the same message, record, and state event.
        safeguard = Execution(
            docket,
            _safeguard_wake,
            (),
            {"waiter_stream": waiters_stream, "max_concurrent": self.max_concurrent},
            f"__safeguard__:{execution.key}",
            datetime.now(timezone.utc) + redelivery_timeout,
            attempt=1,
        )
        safeguard_message = safeguard.as_message()
        propagate.inject(safeguard_message, setter=message_setter)
        safeguard_state_payload = json.dumps(
            {
                "type": "state",
                "key": safeguard.key,
                "state": ExecutionState.SCHEDULED.value,
                "when": safeguard.when.isoformat(),
            }
        )
        safeguard_fields = [item for pair in safeguard_message.items() for item in pair]

        # One atomic script: either acquire a slot, or XACK+XDEL the main
        # stream message, re-XADD the payload into the waiter stream, and
        # schedule the safeguard.  Folding acquire-and-park together closes a
        # race where a slot holder releases in the gap between an acquire
        # failure and a Python-side park, leaving the blocked task with
        # nothing to wake it, and scheduling the safeguard in the same step
        # means a replace or a wake can never come between the park and its
        # safeguard.
        # Made once for this admission, so a client that sends the script
        # again sends the same token; see lua/acquire_or_park.lua.
        token = uuid.uuid4().hex
        park_state_payload = json.dumps(
            {"type": "state", "key": execution.key, "state": "scheduled"}
        )
        async with docket.redis() as redis:
            result = await _acquire_or_park(
                redis,
                slots_key=concurrency_key,
                waiters_stream=waiters_stream,
                stream_key=docket.stream_key,
                runs_key=execution._redis_key,
                waiter_index=docket.waiter_index_key,
                parked_total=docket.parked_total_key,
                queue_key=docket.queue_key,
                safeguard_parked_key=docket.parked_task_key(safeguard.key),
                safeguard_runs_key=safeguard._redis_key,
                max_concurrent=self.max_concurrent,
                task_key=execution.key,
                current_time=current_time,
                is_redelivery=execution.redelivered,
                stale_threshold=stale_threshold,
                key_ttl=key_ttl,
                message_id=execution.message_id,
                worker_group_name=docket.worker_group_name,
                state_channel=f"{docket.prefix}:state:{execution.key}",
                state_payload=park_state_payload,
                token=token,
                safeguard_when=safeguard.when.timestamp(),
                safeguard_state_channel=f"{docket.prefix}:state:{safeguard.key}",
                safeguard_state_payload=safeguard_state_payload,
                safeguard_length=len(safeguard_fields),
                fields=[
                    *safeguard_fields,
                    *(item for pair in message.items() for item in pair),
                ],
            )

        if result == PARKED:
            logger.debug(
                "⏳ Task %s parked on waiter stream %s", execution.key, waiters_stream
            )
            # Counted as an add of the safeguard always was.
            safeguard.disposition = Disposition.SCHEDULED
            docket._record_schedule_metrics(safeguard, replace=False)
            raise ConcurrencyBlocked(execution, concurrency_key, self.max_concurrent)

        if result == SUPERSEDED:
            logger.debug("⏳ Task %s superseded by a newer delivery", execution.key)
            raise ConcurrencyBlocked(execution, concurrency_key, self.max_concurrent)

        # Acquired.  Start heartbeating the slot and register the release
        # callback on the resolver's AsyncExitStack.  Order matters (LIFO):
        # release the slot first, then cancel the renewal task.
        limit._renewal_task = asyncio.create_task(
            limit._renew_lease_loop(redelivery_timeout),
            name=f"{docket.name} - concurrency lease:{execution.key}",
        )
        stack = _Depends.stack.get()
        stack.push_async_callback(limit._release_and_wake)
        stack.push_async_callback(cancel_task, limit._renewal_task, CANCEL_MSG_CLEANUP)

        return limit

    async def __aexit__(  # ty: ignore[incompatible-method-override]
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: type[BaseException] | None,
    ) -> None:
        # No-op.  Cleanup is registered on the resolver's AsyncExitStack
        # against the per-task instance created in __aenter__, so it runs
        # with the right state when the dependency context unwinds.
        pass

    @classmethod
    @asynccontextmanager
    async def worker_lifecycle(
        cls, docket: "Docket", worker: "Worker"
    ) -> AsyncGenerator[None, None]:
        """Worker-scoped setup/teardown for the ConcurrencyLimit dependency.

        Registers ``_safeguard_wake`` with the docket so the per-park
        backstop tasks are recognized when picked up from the future queue,
        and runs a cancel subscriber that cleans up parked waiter entries
        when their tasks transition to ``cancelled`` via ``Docket.cancel``.

        Both pieces are owned by the dependency -- the Worker just enters
        and exits this lifecycle around its main loop.
        """
        docket.register(_safeguard_wake)

        cancel_task_handle = asyncio.create_task(
            cls._cancel_subscriber(docket),
            name=f"{docket.name} - concurrency cancel subscriber",
        )
        try:
            yield
        finally:
            cancel_task_handle.cancel()
            await asyncio.gather(cancel_task_handle, return_exceptions=True)

    @classmethod
    async def _cancel_subscriber(cls, docket: "Docket") -> None:
        """Listen on Docket's cancel pubsub and tear down parked waiters.

        ``Docket.cancel`` publishes the task key on
        ``{docket.prefix}:cancel:{task_key}`` for every cancel call --
        regardless of whether the task is running, queued, scheduled, or
        parked.  We pattern-subscribe and, for any cancel of a task that
        has parked itself on one of our waiter streams, XDEL the entry
        and clean up the orphan ``progress:*`` hash that ``claim()`` left
        behind before the concurrency gate ran.

        Best-effort: Redis pubsub is fire-and-forget, so a missed publish
        leaves a cancelled waiter on its stream.  ``_release_and_wake`` and
        ``_scavenge_and_wake`` forward a waiter only while its runs hash is
        in state ``scheduled`` and names that waiter entry, which ensures
        cancelled tasks never run regardless of whether we observe the
        publish.  After a Redis error it subscribes again, so one dropped
        connection doesn't end the cleanup for the life of the worker.  It
        reads with a timeout, so on a cluster it moves to a new primary for
        the docket's slot as the worker's cancellation listener does.
        """
        pattern = f"{docket.prefix}:cancel:*"
        try:
            while True:
                try:
                    async with docket._subscription(patterns=[pattern]) as subscription:
                        while True:
                            message = await subscription.get_message(
                                timeout=CANCEL_READ_TIMEOUT
                            )
                            if task_key := _cancelled_task_key(message):
                                await cls._cleanup_cancelled_waiter(docket, task_key)
                except RedisError as error:
                    # The subscriber lives as long as the worker, so a dropped
                    # connection or a rejected AUTH must not end it.  A
                    # traceback would carry the arguments Redis repeats.
                    logger.warning(
                        "Redis error in the concurrency cancel subscriber, "
                        "subscribing again (%s: %s)",
                        type(error).__name__,
                        without_repeated_arguments(error),
                    )
                    await asyncio.sleep(RESUBSCRIBE_DELAY)
        except asyncio.CancelledError:
            pass

    @classmethod
    async def _cleanup_cancelled_waiter(cls, docket: "Docket", task_key: str) -> None:
        """Remove a cancelled task's parked entry from its waiter stream.

        Looks up the waiter location recorded on the task's runs hash by
        ``_ACQUIRE_OR_PARK``; if absent the task wasn't parked and there's
        nothing to do.  Otherwise XDEL the entry, DEL the ``progress:*``
        hash that ``claim()`` left behind before the concurrency gate
        parked the task, and cancel the task's safeguard.  The script does
        none of this unless the runs hash is still cancelled and names the
        same entry, because a replace can put a new run in place and park
        it before this publish arrives.
        """
        runs_key = f"{docket.prefix}:runs:{task_key}"
        async with docket.redis() as redis:
            waiter_stream_b = await redis.hget(runs_key, "waiter_stream")
            waiter_entry_id_b = await redis.hget(runs_key, "waiter_entry_id")
            if not waiter_stream_b or not waiter_entry_id_b:
                return
            waiter_stream = waiter_stream_b.decode()
            waiter_entry_id = waiter_entry_id_b.decode()
            cleaned = await _cancel_cleanup(
                redis,
                waiters_stream=waiter_stream,
                progress_key=f"{docket.prefix}:progress:{task_key}",
                runs_key=runs_key,
                waiter_index=docket.waiter_index_key,
                parked_total=docket.parked_total_key,
                waiter_entry_id=waiter_entry_id,
            )
        if cleaned == 0:
            return
        # Drop the safeguard task this waiter scheduled at park time.
        # Cancelling routes through the same cancel pubsub we're subscribed
        # to, but the resulting cleanup callback for the safeguard's own
        # key is a no-op (no waiter_stream on the safeguard's runs hash).
        await docket.cancel(f"__safeguard__:{task_key}")

    async def _release_and_wake(self) -> None:
        """Release this task's slot and hand freed capacity to waiters."""
        assert self._concurrency_key and self._task_key and self._redelivery_timeout

        docket = current_docket.get()
        waiters_stream = f"{self._concurrency_key}:waiters"
        current_time = datetime.now(timezone.utc).timestamp()
        stale_threshold = current_time - self._redelivery_timeout.total_seconds()

        async with docket.redis() as redis:
            await _release_and_wake(
                redis,
                slots_key=self._concurrency_key,
                waiters_stream=waiters_stream,
                stream_key=docket.stream_key,
                queue_key=docket.queue_key,
                waiter_index=docket.waiter_index_key,
                parked_total=docket.parked_total_key,
                task_key=self._task_key,
                max_concurrent=self.max_concurrent,
                stale_threshold=stale_threshold,
                runs_prefix=f"{docket.prefix}:runs:",
                state_prefix=f"{docket.prefix}:state:",
                parked_prefix=f"{docket.prefix}:",
            )

    async def _renew_lease_loop(self, redelivery_timeout: timedelta) -> None:
        """Periodically refresh slot timestamp to prevent expiration."""
        # Lease renewal is only scheduled when a slot was acquired, which
        # requires both keys to be set.
        assert self._concurrency_key and self._task_key
        docket = current_docket.get()
        renewal_interval = redelivery_timeout.total_seconds() / LEASE_RENEWAL_FACTOR
        key_ttl = max(
            MINIMUM_TTL_SECONDS,
            int(redelivery_timeout.total_seconds() * LEASE_RENEWAL_FACTOR),
        )

        while True:
            await asyncio.sleep(renewal_interval)
            try:
                async with docket.redis() as redis:
                    current_time = datetime.now(timezone.utc).timestamp()
                    await redis.zadd(
                        self._concurrency_key,
                        {self._task_key: current_time},
                    )
                    await redis.expire(self._concurrency_key, key_ttl)
            except Exception:  # pragma: no cover
                # Lease renewal is best-effort; if it fails, the slot will eventually
                # be scavenged as stale and the task can be redelivered
                logger.warning(
                    "Concurrency lease renewal failed for %s",
                    self._concurrency_key,
                    exc_info=True,
                )

    @property
    def concurrency_key(self) -> str:
        """Redis key used for tracking concurrency for this specific argument value.
        Raises RuntimeError if accessed before initialization."""
        if not self._initialized:
            raise RuntimeError(
                "ConcurrencyLimit not initialized - use within task context"
            )
        assert self._concurrency_key is not None
        return self._concurrency_key


async def _safeguard_wake(waiter_stream: str, max_concurrent: int) -> None:
    """Recover a waiter stream that the normal release path may not reach.

    The acquire-or-park script schedules it as a future-queue task in the
    same step as each park, replacing any safeguard the key already has, so
    it names the stream that the key's newest run waits on.  By the time it
    runs (one ``redelivery_timeout`` later), one of three things is true:

    1. The normal release path has already drained the stream -- the
       script's ``XLEN == 0`` short-circuit returns immediately.
    2. The stream still has waiters but live capacity has freed up by
       other means -- the script wakes whatever fits.
    3. Every slot holder died without releasing and nothing else has
       arrived to scavenge them -- the script evicts the stale slots
       and wakes the waiters.

    This is the dependency-owned recovery for the "burst then idle"
    pathology.  No background loop, no central registry: each park
    schedules its own backstop.
    """
    docket = current_docket.get()
    worker = current_worker.get()

    if not waiter_stream.endswith(":waiters"):  # pragma: no cover
        return
    concurrency_key = waiter_stream[: -len(":waiters")]

    redelivery_timeout = worker.redelivery_timeout
    stale_threshold = (
        datetime.now(timezone.utc).timestamp() - redelivery_timeout.total_seconds()
    )

    async with docket.redis() as redis:
        await _scavenge_and_wake(
            redis,
            slots_key=concurrency_key,
            waiters_stream=waiter_stream,
            stream_key=docket.stream_key,
            queue_key=docket.queue_key,
            waiter_index=docket.waiter_index_key,
            parked_total=docket.parked_total_key,
            max_concurrent=max_concurrent,
            stale_threshold=stale_threshold,
            runs_prefix=f"{docket.prefix}:runs:",
            state_prefix=f"{docket.prefix}:state:",
            parked_prefix=f"{docket.prefix}:",
        )
