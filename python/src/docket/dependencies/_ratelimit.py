"""Rate limit admission control dependency.

Caps how many times a task (or a per-parameter scope) can execute within a
sliding window.  Uses a Redis sorted set as a sliding window log: members are
``{execution_key}:{now_ms}:{token}`` strings, scores are millisecond
timestamps.  The token is made once for each admission, so a client that
sends the script again finds its own entry, and a distinct admission of the
same key in the same millisecond adds an entry of its own.
"""

from __future__ import annotations

import copy
import time
import uuid
from datetime import timedelta
from types import TracebackType
from typing import Any, Self

from .._lua import Arg, Key, redis_script
from .._redis import RedisClient
from ._base import AdmissionBlocked, Dependency, current_docket, current_execution

_ACTION_PROCEED = 1
_ACTION_BLOCKED = 2


@redis_script
async def _ratelimit(
    redis: RedisClient,
    *,
    ratelimit_key: Key[str],
    member: Arg[str],
    now_ms: Arg[int],
    window_ms: Arg[int],
    limit: Arg[int],
    ttl_ms: Arg[int],
) -> list[int]: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


class RateLimit(Dependency["RateLimit"]):
    """Cap executions within a sliding time window.

    Uses a Redis sorted set as a sliding window log.  Each execution adds
    an entry; entries older than the window are pruned atomically.

    When the limit is reached:
    - ``drop=False`` (default): the task is rescheduled to when a slot opens.
    - ``drop=True``: the task is quietly dropped.

    Works both as a default parameter and as ``Annotated`` metadata::

        # Per-task: max 10 per minute, excess rescheduled
        async def sync_data(
            rate: RateLimit = RateLimit(10, per=timedelta(minutes=1)),
        ) -> None: ...

        # Per-parameter: max 5 per minute per customer, excess dropped
        async def process_customer(
            customer_id: Annotated[int, RateLimit(5, per=timedelta(minutes=1), drop=True)],
        ) -> None: ...
    """

    def __init__(
        self,
        limit: int,
        *,
        per: timedelta,
        drop: bool = False,
        scope: str | None = None,
    ) -> None:
        self.limit = limit
        self.per = per
        self.drop = drop
        self.scope = scope
        self._argument_name: str | None = None
        self._argument_value: Any = None
        self._ratelimit_key: str | None = None
        self._member: str | None = None

    def bind_to_parameter(self, name: str, value: Any) -> Self:
        bound = copy.copy(self)
        bound._argument_name = name
        bound._argument_value = value
        return bound

    async def __aenter__(self) -> Self:
        execution = current_execution.get()
        docket = current_docket.get()

        scope = self.scope or docket.name
        if self._argument_name is not None:
            ratelimit_key = (
                f"{scope}:ratelimit:{self._argument_name}:{self._argument_value}"
            )
        else:
            ratelimit_key = f"{scope}:ratelimit:{execution.function_name}"

        window_ms = int(self.per.total_seconds() * 1000)
        now_ms = int(time.time() * 1000)
        ttl_ms = window_ms * 2
        member = f"{execution.key}:{now_ms}:{uuid.uuid4().hex}"

        async with docket.redis() as redis:
            result = await _ratelimit(
                redis,
                ratelimit_key=ratelimit_key,
                member=member,
                now_ms=now_ms,
                window_ms=window_ms,
                limit=self.limit,
                ttl_ms=ttl_ms,
            )

        action = result[0]
        retry_after_ms = result[1]

        if action == _ACTION_PROCEED:
            from ._functional import _Depends

            bound = copy.copy(self)
            bound._ratelimit_key = ratelimit_key
            bound._member = member
            _Depends.stack.get().push_async_exit(bound._release_on_blocked)
            return bound

        reason = f"rate limit ({self.limit}/{self.per}) on {ratelimit_key}"

        if self.drop:
            raise AdmissionBlocked(execution, reason=reason, reschedule=False)

        raise AdmissionBlocked(
            execution,
            reason=reason,
            retry_delay=timedelta(milliseconds=retry_after_ms),
        )

    async def _release_on_blocked(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if exc_type is not None and issubclass(exc_type, AdmissionBlocked):
            assert self._ratelimit_key is not None and self._member is not None
            docket = current_docket.get()
            async with docket.redis() as redis:
                await redis.zrem(self._ratelimit_key, self._member)

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        # No-op.  The refund is registered on the resolver's AsyncExitStack
        # against the per-execution copy made in __aenter__, because this
        # instance is shared by every execution that uses it as a default.
        pass
