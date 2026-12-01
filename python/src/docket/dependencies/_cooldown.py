"""Cooldown admission control dependency.

Executes the first task immediately, then drops duplicates within the window.
Sets a Redis key on entry with TTL.
"""

from __future__ import annotations

import copy
import uuid
from datetime import timedelta
from types import TracebackType
from typing import Any, Self

from .._lua import Arg, Key, redis_script
from .._redis import RedisClient
from ._base import AdmissionBlocked, Dependency, current_docket, current_execution


@redis_script
async def _cooldown(
    redis: RedisClient,
    *,
    key: Key[str],
    token: Arg[str],
    window_ms: Arg[int],
) -> int: ...  # ty: ignore[invalid-implicit-return-in-function-with-stub-body]


class Cooldown(Dependency["Cooldown"]):
    """Execute first, drop duplicates within window.

    Sets a Redis key on entry with a TTL equal to the window, holding a token
    unique to this check. If the key holds another check's token, the task is
    blocked and quietly dropped. A client that sends the check again after
    its connection dropped finds its own token, and the task still runs.

    Works both as a default parameter and as ``Annotated`` metadata::

        # Per-task: don't start if one started in the last 30s
        async def process_webhooks(
            cooldown: Cooldown = Cooldown(timedelta(seconds=30)),
        ) -> None: ...

        # Per-parameter: don't start for this customer if one started in the last 30s
        async def process_customer(
            customer_id: Annotated[int, Cooldown(timedelta(seconds=30))],
        ) -> None: ...
    """

    def __init__(self, window: timedelta, *, scope: str | None = None) -> None:
        self.window = window
        self.scope = scope
        self._argument_name: str | None = None
        self._argument_value: Any = None

    def bind_to_parameter(self, name: str, value: Any) -> Self:
        bound = copy.copy(self)
        bound._argument_name = name
        bound._argument_value = value
        return bound

    async def __aenter__(self) -> Cooldown:
        execution = current_execution.get()
        docket = current_docket.get()

        scope = self.scope or docket.name
        if self._argument_name is not None:
            cooldown_key = (
                f"{scope}:cooldown:{self._argument_name}:{self._argument_value}"
            )
        else:
            cooldown_key = f"{scope}:cooldown:{execution.function_name}"

        window_ms = int(self.window.total_seconds() * 1000)

        # The token is unique to this call, so a repeat of the script finds
        # its own token and still admits; see lua/cooldown.lua.
        async with docket.redis() as redis:
            acquired = await _cooldown(
                redis,
                key=cooldown_key,
                token=uuid.uuid4().hex,
                window_ms=window_ms,
            )

        if not acquired:
            raise AdmissionBlocked(
                execution,
                reason=f"cooldown ({self.window}) on {cooldown_key}",
                reschedule=False,
            )

        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        pass
