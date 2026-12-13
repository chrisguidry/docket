"""A retried task whose first run replaces its own key, then fails.

Only the first attempt replaces the key, so a retry that took the key back
would run the first run again instead of the replacement.
"""

from datetime import datetime, timedelta, timezone
from typing import Any

from docket import CurrentDocket, CurrentExecution, CurrentWorker, Docket, Retry, Worker
from docket.execution import Execution
from events import record

SCENARIO = "retry-after-replace"
WORKER: dict[str, Any] = {}


async def flaky(
    round: str,
    docket: Docket = CurrentDocket(),
    execution: Execution = CurrentExecution(),
    worker: Worker = CurrentWorker(),
    retry: Retry = Retry(attempts=2),
) -> None:
    await record(
        docket,
        SCENARIO,
        round,
        task="flaky",
        key=execution.key,
        attempt=execution.attempt,
        worker=worker.name,
    )
    if round == "first":
        if execution.attempt == 1:
            (running,) = (await docket.snapshot()).running
            found = await docket.get_execution(execution.key)
            assert found is not None and found.started_at is not None
            # Redis measures the pending time from delivery, just before claim.
            if abs(running.started - found.started_at) < timedelta(seconds=1):
                await record(
                    docket,
                    SCENARIO,
                    "snapshot matched start",
                    task="flaky",
                    key=execution.key,
                )
            later = datetime.now(timezone.utc) + timedelta(seconds=1)
            await docket.replace(flaky, later, execution.key)("replacement")
            await record(docket, SCENARIO, "replaced", task="flaky", key=execution.key)
            if await execution.is_superseded() and await found.is_superseded():
                await record(
                    docket, SCENARIO, "superseded", task="flaky", key=execution.key
                )
        raise RuntimeError("the first run fails")


tasks = [flaky]


async def produce(docket: Docket) -> None:
    await docket.add(flaky, key="flaky")("first")
