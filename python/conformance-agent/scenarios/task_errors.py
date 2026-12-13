"""The worker retries a task that has no retry of its own."""

from docket import CurrentDocket, CurrentExecution, CurrentWorker, Docket, Retry, Worker
from docket.execution import Execution
from events import record

SCENARIO = "task-errors"
WORKER = {"dependencies": [Retry(attempts=2)]}


class Offline(Exception):
    pass


async def print_job(
    docket: Docket = CurrentDocket(),
    execution: Execution = CurrentExecution(),
    worker: Worker = CurrentWorker(),
) -> None:
    await record(
        docket,
        SCENARIO,
        "attempt",
        task="print_job",
        key=execution.key,
        attempt=execution.attempt,
        worker=worker.name,
    )
    raise Offline("printer offline")


tasks = [print_job]


async def produce(docket: Docket) -> None:
    run = await docket.add(print_job, key="order")()
    try:
        await run.get_result()
    except Offline as error:
        await record(
            docket,
            SCENARIO,
            f"{type(error).__name__}: {error}",
            task="print_job",
            key=run.key,
        )
