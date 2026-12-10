"""What the worker's cancellation listener does with each message it hears."""

import asyncio

from docket import Docket, Worker
from docket.execution import ExecutionState

# What a pickled payload starts with, which no task key does
PICKLED = b"\x80\x04\x95"


async def test_the_cancel_listener_skips_a_message_that_is_not_text(
    docket: Docket, worker: Worker
):
    started = asyncio.Event()

    async def wait_forever() -> None:
        started.set()
        await asyncio.sleep(60)

    docket.register(wait_forever)
    execution = await docket.add(wait_forever)()
    running = asyncio.create_task(worker.run_until_finished())
    await asyncio.wait_for(started.wait(), timeout=5)

    # The bytes reach Redis as they are.  A cluster client before redis-py 8.0
    # has no publish(), so this goes the way docket publishes.
    await docket._publish(docket.key("cancel:unknown"), PICKLED)  # ty: ignore[invalid-argument-type]
    await docket.cancel(execution.key)

    await asyncio.wait_for(running, timeout=5)
    await execution.sync()
    assert execution.state == ExecutionState.CANCELLED
