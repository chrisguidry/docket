"""What a subscriber receives in the ``state`` field of a state event.

``assert_type`` is a runtime no-op; ty checks it, so a ``StateEvent`` whose
declared type drifts from the value ``subscribe()`` yields fails the type
check.  The ``isinstance`` assertions check the same thing at runtime.
"""

import asyncio
from contextlib import aclosing
from datetime import datetime, timezone

from typing_extensions import assert_type

from docket import Docket, Execution, ExecutionState


async def the_task() -> None: ...


async def test_subscriber_receives_execution_state_from_read_and_publish(
    docket: Docket,
):
    execution = Execution(
        docket, the_task, (), {}, "state-event", datetime.now(timezone.utc), 1
    )
    subscribed = asyncio.Event()

    async with aclosing(execution.subscribe(ready=subscribed)) as events:
        read = await anext(events)
        await anext(events)
        next_event = asyncio.create_task(anext(events))
        await subscribed.wait()
        await execution.claim("worker-1")
        published = await asyncio.wait_for(next_event, timeout=2.0)

    await execution.mark_as_completed()

    assert read["type"] == "state"
    assert published["type"] == "state"
    assert_type(read["state"], ExecutionState)
    assert_type(published["state"], ExecutionState)
    assert isinstance(read["state"], ExecutionState)
    assert published["state"] is ExecutionState.RUNNING
