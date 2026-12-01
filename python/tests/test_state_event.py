"""What a subscriber receives in the ``state`` field of a state event.

``assert_type`` is a runtime no-op; ty checks it, so a ``StateEvent`` whose
declared type drifts from the value ``subscribe()`` yields fails the type
check.  The ``isinstance`` assertions check the same thing at runtime.
"""

import asyncio
import pickle
from collections.abc import Callable
from contextlib import aclosing
from datetime import datetime, timezone
from typing import get_type_hints

import cloudpickle
import pytest
from typing_extensions import assert_type

from docket import Docket, Execution, ExecutionState
from docket.execution import StateEvent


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


def test_state_event_type_hints_resolve_at_runtime():
    assert get_type_hints(StateEvent)["state"] is ExecutionState


@pytest.mark.parametrize("dumps", [pickle.dumps, cloudpickle.dumps])
def test_execution_state_pickles_under_docket_execution(
    dumps: Callable[[object], bytes],
):
    """Releases before the enum had its own module can unpickle it."""
    pickled = dumps(ExecutionState.RUNNING)

    assert b"docket.execution\x94" in pickled
    assert b"_execution_state" not in pickled
