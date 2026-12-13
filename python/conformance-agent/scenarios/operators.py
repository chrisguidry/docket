"""Schedule a task the operator can strike, restore, and see in a snapshot."""

from typing import Any

from docket import Docket
from docket.tasks import trace

WORKER: dict[str, Any] = {}
tasks = [trace]


async def produce(docket: Docket) -> None:
    await docket.wait_for_strikes_loaded()
    await docket.add(trace, key="order")("received")
