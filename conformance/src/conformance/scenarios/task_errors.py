"""A worker-wide retry runs the task twice, then the producer sees its error."""

from ..harness import Harness

TIMEOUT = 30


async def run(harness: Harness) -> None:
    await harness.start("worker")
    await harness.produce(timeout=15)
    await harness.events.read_to_end()
    attempts = harness.events.matching("attempt", task="print_job")
    assert [event.attempt for event in attempts] == [1, 2], attempts
    (failure,) = harness.events.matching("Offline: printer offline", task="print_job")
    assert failure.key == "order"
    assert await harness.settled_state("order") == "failed"
