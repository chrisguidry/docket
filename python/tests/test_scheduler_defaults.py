from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from docket import Docket
from docket.tasks import trace

START = datetime(2025, 1, 1, tzinfo=timezone.utc)
LATER = START + timedelta(minutes=1)


async def test_reused_scheduler_defaults_to_the_time_of_each_add(docket: Docket):
    with patch("docket.docket.datetime") as clock:
        clock.now.return_value = START
        enqueue = docket.add(trace)
        first = await enqueue("a")
        clock.now.return_value = LATER
        second = await enqueue("b")

    assert first.when == START
    assert second.when == LATER


async def test_reused_specifier_defaults_to_the_time_of_each_call(docket: Docket):
    with patch("docket.docket.datetime") as clock:
        clock.now.return_value = START
        specify = docket.call(trace)
        first = specify("a")
        clock.now.return_value = LATER
        second = specify("b")

    assert first.when == START
    assert second.when == LATER
