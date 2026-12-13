"""Cron schedules with weekday ranges that end on Sunday, and around clock changes."""

import asyncio
import json
import struct
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest

from docket import Cron, Docket, Worker
from tests.conftest import wait_until


def test_a_weekday_range_to_sunday_keeps_its_expression():
    """Cron rewrites the range for cronsim, but the attribute stays as written."""
    cron = Cron("0 0 * * sat-sun", automatic=False)
    assert cron.expression == "0 0 * * sat-sun"


def test_a_weekday_range_from_0_to_sunday_matches_only_sundays():
    cron = Cron("0 0 * * 0-SUN", automatic=False)
    assert [cron.next_time().strftime("%a") for _ in range(2)] == ["Sun", "Sun"]


# docket-rs's tests read the same table, so both implementations find the same
# matches around the hours that a clock change skips or repeats.
CLOCK_CHANGES = json.loads(
    (Path(__file__).parents[2] / "conformance" / "cron-expressions.json").read_text()
)["clock_changes"]


def _instant(text: str) -> datetime:
    return datetime.fromisoformat(text.replace("Z", "+00:00"))


@pytest.mark.parametrize(
    "expression, tz, after, expected",
    [
        (row["expression"], row["timezone"], row["after"], row["matches"])
        for row in CLOCK_CHANGES
    ],
)
def test_cron_follows_the_shared_table_when_the_clocks_change(
    expression: str, tz: str, after: str, expected: list[str]
):
    zone = ZoneInfo(tz)
    with patch("docket.dependencies._cron.datetime") as clock:
        clock.now.return_value = _instant(after).astimezone(zone)
        cron = Cron(expression, automatic=False, tz=zone)

    # Python never finds a time in a repeated hour equal to a time in another
    # zone, so the comparison is in UTC.
    matches = [cron.next_time().astimezone(timezone.utc) for _ in expected]
    assert matches == [_instant(match) for match in expected]


@pytest.mark.parametrize("expression", ["*/15 3 * * *", "0 */15 3 * * *"])
def test_the_search_for_a_match_ends_when_cronsim_repeats_itself(expression: str):
    """Pacific/Chatham's clocks go back to 02:45, in the middle of an hour, and
    cronsim then gives the same matches again and again.  A search that waited
    for a later one would hold up every task on the worker."""
    zone = ZoneInfo("Pacific/Chatham")
    with patch("docket.dependencies._cron.datetime") as clock:
        clock.now.return_value = _instant("2027-04-03T13:45:00Z").astimezone(zone)
        cron = Cron(expression, automatic=False, tz=zone)

    assert cron.next_time().tzinfo is zone


def _zone_whose_clocks_go_back(change: datetime) -> ZoneInfo:
    """A zone that is an hour ahead of UTC until ``change``, and then level with it."""
    counts = (0, 0, 0, 1, 2, 4)  # one change, two offsets, four bytes of names
    header = struct.pack(">4s16x6l", b"TZif", *counts)
    second_offset_from = struct.pack(">lB", int(change.timestamp()), 1)
    offsets = struct.pack(">lBBlBB", 3600, 0, 0, 0, 0, 0)
    return ZoneInfo.from_file(BytesIO(header + second_offset_from + offsets + b"TST\0"))


async def test_a_run_in_the_second_pass_of_a_repeated_hour_is_not_repeated(
    docket: Docket, worker: Worker
):
    """The task's time of day already passed once, so its next run is tomorrow's."""
    now = datetime.now(timezone.utc)
    zone = _zone_whose_clocks_go_back(now - timedelta(minutes=10))
    later = now + timedelta(minutes=20)
    daily = f"{later.minute} {later.hour} * * *"
    runs = 0

    async def nightly(cron: Cron = Cron(daily, automatic=False, tz=zone)):
        nonlocal runs
        runs += 1

    async def repeated_or_waiting_for_tomorrow() -> bool:
        pending = (await docket.snapshot()).future
        tomorrow = datetime.now(timezone.utc) + timedelta(hours=12)
        return runs > 1 or any(execution.when > tomorrow for execution in pending)

    await docket.add(nightly, key="nightly")()
    running = asyncio.create_task(worker.run_forever())
    await wait_until(
        repeated_or_waiting_for_tomorrow, description="the schedule after the first run"
    )
    running.cancel()
    await asyncio.gather(running, return_exceptions=True)

    assert runs == 1
    await docket.cancel("nightly")


def test_a_schedule_whose_every_match_is_skipped_stops_searching():
    """New York skips 02:30 every second Sunday in March."""
    zone = ZoneInfo("America/New_York")
    with patch("docket.dependencies._cron.datetime") as clock:
        clock.now.return_value = _instant("2026-01-01T00:00:00Z").astimezone(zone)
        cron = Cron("0 30 2 * MAR SUN#2", automatic=False, tz=zone)

    with pytest.raises(StopIteration):
        cron.next_time()
