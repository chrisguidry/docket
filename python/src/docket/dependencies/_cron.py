"""Cron-style scheduling dependency."""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone, tzinfo
from typing import TYPE_CHECKING, Self

from cronsim import CronSim

from ._perpetual import Perpetual

if TYPE_CHECKING:  # pragma: no cover
    from ._base import TaskOutcome
    from ..execution import Execution

VIXIE_KEYWORDS: dict[str, str] = {
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
    "@monthly": "0 0 1 * *",
    "@weekly": "0 0 * * 0",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@hourly": "0 * * * *",
}

# In the weekday field, SUN-SUN and 0-SUN mean only Sunday. Changing
# their end to 7 would make them match every day.
_TO_SUNDAY = re.compile(r"(?<!SUN)(?<!0)-SUN(?=\S*\s*$)", re.IGNORECASE)


def _with_ranges_to_sunday_as_7(expression: str) -> str:
    """Return the expression with a weekday range such as SAT-SUN as SAT-7.

    cronsim reads SUN as 0 and refuses a range that ends before it starts, but
    it also takes 7 as Sunday.  docket-rs's parser accepts these ranges.
    """
    return _TO_SUNDAY.sub("-7", expression)


_SECOND = timedelta(seconds=1)


def _clock_change(wall: datetime) -> datetime:
    """First instant after the clock changes within a skipped or repeated time."""
    # The two possible offsets bracket the transition in UTC. Search there
    # because the wall clock can move backwards, even in the middle of an hour.
    zone = wall.tzinfo
    left, right = sorted(
        wall.replace(fold=fold).astimezone(timezone.utc) for fold in (0, 1)
    )
    old_offset = left.astimezone(zone).utcoffset()
    while (seconds := (right - left) // _SECOND) > 1:
        middle = left + _SECOND * (seconds // 2)
        if middle.astimezone(zone).utcoffset() == old_offset:
            left = middle
        else:
            right = middle
    return right.astimezone(zone)


class Cron(Perpetual):
    """Declare a task that should run on a cron schedule. Cron tasks are automatically
    rescheduled for the next matching time after they finish (whether they succeed or
    fail). By default, a cron task is scheduled at worker startup with `automatic=True`.

    Unlike `Perpetual` which schedules based on intervals from the current time, `Cron`
    schedules based on wall-clock time, ensuring tasks run at consistent times regardless
    of execution duration or delays.

    Supports standard cron expressions and Vixie cron-style keywords (@daily, @hourly, etc.).

    Example:

    ```python
    from zoneinfo import ZoneInfo

    async def weekly_report(cron: Cron = Cron("0 9 * * 1")) -> None:
        # Runs every Monday at 9:00 AM UTC
        ...

    async def daily_cleanup(cron: Cron = Cron("@daily")) -> None:
        # Runs every day at midnight UTC
        ...

    async def morning_standup(
        cron: Cron = Cron("0 9 * * 1-5", tz=ZoneInfo("America/Los_Angeles"))
    ) -> None:
        # Runs weekdays at 9:00 AM Pacific (handles DST automatically)
        ...
    ```
    """

    expression: str
    tz: tzinfo

    _iterator: CronSim
    _counts_from: datetime

    def __init__(
        self,
        expression: str,
        automatic: bool = True,
        tz: tzinfo = timezone.utc,
    ) -> None:
        """
        Args:
            expression: A cron expression string. Supports:
                - Standard 5-field syntax: "minute hour day month weekday"
                  (e.g., "0 9 * * 1" for Mondays at 9 AM)
                - Six fields with seconds first (e.g., "15 * * * * *")
                - Vixie cron keywords: @yearly, @annually, @monthly, @weekly,
                  @daily, @midnight, @hourly
            automatic: If set, this task will be automatically scheduled during worker
                startup and continually through the worker's lifespan. This ensures
                that the task will always be scheduled despite crashes and other
                adverse conditions. Automatic tasks must not require any arguments.
            tz: Timezone for interpreting the cron expression. Defaults to UTC.
                Use `ZoneInfo("America/Los_Angeles")` for Pacific time, etc.
                Five-field schedules whose minute and hour both start with
                a number run once at a repeated time and at the first instant
                after a skipped time. Other schedules match each occurrence
                on the clock and skip times that do not exist.
        """
        super().__init__(automatic=automatic)
        self.expression = VIXIE_KEYWORDS.get(expression, expression)
        self.tz = tz
        fields = self.expression.split()
        self._fixed = len(fields) == 5 and not any(
            field.startswith("*") for field in fields[:2]
        )
        self._count_from_now()

    async def __aenter__(self) -> Self:
        cron = await super().__aenter__()
        # The copy shares the declared instance's iterator, which counts from
        # when the task was declared and advances on every read.  Each run
        # needs the next match after its own start.
        cron._count_from_now()
        return cron

    def _count_from_now(self) -> None:
        self._counts_from = datetime.now(self.tz).replace(microsecond=0)
        self._start_after(self._counts_from)

    def _start_after(self, wall: datetime) -> None:
        # Let cronsim jump to matching dates and times on a clock that only
        # goes forward. A zoned iterator can revisit the same hour forever.
        self._iterator = CronSim(
            _with_ranges_to_sunday_as_7(self.expression), wall.replace(tzinfo=None)
        )

    def next_time(self) -> datetime:
        """Return the next match, counting from the previous one or the run's start.

        Raises StopIteration if the schedule has no match in 50 years.
        """
        self._counts_from = self._next_match(self._counts_from)
        return self._counts_from

    def _next_match(self, after: datetime) -> datetime:
        instant = after.astimezone(timezone.utc)
        wall = next(self._iterator).replace(tzinfo=self.tz, fold=0)

        # A search from the first pass can jump over the second pass of an
        # earlier wall time. Start again at the change if nothing ran before it.
        if not self._fixed and after.utcoffset() != after.replace(fold=1).utcoffset():
            change = _clock_change(after)
            if wall.astimezone(timezone.utc) >= change.astimezone(timezone.utc):
                self._start_after(change - _SECOND)
                wall = next(self._iterator).replace(tzinfo=self.tz, fold=0)

        # Keep cronsim's search limit across restarts. A schedule can match
        # only times that the zone skips, even year after year.
        while wall.year <= after.year + 50:
            first = wall.astimezone(timezone.utc)
            second = wall.replace(fold=1)
            if first > second.astimezone(timezone.utc):
                change = _clock_change(wall)
                if self._fixed:
                    self._start_after(change)
                    return change
                self._start_after(change - _SECOND)
            elif first > instant:
                return wall
            elif not self._fixed:
                return second
            wall = next(self._iterator).replace(tzinfo=self.tz, fold=0)
        raise StopIteration

    @property
    def initial_when(self) -> datetime:
        """Return the next cron time for initial scheduling."""
        return self.next_time()

    async def on_complete(self, execution: Execution, outcome: TaskOutcome) -> bool:
        """Handle completion by scheduling the next execution at the exact cron time.

        This overrides Perpetual's on_complete to ensure we hit the exact wall-clock
        time rather than adjusting for task duration.
        """
        self.at(self.next_time())
        return await super().on_complete(execution, outcome)
