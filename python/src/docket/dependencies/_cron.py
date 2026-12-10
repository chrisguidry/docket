"""Cron-style scheduling dependency."""

from __future__ import annotations

import re
from datetime import datetime, timezone, tzinfo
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

# The end of a range to Sunday in the last field, which is the weekday.  SUN-SUN
# is left alone, because SUN-7 would match every day.
_TO_SUNDAY = re.compile(r"(?<!SUN)-SUN(?=\S*\s*$)", re.IGNORECASE)


def _with_ranges_to_sunday_as_7(expression: str) -> str:
    """Return the expression with a weekday range such as SAT-SUN as SAT-7.

    cronsim reads SUN as 0 and refuses a range that ends before it starts, but
    it also takes 7 as Sunday.  docket-rs's parser accepts these ranges.
    """
    # cronsim reads 0-SUN as Sundays, and 0-7 would make it every day.
    if "0-SUN" in expression.upper():
        return expression
    return _TO_SUNDAY.sub("-7", expression)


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
                - Vixie cron keywords: @yearly, @annually, @monthly, @weekly,
                  @daily, @midnight, @hourly
            automatic: If set, this task will be automatically scheduled during worker
                startup and continually through the worker's lifespan. This ensures
                that the task will always be scheduled despite crashes and other
                adverse conditions. Automatic tasks must not require any arguments.
            tz: Timezone for interpreting the cron expression. Defaults to UTC.
                Use `ZoneInfo("America/Los_Angeles")` for Pacific time, etc.
                This correctly handles daylight saving time transitions.
        """
        super().__init__(automatic=automatic)
        self.expression = VIXIE_KEYWORDS.get(expression, expression)
        self.tz = tz
        self._count_from_now()

    async def __aenter__(self) -> Self:
        cron = await super().__aenter__()
        # The copy shares the declared instance's iterator, which counts from
        # when the task was declared and advances on every read.  Each run
        # needs the next match after its own start.
        cron._count_from_now()
        return cron

    def _count_from_now(self) -> None:
        self._counts_from = datetime.now(self.tz)
        self._iterator = CronSim(
            _with_ranges_to_sunday_as_7(self.expression), self._counts_from
        )

    def next_time(self) -> datetime:
        """Return the next matching cron time from the underlying iterator."""
        # When clocks go back, cronsim gives a fixed time in the repeated hour as
        # its first pass, even when it counts from the second.  That match is
        # over, and a run scheduled for it would start at once, again and again.
        # Timestamps tell the passes apart; comparing two datetimes in one zone
        # does not.
        #
        # cronsim sets fixup_tz for these schedules only, and moves them along a
        # clock without a zone, so a later match always comes.  For the others
        # it can go around a repeated hour forever, as in Pacific/Chatham.
        match = next(self._iterator)
        while (
            self._iterator.fixup_tz
            and match.timestamp() <= self._counts_from.timestamp()
        ):
            match = next(self._iterator)
        return match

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
