//! Tasks on a cron schedule.

use std::marker::PhantomData;

use croner::parser::CronParser;
use jiff::tz::AmbiguousOffset;

use super::perpetual::{Automatic, Manual, PerpetualControl};
use super::{AfterCompletion, Behavior, Completion, Hooks, Outcome};
use crate::context::Context;
use crate::error::{Error, Result};
use crate::task::Task;
use crate::{TimeZone, Timestamp};

/// Runs a task on a cron schedule, in a time zone.  A cron task is
/// automatic, like an automatic [`Perpetual`](super::Perpetual): every worker
/// adds it when it starts, so its arguments need a `Default`.
/// [`Cron::manual`] runs it only after something adds it.
///
/// Expressions have five fields, or six with seconds first, or are one of
/// `@yearly`, `@annually`, `@monthly`, `@weekly`, `@daily`, `@midnight`, and
/// `@hourly`.  They mean what they mean in pydocket, which refuses a field
/// for the year, `?`, a `W` other than `LW`, and an expression that never
/// matches, so this does too.  A task matches the day of the month or the
/// day of the week, but both when either field starts with `*`.
///
/// A five-field schedule whose minute and hour both start with a number
/// runs once at a repeated time, on its first pass. A skipped time runs
/// at the first instant after the jump, even on the next day. This includes
/// stepped ranges such as `0 1-23/2 * * *`. With a leading `*` in either
/// field, or with six fields, both passes count and skipped times don't run.
///
/// Each run's next match counts from when the run started, so a run still
/// going at its next match is followed by that match's run at once.
#[derive(Clone, Debug)]
pub struct Cron<Mode = Automatic> {
    schedule: croner::Cron,
    timezone: TimeZone,
    fixed: bool,
    mode: PhantomData<Mode>,
}

impl Cron {
    /// Parses a cron expression, scheduled in UTC.
    pub fn new(expression: &str) -> Result<Self> {
        let expression = if expression.trim().eq_ignore_ascii_case("@midnight") {
            "@daily"
        } else {
            expression
        };
        let fields: Vec<&str> = expression.split_whitespace().collect();
        let schedule = CronParser::builder()
            .dom_and_dow(joins_days_with_and(&fields))
            // Accept a step from a single start, such as 5/15. The same
            // option admits /15, so reject a missing start below.
            .sloppy_ranges(true)
            .build()
            .parse(&with_sunday_ranges(expression))
            .map_err(|error| {
                Error::Invalid(format!("{expression} is not a cron expression: {error}"))
            })?;
        if let Some(reason) = refused_by_pydocket(expression, &schedule) {
            return Err(Error::Invalid(format!(
                "{expression} is not a cron expression: {reason}"
            )));
        }
        Ok(Self {
            schedule,
            timezone: TimeZone::UTC,
            fixed: is_fixed(&fields),
            mode: PhantomData,
        })
    }

    /// Runs the task only after something adds it.
    #[must_use]
    pub fn manual(self) -> Cron<Manual> {
        Cron {
            schedule: self.schedule,
            timezone: self.timezone,
            fixed: self.fixed,
            mode: PhantomData,
        }
    }
}

/// Whether a task must match both the day of the month and the day of the
/// week, instead of either one.  pydocket's parser follows Vixie cron: AND
/// when either field starts with `*`, as in `*/2` or `*/3`, and OR otherwise.
fn joins_days_with_and(fields: &[&str]) -> bool {
    matches!(fields.len(), 5 | 6)
        && (fields[fields.len() - 3].starts_with('*') || fields[fields.len() - 1].starts_with('*'))
}

/// croner reads a range ending in SUN as ending in 7, even when it
/// starts with 0. In that case both ends mean the same Sunday.
fn with_sunday_ranges(expression: &str) -> String {
    let Some((rest, weekday)) = expression.trim().rsplit_once(char::is_whitespace) else {
        return expression.to_owned();
    };
    let weekday = weekday.to_ascii_uppercase().replace("0-SUN", "0-0");
    format!("{rest} {weekday}")
}

/// Vixie cron counts a stepped range like 1-23/2 as fixed, but */2 as
/// matching every pass of the clock. A seconds field always means the latter.
fn is_fixed(fields: &[&str]) -> bool {
    match fields {
        [minute, hour, _, _, _] => !minute.starts_with('*') && !hour.starts_with('*'),
        [keyword] => !keyword.eq_ignore_ascii_case("@hourly"),
        _ => false,
    }
}

/// Why pydocket's parser refuses an expression that croner accepts, if it
/// does.  The day of the month is the third field from the end, both with
/// and without a field for the seconds.
fn refused_by_pydocket(expression: &str, schedule: &croner::Cron) -> Option<&'static str> {
    let fields: Vec<&str> = expression.split_whitespace().collect();
    let day_of_month = fields.len().checked_sub(3).map(|index| fields[index]);
    if fields.len() == 7 {
        Some("it has a field for the year")
    } else if fields
        .iter()
        .flat_map(|field| field.split(','))
        .any(|item| item.starts_with('/'))
    {
        Some("a step needs a starting value")
    } else if fields.last().is_some_and(|day| {
        day.split(',').any(|item| {
            // CronSim allows names in MON#2, but only numbers in 1L.
            let item = item.to_ascii_uppercase();
            if let Some(last) = item.strip_suffix('L') {
                last.parse::<u8>().is_err()
            } else {
                item.contains('#') && item.contains(['-', '/', '*'])
            }
        })
    }) {
        Some("a numbered weekday must be a single day")
    } else if expression.contains('?') {
        Some("it uses ?")
    } else if day_of_month.is_some_and(|day| {
        day.split(',').any(|item| {
            let item = item.to_ascii_uppercase();
            item.contains('W') && item != "LW"
        })
    }) {
        Some("its day of the month uses W, other than LW")
    } else if schedule
        .find_next_occurrence(
            &jiff::Timestamp::now().to_zoned_datetime(jiff::tz::TimeZone::UTC),
            false,
        )
        .is_err()
    {
        Some("it never matches")
    } else {
        None
    }
}

impl<Mode> Cron<Mode> {
    /// Reads the schedule in `timezone`, so that it follows daylight saving
    /// time there.
    #[must_use]
    pub fn timezone(mut self, timezone: impl Into<TimeZone>) -> Self {
        self.timezone = timezone.into();
        self
    }

    /// The first time after `after` that the schedule matches.
    fn next_after(&self, after: Timestamp) -> Option<Timestamp> {
        // Search the civil clock first. A gap can end on a different
        // weekday, so checking the schedule after resolving the time would
        // lose a Saturday run that moves to Sunday at midnight.
        let zone = &self.timezone.0;
        let start = zone.to_datetime(after.0);
        let mut next = self.schedule.find_next_occurrence(&start, false).ok();

        // On the first pass of a repeated time, the clock can go back
        // before the next match and repeat an earlier matching time.
        let mut fold = if !self.fixed
            && zone
                .to_ambiguous_timestamp(start)
                .later()
                .is_ok_and(|later| later > after.0)
        {
            zone.following(after.0)
                .next()
                .map(|change| change.timestamp())
        } else {
            None
        };

        // Keep the same limit as cronsim even when every match is skipped.
        while let Some((wall, candidate, first)) = next.and_then(|wall| {
            let candidate = zone.to_ambiguous_timestamp(wall);
            candidate
                .earlier()
                .ok()
                .map(|first| (wall, candidate, first))
        }) {
            if let Some(change) = fold.take().filter(|change| first >= *change) {
                next = self
                    .schedule
                    .find_next_occurrence(&zone.to_datetime(change), true)
                    .ok();
            } else if wall.year() > start.year() + 50 {
                break;
            } else if matches!(candidate.offset(), AmbiguousOffset::Gap { .. }) {
                let change = zone
                    .following(first)
                    .next()
                    .map(|change| change.timestamp());
                if self.fixed {
                    return change.map(Timestamp);
                }
                next = change.and_then(|instant| {
                    self.schedule
                        .find_next_occurrence(&zone.to_datetime(instant), true)
                        .ok()
                });
            } else if first > after.0 {
                return Some(Timestamp(first));
            } else if !self.fixed {
                return candidate.later().ok().map(Timestamp);
            } else {
                next = self.schedule.find_next_occurrence(&wall, false).ok();
            }
        }
        None
    }

    fn attach_cron<T: Task>(&self, hooks: &mut Hooks<'_, T>) {
        hooks.context_at(PerpetualControl::new);
        hooks.completion(Schedule {
            cron: Cron {
                schedule: self.schedule.clone(),
                timezone: self.timezone.clone(),
                fixed: self.fixed,
                mode: PhantomData::<Manual>,
            },
        });
    }
}

impl<T: Task + Default> Behavior<T> for Cron<Automatic> {
    fn attach(self, hooks: &mut Hooks<'_, T>) {
        self.attach_cron(hooks);
        hooks.automatic_at(move |now| self.next_after(now));
    }
}

impl<T: Task> Behavior<T> for Cron<Manual> {
    fn attach(self, hooks: &mut Hooks<'_, T>) {
        self.attach_cron(hooks);
    }
}

struct Schedule {
    cron: Cron<Manual>,
}

impl Completion for Schedule {
    async fn on_complete(&self, ctx: &Context, _outcome: &Outcome) -> AfterCompletion {
        let control = ctx
            .perpetual()
            .expect("a cron task gives each run its control");
        self.cron
            .next_after(control.started_at)
            .map_or(AfterCompletion::Finish, |next| control.decide(next))
    }
}

#[cfg(test)]
mod tests;
