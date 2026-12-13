//! Running a failed task again.

use std::time::Duration;

use super::{AfterFailure, Behavior, BoxError, Failure, Hooks};
use crate::Timestamp;
use crate::context::Context;
use crate::task::Task;

/// Retries a failed task after a fixed delay.  `attempts` counts every run,
/// the first included, so `Retry::attempts(1)` never retries.
///
/// With [`Perpetual`](super::Perpetual) or [`Cron`](super::Cron), the
/// attempts apply within one run, and each run starts again at attempt 1.
///
/// A handler can ask for a retry at a time it chooses by returning
/// [`ForcedRetry`]; that spends an attempt like any failure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retry {
    attempts: Option<u32>,
    delay: Duration,
}

impl Retry {
    /// Up to `attempts` runs in all, with no delay between them.
    #[must_use]
    pub fn attempts(attempts: u32) -> Self {
        Self {
            attempts: Some(attempts),
            delay: Duration::ZERO,
        }
    }

    /// Retries for as long as the task fails.
    #[must_use]
    pub fn forever() -> Self {
        Self {
            attempts: None,
            delay: Duration::ZERO,
        }
    }

    /// Waits `delay` before each retry.
    #[must_use]
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = delay;
        self
    }
}

impl<T: Task> Behavior<T> for Retry {
    fn attach(self, hooks: &mut Hooks<'_, T>) {
        hooks.failure(self.clone());
        hooks.context(move || self.clone());
    }
}

impl Failure for Retry {
    async fn on_failure(&self, ctx: &Context, error: &BoxError) -> AfterFailure {
        decide(
            self.attempts,
            ctx.attempt(),
            error,
            self.delay,
            ctx.docket().now(),
        )
    }
}

/// Retries a failed task with a delay that doubles each time:
/// `minimum_delay`, then twice that, up to `maximum_delay`.
///
/// With [`Perpetual`](super::Perpetual) or [`Cron`](super::Cron), the
/// attempts apply within one run, and each run starts again at attempt 1.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExponentialRetry {
    attempts: Option<u32>,
    minimum_delay: Duration,
    maximum_delay: Duration,
}

impl ExponentialRetry {
    /// Up to `attempts` runs in all, waiting 1 s, then 2 s, and so on up to
    /// 64 s between them.
    #[must_use]
    pub fn attempts(attempts: u32) -> Self {
        Self {
            attempts: Some(attempts),
            minimum_delay: Duration::from_secs(1),
            maximum_delay: Duration::from_secs(64),
        }
    }

    /// Retries for as long as the task fails.
    #[must_use]
    pub fn forever() -> Self {
        Self {
            attempts: None,
            ..Self::attempts(1)
        }
    }

    /// The delay before the first retry.
    #[must_use]
    pub fn minimum_delay(mut self, delay: Duration) -> Self {
        self.minimum_delay = delay;
        self
    }

    /// The longest delay between two attempts.
    #[must_use]
    pub fn maximum_delay(mut self, delay: Duration) -> Self {
        self.maximum_delay = delay;
        self
    }

    /// The delay after attempt `attempt` fails.
    fn delay_after(&self, attempt: u32) -> Duration {
        let exponent = attempt.saturating_sub(1);
        2u32.checked_pow(exponent)
            .and_then(|factor| self.minimum_delay.checked_mul(factor))
            .map_or(self.maximum_delay, |delay| delay.min(self.maximum_delay))
    }
}

impl<T: Task> Behavior<T> for ExponentialRetry {
    fn attach(self, hooks: &mut Hooks<'_, T>) {
        hooks.failure(self.clone());
        hooks.context(move || self.clone());
    }
}

impl Failure for ExponentialRetry {
    async fn on_failure(&self, ctx: &Context, error: &BoxError) -> AfterFailure {
        decide(
            self.attempts,
            ctx.attempt(),
            error,
            self.delay_after(ctx.attempt()),
            ctx.docket().now(),
        )
    }
}

/// The retry policy for this attempt.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Total attempts, including the first. None means unlimited.
    pub attempts: Option<u32>,
    /// The delay after this attempt fails, unless the handler requests its own.
    pub delay: Duration,
}

impl Context {
    /// The retry policy, if this run has a fixed or exponential retry.
    #[must_use]
    pub fn retry(&self) -> Option<RetryPolicy> {
        self.behavior::<Retry>()
            .map(|retry| RetryPolicy {
                attempts: retry.attempts,
                delay: retry.delay,
            })
            .or_else(|| {
                self.behavior::<ExponentialRetry>()
                    .map(|retry| RetryPolicy {
                        attempts: retry.attempts,
                        delay: retry.delay_after(self.attempt()),
                    })
            })
    }
}

fn decide(
    attempts: Option<u32>,
    attempt: u32,
    error: &BoxError,
    delay: Duration,
    now: Timestamp,
) -> AfterFailure {
    if attempts.is_some_and(|attempts| attempt >= attempts) {
        return AfterFailure::Fail;
    }
    let after = |delay: Duration| now.saturating_add(delay);
    AfterFailure::RetryAt(match error.downcast_ref::<ForcedRetry>() {
        Some(ForcedRetry(When::After(delay))) => after(*delay),
        Some(ForcedRetry(When::At(when))) => (*when).max(now),
        None => after(delay),
    })
}

/// An error that asks for a retry after a delay, or at a time, that the
/// handler chooses.
///
/// ```
/// # use docket::behaviors::ForcedRetry;
/// # use std::time::Duration;
/// async fn charge() -> Result<(), ForcedRetry> {
///     Err(ForcedRetry::after(Duration::from_secs(5 * 60)))
/// }
/// ```
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the task asked to run again {0}")]
pub struct ForcedRetry(When);

/// When a forced retry runs.  A time stays a time until the retry is
/// decided, because only then is the docket's clock at hand, and a
/// `memory://` docket's clock can be ahead of the system's.
#[derive(Clone, Debug, PartialEq, Eq)]
enum When {
    After(Duration),
    At(Timestamp),
}

impl std::fmt::Display for When {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::After(delay) => write!(f, "in {delay:?}"),
            Self::At(when) => write!(
                f,
                "at {}",
                when.0.display_with_offset(jiff::tz::Offset::UTC)
            ),
        }
    }
}

impl ForcedRetry {
    /// Retries after `delay`.
    #[must_use]
    pub fn after(delay: Duration) -> Self {
        Self(When::After(delay))
    }

    /// Retries at `when` on the docket's clock, or now when `when` has
    /// passed.
    #[must_use]
    pub fn at(when: impl Into<Timestamp>) -> Self {
        Self(When::At(when.into()))
    }
}

#[cfg(test)]
mod tests;
