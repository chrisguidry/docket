//! Running a task once after its calls settle.

use std::time::Duration;

use super::subject::subject;
use super::{Admission, AdmissionBlocked, Admitted, Behavior, Hooks, NotAdmitted};
use crate::context::Context;
use crate::scripts;
use crate::task::Task;
use crate::wire::millis;

/// Runs a task once its calls stop coming for `settle`.  The first call
/// waits; later calls inside the window are dropped, and each one restarts
/// the wait.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Debounce {
    settle: Duration,
    field: Option<String>,
    scope: Option<String>,
}

impl Debounce {
    /// Debounces the whole task.
    #[must_use]
    pub fn new(settle: Duration) -> Self {
        Self {
            settle,
            field: None,
            scope: None,
        }
    }

    /// Debounces each value of `field` on its own.  A task without the
    /// field counts as its serde default, or `null` when it has none.
    pub fn per_field(field: impl Into<String>, settle: Duration) -> Self {
        Self {
            field: Some(field.into()),
            ..Self::new(settle)
        }
    }

    /// Keeps the debounce's keys under `scope` instead of the docket's name.
    #[must_use]
    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }
}

impl<T: Task> Behavior<T> for Debounce {
    fn attach(self, hooks: &mut Hooks<'_, T>) {
        hooks.exclusive("Debounce");
        hooks.admission(self);
    }
}

/// How long a debounce's keys last after each call: ten settles, unless ten
/// settles are shorter than the winner's trip through the queue.
///
/// The winner comes back after its settle, once a worker moves it from the
/// queue, which takes up to one pass of a worker's scheduler.  Every worker
/// moves due tasks, so the admitting worker's own resolution bounds that
/// pass.  If the keys expired before the winner came back, it would win
/// again and reschedule itself without ever running.  Ten settles cover that
/// trip whenever nine settles reach one pass, and then the keys last exactly
/// ten settles.  Only below that do they last the settle plus four passes,
/// which leaves room for a busy worker.
pub(crate) fn ttl_ms(settle_ms: i64, scheduling_resolution: Duration) -> i64 {
    let resolution_ms = i64::try_from(scheduling_resolution.as_millis()).unwrap_or(i64::MAX);
    if settle_ms.saturating_mul(9) >= resolution_ms {
        settle_ms.saturating_mul(10)
    } else {
        settle_ms.saturating_add(resolution_ms.saturating_mul(4))
    }
}

const PROCEED: i64 = 1;
const RESCHEDULE: i64 = 2;

impl Admission for Debounce {
    async fn admit(&self, ctx: &Context) -> Result<Admitted, NotAdmitted> {
        let base = self.scope.as_deref().unwrap_or(ctx.docket().name());
        let tag = subject(ctx, self.field.as_deref());
        // The braces make the two keys one cluster slot, so that the script
        // can touch both.
        let prefix = format!("{base}:debounce:{tag}:{{{tag}}}");
        let settle_ms = i64::try_from(self.settle.as_millis()).unwrap_or(i64::MAX);
        let call = scripts::Debounce {
            winner_key: format!("{prefix}:winner"),
            seen_key: format!("{prefix}:last_seen"),
            execution_key: ctx.key().to_owned(),
            settle_ms,
            now_ms: millis(ctx.docket().now()),
            ttl_ms: ttl_ms(settle_ms, ctx.delivery().scheduling_resolution),
        }
        .call();
        match super::run_script::<(i64, i64)>(ctx.docket(), &call).await {
            Ok((PROCEED, _)) => Ok(Admitted::now()),
            Ok((RESCHEDULE, remaining)) => {
                Err(AdmissionBlocked::new("waiting for calls to settle")
                    .retry_delay(Duration::from_millis(remaining.try_into().unwrap_or(0)))
                    .into())
            }
            Ok(_) => Err(AdmissionBlocked::new("a newer call is settling")
                .drop_task()
                .into()),
            Err(error) => Err(NotAdmitted::failed(format!("debouncing failed: {error}"))),
        }
    }
}
