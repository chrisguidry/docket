//! Dropping calls that come too soon after the last run.

use std::time::Duration;

use super::subject::subject;
use super::{Admission, AdmissionBlocked, Admitted, Behavior, Hooks, NotAdmitted};
use crate::context::Context;
use crate::scripts;
use crate::task::Task;

/// Lets a task run at most once per `window`; calls inside the window are
/// dropped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cooldown {
    window: Duration,
    field: Option<String>,
    scope: Option<String>,
}

impl Cooldown {
    /// Cools down the whole task.
    #[must_use]
    pub fn new(window: Duration) -> Self {
        Self {
            window,
            field: None,
            scope: None,
        }
    }

    /// Cools down each value of `field` on its own.  A task without the
    /// field counts as its serde default, or `null` when it has none.
    pub fn per_field(field: impl Into<String>, window: Duration) -> Self {
        Self {
            field: Some(field.into()),
            ..Self::new(window)
        }
    }

    /// Keeps the cooldown's key under `scope` instead of the docket's name.
    #[must_use]
    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }
}

impl<T: Task> Behavior<T> for Cooldown {
    fn attach(self, hooks: &mut Hooks<'_, T>) {
        hooks.admission(self);
    }
}

impl Admission for Cooldown {
    async fn admit(&self, ctx: &Context) -> Result<Admitted, NotAdmitted> {
        let base = self.scope.as_deref().unwrap_or(ctx.docket().name());
        let key = format!("{base}:cooldown:{}", subject(ctx, self.field.as_deref()));
        let window_ms = i64::try_from(self.window.as_millis())
            .unwrap_or(i64::MAX)
            .max(1);
        // The token is unique to this call, so a repeat of the script finds
        // its own token and still admits; see protocol/cooldown.lua.
        let call = scripts::Cooldown {
            key,
            token: uuid::Uuid::now_v7().to_string(),
            window_ms,
        }
        .call();
        let set = super::run_script::<i64>(ctx.docket(), &call).await;
        match set {
            Ok(1) => Ok(Admitted::now()),
            Ok(_) => Err(AdmissionBlocked::new("the task is cooling down")
                .drop_task()
                .into()),
            Err(error) => Err(NotAdmitted::failed(format!(
                "checking the cooldown failed: {error}"
            ))),
        }
    }
}
