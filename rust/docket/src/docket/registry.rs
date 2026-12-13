use std::collections::HashMap;
use std::future::Future;
use std::marker::PhantomData;
use std::sync::Arc;

use futures::{FutureExt, TryFutureExt, future};

use super::Docket;
use crate::behaviors::{
    Automatic, Behavior, BoxError, ErasedHooks, SafeguardWake, TaskFuture, safeguard_wake,
};
use crate::context::Context;
use crate::task::{Task, TaskField};

/// A handler with its argument and output types erased: it takes the
/// arguments as JSON text and returns the output as JSON.
pub(crate) type Handler = Arc<dyn Fn(Context, &str) -> TaskFuture<'static> + Send + Sync>;

/// A task's handler and the hooks its behaviors attached.
#[derive(Clone)]
pub(crate) struct Registered {
    pub handler: Handler,
    pub hooks: ErasedHooks,
    /// The task's fields, for the call its log lines show.
    pub fields: &'static [TaskField],
    /// The task's own name, which its next perpetual run carries even when
    /// this run came under another name.  A fallback has none.
    pub name: Option<&'static str>,
    /// Reads a message's arguments for the behaviors that look at a field.
    pub arguments: fn(&str) -> serde_json::Value,
}

impl Registered {
    pub fn new<T, F, Fut, E>(handler: F) -> Self
    where
        T: Task,
        F: Fn(Context, T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<T::Output, E>> + Send + 'static,
        E: Into<BoxError>,
    {
        let handler: Handler = Arc::new(move |ctx: Context, args: &str| {
            let called = serde_json::from_str::<T>(args).map(|args| {
                handler(ctx.clone(), args).map_err(move |error| ctx.handler_error(error))
            });
            future::ready(called.map_err(BoxError::from))
                .try_flatten()
                .and_then(|output| {
                    future::ready(serde_json::to_value(output).map_err(BoxError::from))
                })
                .boxed()
        });
        Self {
            handler,
            hooks: ErasedHooks::default(),
            fields: T::FIELDS,
            name: Some(T::NAME),
            arguments: arguments::<T>,
        }
    }

    /// A handler for any task, which takes the arguments as JSON.
    pub fn fallback<F, Fut, E>(handler: F) -> Self
    where
        F: Fn(Context, serde_json::Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, E>> + Send + 'static,
        E: Into<BoxError>,
    {
        let handler: Handler = Arc::new(move |ctx: Context, args: &str| {
            let called = serde_json::from_str(args).map(|args| {
                handler(ctx.clone(), args).map_err(move |error| ctx.handler_error(error))
            });
            future::ready(called.map_err(BoxError::from))
                .try_flatten()
                .boxed()
        });
        Self {
            handler,
            hooks: ErasedHooks::default(),
            fields: &[],
            name: None,
            arguments: written,
        }
    }
}

/// The arguments as the message wrote them.
fn written(text: &str) -> serde_json::Value {
    serde_json::from_str(text).unwrap_or(serde_json::Value::Null)
}

/// The arguments as the message wrote them, with each field it left out
/// taken from the value the handler runs with, its serde default.  A
/// per-field limit then counts the call under that value, as pydocket counts
/// an omitted argument under its default.  The fields the message wrote stay
/// as written, so every implementation keys them the same way.
///
/// This compiles once for every task, so it has no branch of its own.
fn arguments<T: Task>(text: &str) -> serde_json::Value {
    with_defaults(
        written(text),
        serde_json::from_str::<T>(text)
            .ok()
            .map(serde_json::to_value),
    )
}

fn with_defaults(
    mut written: serde_json::Value,
    read: Option<serde_json::Result<serde_json::Value>>,
) -> serde_json::Value {
    if let (Some(written), Some(Ok(serde_json::Value::Object(read)))) =
        (written.as_object_mut(), read)
    {
        for (field, value) in read {
            written.entry(field).or_insert(value);
        }
    }
    written
}

impl std::fmt::Debug for Registered {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Registered").finish_non_exhaustive()
    }
}

#[derive(Default)]
pub(crate) struct Registry {
    /// Each task, by its own name.
    tasks: HashMap<String, Registered>,
    /// Every name a message can carry, its own or another, mapped to the
    /// task's own name, so that both find the same handler and behaviors.
    names: HashMap<String, String>,
}

impl Registry {
    pub fn insert(&mut self, name: &str, registered: Registered) {
        self.tasks.insert(name.to_owned(), registered);
        self.names.insert(name.to_owned(), name.to_owned());
    }

    /// Runs messages under `other` with the task named `name`.
    pub fn also_name(&mut self, name: &str, other: &str) {
        self.names.insert(other.to_owned(), name.to_owned());
    }

    pub fn get(&self, name: &str) -> Option<Registered> {
        self.names
            .get(name)
            .and_then(|own| self.tasks.get(own))
            .cloned()
    }

    pub fn change<R>(&mut self, name: &str, change: impl FnOnce(&mut Registered) -> R) -> R {
        change(
            self.tasks
                .get_mut(name)
                .expect("a registration changes only a registered task"),
        )
    }

    /// The automatic tasks, by name.
    pub fn automatic(&self) -> Vec<(String, Automatic)> {
        self.tasks
            .iter()
            .filter_map(|(name, registered)| {
                registered
                    .hooks
                    .automatic
                    .clone()
                    .map(|automatic| (name.clone(), automatic))
            })
            .collect()
    }

    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.names.keys().cloned().collect();
        names.sort();
        names
    }
}

/// A registered task, which behaviors attach to.
///
/// ```no_run
/// # use docket::{Docket, ExponentialRetry, Task, Timeout};
/// # use std::time::Duration;
/// # #[derive(serde::Serialize, serde::Deserialize, Task)]
/// # #[task(name = "charge")]
/// # struct Charge { customer: u64 }
/// # async fn example(docket: Docket) {
/// docket
///     .register(|_ctx, _args: Charge| async { Ok::<_, std::io::Error>(()) })
///     .with(ExponentialRetry::attempts(5))
///     .with(Timeout::after(Duration::from_secs(30)));
/// # }
/// ```
pub struct Registration<T> {
    docket: Docket,
    task: PhantomData<fn(T)>,
}

impl<T: Task> Registration<T> {
    pub(crate) fn new(docket: Docket) -> Self {
        Self {
            docket,
            task: PhantomData,
        }
    }

    /// Attaches a behavior to the task.
    ///
    /// # Panics
    /// Panics if two behaviors need the same exclusive hook. Use
    /// [`Self::try_with`] for settings supplied at runtime.
    #[expect(
        clippy::return_self_not_must_use,
        reason = "a registration chain ends in a statement, and that must not warn"
    )]
    pub fn with(self, behavior: impl Behavior<T>) -> Self {
        self.try_with(behavior)
            .unwrap_or_else(|error| panic!("{}: {error}", T::NAME))
    }

    /// Rejects a conflicting behavior and leaves the previous hooks intact.
    pub fn try_with(self, behavior: impl Behavior<T>) -> crate::Result<Self> {
        let hooks = ErasedHooks::from_behavior(behavior);
        self.docket
            .with_registered(T::NAME, |registered| registered.hooks.merge(&hooks))?;
        register_safeguard(&self.docket, hooks.needs_safeguard);
        Ok(self)
    }

    /// Runs the task for messages under `name` too, with the same handler
    /// and behaviors, so tasks added under an old name still run after a
    /// rename.  Adding the task still uses its own name, and a perpetual
    /// run under another name schedules its next run under the own name.
    #[expect(
        clippy::return_self_not_must_use,
        reason = "a registration chain ends in a statement, and that must not warn"
    )]
    pub fn also_named(self, name: impl Into<String>) -> Self {
        self.docket.also_name(T::NAME, &name.into());
        self
    }
}

/// Registers the task that wakes parked waiters, when a behavior needs it
/// and it is not registered yet.
pub(crate) fn register_safeguard(docket: &Docket, needed: bool) {
    if needed && docket.registered(SafeguardWake::NAME).is_none() {
        docket.register(safeguard_wake);
    }
}

#[cfg(all(test, feature = "memory"))]
mod tests;
