//! Running one task, from its claim to its terminal state, with the
//! metrics, span, and log lines pydocket records for each run.

use std::panic::AssertUnwindSafe;
use std::sync::atomic::Ordering;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use futures::FutureExt;
use opentelemetry::KeyValue;
use opentelemetry::context::FutureExt as _;
use opentelemetry::trace::{Status, TraceContextExt};
use tracing::Instrument;

use super::run_state::{Claim, Ending, Run};
use super::session::{Active, Delivery, Shared};
use crate::behaviors::{AfterFailure, BoxError, NotAdmitted, Outcome, Release, Released};
use crate::context::{self, Context};
use crate::docket::Registered;
use crate::error::Result;
use crate::execution::State;
use crate::telemetry::{self, call_repr, format_duration};
use crate::wire::iso;

/// A handler that panicked, before or after it returned its future, fails
/// with this error.
#[derive(Debug, thiserror::Error)]
#[error("the task's handler panicked: {0}")]
struct Panicked(String);

/// A task stopped by [`Docket::cancel`](crate::Docket::cancel).
#[derive(Debug, thiserror::Error)]
#[error("the task was cancelled")]
struct Cancelled;

/// The text stored for a run whose error's `Display` fails, which is the
/// text pydocket stores for an exception whose `__str__` raises.
const UNREADABLE: &str = "<exception str() failed>";

/// The text of `error`.  Its `Display` is the task author's code, which can
/// fail or panic after the task has failed, so the run still fails and the
/// runner goes on, with [`UNREADABLE`] as the text.
fn error_text(error: &BoxError) -> String {
    let written = std::panic::catch_unwind(AssertUnwindSafe(|| {
        let mut text = String::new();
        std::fmt::write(&mut text, format_args!("{error}")).map(|()| text)
    }));
    written
        .ok()
        .and_then(Result::ok)
        .unwrap_or_else(|| UNREADABLE.to_owned())
}

/// The handler for a task with no handler of its own and no fallback: it
/// warns and completes, as pydocket's `default_fallback_task` does, so the
/// run is counted and traced like any other.
static DEFAULT_FALLBACK: LazyLock<Registered> = LazyLock::new(|| {
    Registered::fallback(|ctx: Context, _args: serde_json::Value| async move {
        tracing::warn!(
            "Unknown task {:?} received - dropping. \
             Register it with docket.register before the worker starts.",
            ctx.function()
        );
        Ok::<_, std::convert::Infallible>(serde_json::Value::Null)
    })
});

pub(super) async fn run(worker: Arc<Shared>, delivery: Delivery) -> Result<()> {
    let message = &delivery.message;
    // Logs inside the handler carry the run's fields, the way pydocket's
    // TaskLogger adds them.
    let span = tracing::info_span!(
        "docket.task",
        "docket.name" = worker.docket.name(),
        "docket.worker" = %worker.settings.name,
        "docket.task" = %message.function,
        "docket.key" = %message.key,
        "docket.when" = %iso(message.when),
        "docket.attempt" = message.attempt,
    );
    let active = worker.start(&delivery.id, &message.key);
    let result = execute(&worker, &delivery, &active)
        .instrument(span.clone())
        .await;
    worker.finish(&delivery.id);
    match result {
        // Nothing acknowledged the delivery, so it stays pending, and the
        // redelivery sweep hands it to a worker once its lease runs out.
        // Ending the session here would stop every other run for one run's
        // error.
        Err(error) if error.is_refused_command() => {
            worker.disrupted();
            span.in_scope(|| {
                tracing::warn!(
                    %error,
                    "Redis refused a command for task {:?}, so it will be redelivered",
                    message.key
                );
            });
            Ok(())
        }
        result => result,
    }
}

async fn execute(worker: &Shared, delivery: &Delivery, active: &Active) -> Result<()> {
    let docket = &worker.docket;
    let message = &delivery.message;
    let mut registered = docket
        .registered(&message.function)
        .or_else(|| worker.settings.fallback.clone())
        .unwrap_or_else(|| DEFAULT_FALLBACK.clone());
    let args = serde_json::from_str(&message.args).unwrap_or(serde_json::Value::Null);
    let run = Run {
        docket,
        delivery,
        worker: &worker.settings.name,
        name: registered.name.unwrap_or(&message.function),
        call: call_repr(&message.function, registered.fields, &args, &message.key),
    };
    let metrics = &docket.telemetry().metrics;

    if docket.is_struck(message) {
        tracing::warn!("🗙 {}", run.call);
        metrics.tasks_stricken.add(1, &run.labels_where("worker"));
        return run.strike().await;
    }
    let (generation, unreadable) = match run.claim().await? {
        Claim::Claimed(generation) => {
            worker.limited.count_run(&message.key);
            (generation, None)
        }
        // Docket::cancel counted the cancellation already.
        Claim::Cancelled => {
            tracing::info!("✗ {} (cancelled)", run.call);
            return Ok(());
        }
        Claim::Superseded => {
            tracing::info!("↬ {} (superseded)", run.call);
            metrics.tasks_superseded.add(1, &run.labels_where("worker"));
            return Ok(());
        }
        Claim::Unreadable(reason) => {
            worker.limited.count_run(&message.key);
            (message.generation, Some(reason))
        }
        // The claim script may have acknowledged the delivery, so this run
        // writes nothing, and the redelivery sweep hands back any delivery
        // it left pending.
        Claim::Unknown(reason) => {
            tracing::error!(
                reason,
                "Could not read the claim of task {:?}, so its state is unknown; \
                 if the claim did not acknowledge the delivery, the redelivery \
                 sweep hands it back",
                message.key
            );
            return Ok(());
        }
    };

    let labels = run.labels();
    let punctuality = docket.now().0.duration_since(message.when.0).as_secs_f64();
    metrics.tasks_started.add(1, &labels);
    if delivery.redelivered {
        metrics.tasks_redelivered.add(1, &labels);
    }
    metrics.tasks_running.add(1, &labels);
    metrics.task_punctuality.record(punctuality, &labels);
    let arrow = if message.attempt > 1 { "↬" } else { "↪" };
    tracing::info!("{arrow} [{}] {}", format_duration(punctuality), run.call);

    let mut attributes = telemetry::worker_labels(docket.name(), &worker.settings.name);
    attributes.extend(telemetry::run_attributes(message));
    let span =
        docket
            .telemetry()
            .consumer_span(message, attributes, worker.settings.parent_task_spans);
    // A safeguard releases parked tasks. Applying a limit to it could
    // park the only task able to free a slot.
    let refusal = unreadable.or_else(|| {
        if registered.name == Some(<crate::behaviors::SafeguardWake as crate::Task>::NAME) {
            return None;
        }
        registered
            .hooks
            .merge(&worker.settings.hooks)
            .err()
            .map(|e| e.to_string())
    });
    let (result, duration) = match refusal {
        None => {
            let ctx = context(worker, delivery, &registered, generation);
            attempt(&run, &registered, &ctx, active, generation)
                .with_context(span.clone())
                .await
        }
        Some(reason) => {
            let ended = refused_run(&run, active, generation, reason)
                .with_context(span.clone())
                .await;
            (ended, 0.0)
        }
    };
    span.span().end();

    metrics.tasks_running.add(-1, &labels);
    metrics.tasks_completed.add(1, &labels);
    metrics.task_duration.record(duration, &labels);
    result
}

/// Redelivery cannot fix an unreadable hash or conflicting behaviors.
async fn refused_run(
    run: &Run<'_>,
    active: &Active,
    generation: i64,
    reason: String,
) -> Result<()> {
    let span = opentelemetry::Context::current();
    // A cancel that came after the claim wins, as it does for a run.
    if active.cancelled_by_docket.load(Ordering::SeqCst) {
        return cancelled(run, &span, generation, 0.0).await;
    }
    let error = reason;
    run.docket
        .telemetry()
        .metrics
        .tasks_failed
        .add(1, &run.labels());
    telemetry::fail(&span, &error);
    tracing::error!(error, "↩ {}", run.call);
    let error = vec![("error".to_owned(), error.into_bytes())];
    run.terminal(State::Failed, generation, error).await
}

/// Admits and runs the task, then records its end.  Returns the outcome and
/// how long the handler ran, which is zero for a run that admission
/// blocked, as in pydocket.
async fn attempt(
    run: &Run<'_>,
    registered: &Registered,
    ctx: &Context,
    active: &Active,
    generation: i64,
) -> (Result<()>, f64) {
    let span = opentelemetry::Context::current();
    let metrics = &run.docket.telemetry().metrics;
    let started = Instant::now();

    let releases = match admit(registered, ctx).await {
        Ok(releases) => releases,
        Err(NotAdmitted::Failed(error)) => {
            let duration = started.elapsed().as_secs_f64();
            // A cancel that came while the check ran wins, so a retry does
            // not queue the cancelled task again.
            if active.cancelled_by_docket.load(Ordering::SeqCst) {
                return (cancelled(run, &span, generation, duration).await, duration);
            }
            metrics.tasks_failed.add(1, &run.labels());
            return (
                fail(run, registered, ctx, error, generation, duration).await,
                duration,
            );
        }
        Err(NotAdmitted::Blocked(blocked)) => {
            // Admission control asks for the task to come back later, which
            // is not a failure, so the span says what happened and ends ok.
            span.span().add_event(
                "exception",
                vec![KeyValue::new(
                    "exception.message",
                    blocked.reason().to_owned(),
                )],
            );
            span.span().set_status(Status::Ok);
            return (run.blocked(&blocked, generation).await, 0.0);
        }
    };

    let outcome = call(registered, ctx, active).await;
    let duration = started.elapsed().as_secs_f64();
    let was_cancelled = active.cancelled_by_docket.load(Ordering::SeqCst);
    let result = match outcome {
        _ if was_cancelled => {
            release(releases, Released::Ran).await;
            cancelled(run, &span, generation, duration).await
        }
        Ok(output) => {
            metrics.tasks_succeeded.add(1, &run.labels());
            span.span().set_status(Status::Ok);
            let after = complete(registered, ctx, Ok(output.clone())).await;
            let result = run
                .succeed(after.as_ref(), output, generation, duration)
                .await;
            release(releases, Released::Ran).await;
            result
        }
        Err(error) => {
            release(releases, Released::Ran).await;
            metrics.tasks_failed.add(1, &run.labels());
            fail(run, registered, ctx, error, generation, duration).await
        }
    };
    (result, duration)
}

/// Ends a run that [`Docket::cancel`](crate::Docket::cancel) stopped.
async fn cancelled(
    run: &Run<'_>,
    span: &opentelemetry::Context,
    generation: i64,
    duration: f64,
) -> Result<()> {
    span.span().set_status(Status::Ok);
    tracing::info!("✗ [{}] {} (cancelled)", format_duration(duration), run.call);
    run.terminal(State::Cancelled, generation, Vec::new()).await
}

/// Ends a failed run: a retry when the failure hook asks for one, otherwise
/// the completion hook's decision and a failed state.  The run's span gets
/// the error first.
async fn fail(
    run: &Run<'_>,
    registered: &Registered,
    ctx: &Context,
    error: BoxError,
    generation: i64,
    duration: f64,
) -> Result<()> {
    let message = error_text(&error);
    telemetry::fail(&opentelemetry::Context::current(), &message);
    let error_type = if error.is::<crate::behaviors::TimedOut>() {
        Some(std::any::type_name::<crate::behaviors::TimedOut>())
    } else if error.is::<Panicked>() {
        Some(std::any::type_name::<Panicked>())
    } else if registered.hooks.runtime.is_some() && ctx.timeout().is_none() {
        // A custom runtime can replace the handler's error with any BoxError.
        None
    } else {
        ctx.error_type()
    };
    let error = Arc::new(error);
    if let Some(failure) = &registered.hooks.failure
        && let AfterFailure::RetryAt(when) = failure(ctx.clone(), Arc::clone(&error)).await
    {
        return run.retry(when, generation, duration, &message).await;
    }
    let outcome: Outcome = Err(Box::new(Failed(message.clone())));
    let ending = match complete(registered, ctx, outcome).await {
        Some(after) => run.after_completion(&after, generation, duration).await?,
        None => Ending::Normal,
    };
    if ending == Ending::Normal {
        tracing::error!(
            error = message,
            "↩ [{}] {}",
            format_duration(duration),
            run.call
        );
    }
    let mut fields = vec![("error".into(), message.into_bytes())];
    if let Some(name) = error_type {
        fields.push(("error_type".into(), name.as_bytes().to_vec()));
    }
    run.end(
        State::Failed,
        generation,
        fields,
        ending != Ending::Superseded,
    )
    .await
}

/// The error a completion hook sees for a failed task.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
struct Failed(String);

fn context(
    worker: &Shared,
    delivery: &Delivery,
    registered: &Registered,
    generation: i64,
) -> Context {
    let message = &delivery.message;
    Context::new(context::Run {
        docket: worker.docket.clone(),
        worker: worker.settings.name.clone(),
        key: message.key.clone(),
        function: message.function.clone(),
        attempt: message.attempt,
        when: message.when,
        args: (registered.arguments)(&message.args),
        behaviors: registered
            .hooks
            .contexts
            .iter()
            .map(|make| make(worker.docket.now()))
            .collect(),
        delivery: context::Delivery {
            message_id: delivery.id.clone(),
            message: crate::execution::Message {
                generation,
                ..message.clone()
            },
            redelivered: delivery.redelivered,
            redelivery_timeout: worker.settings.redelivery_timeout,
            scheduling_resolution: worker.settings.scheduling_resolution,
        },
    })
}

/// Runs every admission hook in order, even after one refuses, as pydocket
/// enters every dependency before it acts on any.  The first block wins
/// over any failure, as a block does in pydocket over a failure from
/// another parameter, and the hooks that admitted the task give back what
/// they gave it.  A failure counts as a run that failed, so those hooks
/// release as they do after a run, and a rate limit keeps its call.
async fn admit(
    registered: &Registered,
    ctx: &Context,
) -> std::result::Result<Vec<Release>, NotAdmitted> {
    let mut releases = Vec::new();
    let mut blocked = None;
    let mut failed = None;
    for admission in &registered.hooks.admissions {
        match admission(ctx.clone()).await {
            Ok(admitted) => releases.extend(admitted.release),
            Err(NotAdmitted::Blocked(block)) => {
                blocked.get_or_insert(block);
            }
            Err(NotAdmitted::Failed(error)) => {
                failed.get_or_insert(error);
            }
        }
    }
    if let Some(block) = blocked {
        release(releases, Released::Blocked).await;
        return Err(NotAdmitted::Blocked(block));
    }
    if let Some(error) = failed {
        release(releases, Released::Ran).await;
        return Err(NotAdmitted::Failed(error));
    }
    Ok(releases)
}

/// Releases what the admission hooks gave a task, newest first.
async fn release(mut releases: Vec<Release>, why: Released) {
    while let Some(release) = releases.pop() {
        release(why).await;
    }
}

/// Runs the handler, through the task's runtime hook, until it returns or
/// someone cancels it.
async fn call(registered: &Registered, ctx: &Context, active: &Active) -> Outcome {
    let args = ctx.delivery().message.args.clone();
    // The handler runs on the first poll, inside `catch_unwind`, because a
    // handler can do its work, and panic, before it returns its future.
    let task = async { (registered.handler)(ctx.clone(), &args).await };
    let task = AssertUnwindSafe(task).catch_unwind().map(|outcome| {
        outcome.unwrap_or_else(|panic| {
            let message = panic
                .downcast_ref::<&str>()
                .map(ToString::to_string)
                .or_else(|| panic.downcast_ref::<String>().cloned())
                .unwrap_or_default();
            Err(Box::new(Panicked(message)) as BoxError)
        })
    });
    let task = match &registered.hooks.runtime {
        Some(runtime) => runtime.run(ctx, Box::pin(task)),
        None => Box::pin(task),
    };
    tokio::select! {
        outcome = task => outcome,
        () = active.cancel.cancelled() => Err(Box::new(Cancelled)),
    }
}

/// Runs the completion hook, or returns `None` when the task has none.
async fn complete(
    registered: &Registered,
    ctx: &Context,
    outcome: Outcome,
) -> Option<crate::behaviors::AfterCompletion> {
    let completion = registered.hooks.completion.as_ref()?;
    Some(completion(ctx.clone(), Arc::new(outcome)).await)
}
