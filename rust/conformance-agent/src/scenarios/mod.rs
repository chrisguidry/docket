//! One module for each scenario, named after it with underscores, each with
//! `produce` and `worker`.

mod admission_failure;
mod backoff;
mod cancel_before_start;
mod chaos;
mod concurrency_limit;
mod graceful_drain;
mod operators;
mod perpetual;
mod perpetual_single_flight;
mod redelivery;
mod retry_after_replace;
mod same_key;
mod stop_after_replace;
mod task_errors;
mod telemetry;

use std::time::Duration;

use docket::{Docket, Worker};

use crate::events::Events;

pub enum Scenario {
    AdmissionFailure,
    Backoff,
    CancelBeforeStart,
    Chaos,
    ConcurrencyLimit,
    GracefulDrain,
    Operators,
    Perpetual,
    PerpetualSingleFlight,
    Redelivery,
    RetryAfterReplace,
    SameKey,
    StopAfterReplace,
    TaskErrors,
    Telemetry,
}

pub fn find(name: &str) -> Scenario {
    match name {
        "admission-failure" => Scenario::AdmissionFailure,
        "backoff" => Scenario::Backoff,
        "cancel-before-start" => Scenario::CancelBeforeStart,
        "chaos" => Scenario::Chaos,
        "concurrency-limit" => Scenario::ConcurrencyLimit,
        "graceful-drain" => Scenario::GracefulDrain,
        "operators" => Scenario::Operators,
        "perpetual" => Scenario::Perpetual,
        "perpetual-single-flight" => Scenario::PerpetualSingleFlight,
        "redelivery" => Scenario::Redelivery,
        "retry-after-replace" => Scenario::RetryAfterReplace,
        "same-key" => Scenario::SameKey,
        "stop-after-replace" => Scenario::StopAfterReplace,
        "task-errors" => Scenario::TaskErrors,
        "telemetry" => Scenario::Telemetry,
        _ => {
            eprintln!("no scenario is named {name}");
            std::process::exit(2);
        }
    }
}

/// A worker with the agent's defaults, the same as pydocket's `Worker.run`.
/// The agent builds its worker here, not from the command line's options, so
/// it reads the variable that the driver sets to turn `parent_task_spans` on.
fn base(docket: &Docket) -> Worker {
    let parented = std::env::var("DOCKET_WORKER_PARENT_TASK_SPANS").as_deref() == Ok("true");
    Worker::new(docket.clone())
        .minimum_check_interval(Duration::from_millis(100))
        .parent_task_spans(parented)
}

impl Scenario {
    pub async fn produce(&self, docket: &Docket, events: &Events) -> docket::Result<()> {
        match self {
            Self::AdmissionFailure => admission_failure::produce(docket).await,
            Self::Backoff => backoff::produce(docket).await,
            Self::CancelBeforeStart => cancel_before_start::produce(docket, events).await,
            Self::Chaos => chaos::produce(docket, events).await,
            Self::ConcurrencyLimit => concurrency_limit::produce(docket).await,
            Self::GracefulDrain => graceful_drain::produce(docket).await,
            Self::Operators => operators::produce(docket).await,
            Self::Perpetual | Self::PerpetualSingleFlight => Ok(()),
            Self::Redelivery => redelivery::produce(docket).await,
            Self::RetryAfterReplace => retry_after_replace::produce(docket).await,
            Self::SameKey => same_key::produce(docket, events).await,
            Self::StopAfterReplace => stop_after_replace::produce(docket).await,
            Self::TaskErrors => task_errors::produce(docket, events).await,
            Self::Telemetry => telemetry::produce(docket).await,
        }
    }

    pub fn worker(&self, docket: &Docket, events: &Events) -> Worker {
        let worker = base(docket);
        match self {
            Self::AdmissionFailure => admission_failure::worker(docket, events, worker),
            Self::Backoff => backoff::worker(docket, events, worker),
            Self::CancelBeforeStart => cancel_before_start::worker(docket, events, worker),
            Self::Chaos => chaos::worker(docket, events, worker),
            Self::ConcurrencyLimit => concurrency_limit::worker(docket, events, worker),
            Self::GracefulDrain => graceful_drain::worker(docket, events, worker),
            Self::Operators => operators::worker(docket, worker),
            Self::Perpetual => perpetual::worker(docket, events, worker),
            Self::PerpetualSingleFlight => perpetual_single_flight::worker(docket, events, worker),
            Self::Redelivery => redelivery::worker(docket, events, worker),
            Self::RetryAfterReplace => retry_after_replace::worker(docket, events, worker),
            Self::SameKey => same_key::worker(docket, events, worker),
            Self::StopAfterReplace => stop_after_replace::worker(docket, events, worker),
            Self::TaskErrors => task_errors::worker(docket, events, worker),
            Self::Telemetry => telemetry::worker(docket, events, worker),
        }
    }
}
