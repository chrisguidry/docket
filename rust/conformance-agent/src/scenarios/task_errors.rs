//! The worker retries a task that has no retry of its own.

use docket::{Docket, Error, Retry, Task, Worker};
use serde::{Deserialize, Serialize};

use crate::events::{Event, Events};

#[derive(Serialize, Deserialize, Task)]
#[task(name = "print_job")]
struct PrintJob;

#[derive(Debug)]
struct Offline;

impl std::fmt::Display for Offline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("printer offline")
    }
}

impl std::error::Error for Offline {}

pub async fn produce(docket: &Docket, events: &Events) -> docket::Result<()> {
    let run = docket.add(PrintJob).key("order").await?;
    let Err(Error::TaskFailed {
        error_type: Some(name),
        message,
        ..
    }) = run.result().await
    else {
        return Err(Error::Invalid(
            "expected print_job to fail with a typed error".into(),
        ));
    };
    let name = name.rsplit("::").next().unwrap_or_default();
    events
        .record(Event {
            event: &format!("{name}: {message}"),
            task: PrintJob::NAME,
            key: run.key(),
            attempt: 0,
            worker: "",
        })
        .await
}

pub fn worker(docket: &Docket, events: &Events, worker: Worker) -> Worker {
    let events = events.clone();
    docket.register(move |ctx, _: PrintJob| {
        let events = events.clone();
        async move {
            events
                .ran(&ctx, "attempt")
                .await
                .expect("can record the attempt");
            Err(Offline)
        }
    });
    worker.with(Retry::attempts(2))
}
