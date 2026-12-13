//! One scheduled run of a task, as a producer sees it.

mod events;
mod message;
mod progress;
mod record;
#[cfg(test)]
mod tests;

use std::collections::HashMap;
use std::future::{Future, poll_fn};
use std::marker::PhantomData;
use std::pin::pin;

use futures::StreamExt;
use futures::future::maybe_done;
use redis::{AsyncCommands, Value};
use serde::de::DeserializeOwned;

use crate::Timestamp;
use crate::connection::Unneeded;
use crate::docket::Docket;
use crate::error::{Error, Result};
use crate::wire::parse_iso;

pub use events::{Event, Events, ProgressEvent, StateEvent};
pub(crate) use message::Message;
pub use progress::{Progress, ProgressSnapshot};
pub(crate) use record::{runs_fields, runs_text};

/// What happened when a task was added.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Disposition {
    /// The task is in the docket.
    Scheduled,
    /// A task with the same key is already scheduled or running, so nothing
    /// changed.
    AlreadyScheduled,
    /// A strike blocks the task, so it was not added.
    Struck,
    /// A newer copy of the task took its key first.
    Superseded,
    /// Redis refused the add, in a batch where other adds went through.
    Failed(String),
}

impl Disposition {
    pub(crate) fn from_reply(reply: &str) -> Self {
        match reply {
            "EXISTS" => Self::AlreadyScheduled,
            "SUPERSEDED" => Self::Superseded,
            _ => Self::Scheduled,
        }
    }

    /// The disposition as pydocket names it on a span.
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::AlreadyScheduled => "already_scheduled",
            Self::Struck => "struck",
            Self::Superseded => "superseded",
            Self::Failed(_) => "failed",
        }
    }

    pub(crate) fn from_value(value: &Value) -> Self {
        match value {
            Value::SimpleString(reply) => Self::from_reply(reply),
            Value::BulkString(reply) => Self::from_reply(&String::from_utf8_lossy(reply)),
            _ => Self::Scheduled,
        }
    }
}

/// Where a task is in its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum State {
    /// Waiting for its time.
    Scheduled,
    /// Due, and waiting for a worker.
    Queued,
    /// A worker is running it.
    Running,
    /// It finished.
    Completed,
    /// It failed, and will not be retried.
    Failed,
    /// It was cancelled.
    Cancelled,
}

impl State {
    pub(crate) fn parse(text: &str) -> Option<Self> {
        Some(match text {
            "scheduled" => Self::Scheduled,
            "queued" => Self::Queued,
            "running" => Self::Running,
            "completed" => Self::Completed,
            "failed" => Self::Failed,
            "cancelled" => Self::Cancelled,
            _ => return None,
        })
    }

    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Scheduled => "scheduled",
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Whether the task is done for good.
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Failed | Self::Cancelled)
    }
}

/// What the docket knows about a run right now.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct Status {
    /// Where the task is in its life.
    pub state: State,
    /// When the task is or was due.
    pub when: Option<Timestamp>,
    /// The worker that ran or runs it.
    pub worker: Option<String>,
    /// When a worker started it.
    pub started_at: Option<Timestamp>,
    /// When it ended.
    pub completed_at: Option<Timestamp>,
    /// Why it failed.
    pub error: Option<String>,
    /// The failed task's error type, if the worker supplied one.
    pub error_type: Option<String>,
}

impl Status {
    pub(crate) fn from_hash(hash: &HashMap<String, String>) -> Option<Self> {
        let time = |field: &str| hash.get(field).and_then(|text| parse_iso(text));
        Some(Self {
            state: State::parse(hash.get("state")?)?,
            when: hash
                .get("when")
                .and_then(|text| text.parse::<f64>().ok())
                .and_then(seconds_to_time),
            worker: hash.get("worker").cloned(),
            started_at: time("started_at"),
            completed_at: time("completed_at"),
            error: hash.get("error").cloned(),
            error_type: hash.get("error_type").cloned(),
        })
    }
}

fn seconds_to_time(seconds: f64) -> Option<Timestamp> {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "microseconds since the epoch fit in i64"
    )]
    Timestamp::from_unix_micros((seconds * 1_000_000.0).round() as i64)
}

/// One scheduled run of a task.  `O` is the type of the task's output.
pub struct Execution<O = serde_json::Value> {
    docket: Docket,
    key: String,
    function: String,
    when: Timestamp,
    args: String,
    attempt: u32,
    generation: i64,
    result_key: Option<String>,
    disposition: Disposition,
    output: PhantomData<fn() -> O>,
}

impl<O> Execution<O> {
    pub(crate) fn new(docket: Docket, message: &Message, disposition: Disposition) -> Self {
        Self {
            docket,
            key: message.key.clone(),
            function: message.function.clone(),
            when: message.when,
            args: message.args.clone(),
            attempt: message.attempt,
            generation: message.generation,
            result_key: None,
            disposition,
            output: PhantomData,
        }
    }

    /// An execution read back from the docket, which was added earlier.
    pub(crate) fn found(
        docket: Docket,
        key: String,
        function: String,
        when: Timestamp,
        mut hash: HashMap<String, String>,
    ) -> Self {
        Self {
            docket,
            key,
            function,
            when,
            args: hash.remove("args").unwrap_or_default(),
            attempt: hash
                .get("attempt")
                .and_then(|s| s.parse().ok())
                .unwrap_or(1),
            generation: hash
                .get("generation")
                .and_then(|s| s.parse().ok())
                .unwrap_or(0),
            result_key: hash.remove("result_key"),
            disposition: Disposition::Scheduled,
            output: PhantomData,
        }
    }

    /// The task's key.
    #[must_use]
    pub fn key(&self) -> &str {
        &self.key
    }

    /// The task's name.
    #[must_use]
    pub fn function(&self) -> &str {
        &self.function
    }

    /// When the task was asked to run.
    #[must_use]
    pub fn when(&self) -> Timestamp {
        self.when
    }

    /// The arguments as scheduled. Non-JSON arguments appear as null.
    #[must_use]
    pub fn args(&self) -> serde_json::Value {
        serde_json::from_str(&self.args).unwrap_or(serde_json::Value::Null)
    }

    /// The attempt number, from 1.
    #[must_use]
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// The generation at lookup. An add receipt or legacy message has zero.
    #[must_use]
    pub fn generation(&self) -> i64 {
        self.generation
    }

    /// The result key recorded at lookup, if a worker has stored a result.
    #[must_use]
    pub fn result_key(&self) -> Option<&str> {
        self.result_key.as_deref()
    }

    /// Whether a later schedule took the key since lookup. A receipt from
    /// adding a task has no known generation and always returns false.
    pub async fn is_superseded(&self) -> Result<bool> {
        is_superseded(&self.docket, &self.key, self.generation).await
    }

    /// What happened when the task was added.
    #[must_use]
    pub fn disposition(&self) -> &Disposition {
        &self.disposition
    }

    /// The run's current status, or `None` when the docket knows nothing of
    /// it, for example after its state expired.  A run whose record cannot
    /// be read returns [`Error::Undecodable`].
    pub async fn status(&self) -> Result<Option<Status>> {
        status(&self.docket, &self.key).await
    }

    /// The run's progress.
    pub async fn progress(&self) -> Result<ProgressSnapshot> {
        let mut connection = self.docket.handle();
        progress::read(&mut connection, &self.docket, &self.key).await
    }

    /// Follows the run's state and progress events as they happen.  The
    /// stream starts with the current state and progress, and it can repeat
    /// an event.  A run whose record cannot be read returns
    /// [`Error::Undecodable`].
    ///
    /// On a cluster, the stream moves to the slot's new primary when a check
    /// at each heartbeat interval finds one.  It then repeats the current
    /// state and progress, and can skip a change in between.
    pub async fn subscribe(&self) -> Result<Events> {
        events::subscribe(&self.docket, &self.key, &Unneeded::default()).await
    }
}

impl<O: DeserializeOwned> Execution<O> {
    /// Waits for the task to end, and returns its output.  A failed task
    /// returns [`Error::TaskFailed`], a cancelled one
    /// [`Error::TaskCancelled`], and one whose record cannot be read
    /// [`Error::Undecodable`].  Bound the wait with `tokio::time::timeout`.
    ///
    /// A task that has already ended returns after one round trip, without
    /// waiting for a subscription, so it returns its outcome even while
    /// subscriptions fail.  Otherwise this waits on the run's events, as
    /// [`Execution::subscribe`] does. A caller waiting on a running task
    /// that another caller replaces waits for the replacement.
    pub async fn result(&self) -> Result<O> {
        output(&self.docket, &self.key)
            .await
            .and_then(|output| serde_json::from_value(output).map_err(Error::from))
    }
}

// The work of an execution lives in functions of the docket and key, so it
// compiles once rather than once for each output type.

pub(crate) async fn is_superseded(docket: &Docket, key: &str, generation: i64) -> Result<bool> {
    if generation == 0 {
        return Ok(false);
    }
    let current: Option<i64> = docket
        .handle()
        .hget(docket.keys().runs(key), "generation")
        .await?;
    Ok(current.is_some_and(|current| current > generation))
}

async fn status(docket: &Docket, key: &str) -> Result<Option<Status>> {
    let runs: HashMap<Vec<u8>, Vec<u8>> = docket.handle().hgetall(docket.keys().runs(key)).await?;
    Ok(Status::from_hash(&runs_text(runs)?))
}

/// Waits for the run of `key` to end, and returns its output.
async fn output(docket: &Docket, key: &str) -> Result<serde_json::Value> {
    // Boxed, so that a result that waits holds none of the first round trip.
    let mut events = match Box::pin(first(docket, key)).await {
        First::Ended(status, stored) => {
            return outcome(
                docket,
                key,
                status.state,
                status.error,
                status.error_type,
                Some(stored),
            )
            .await;
        }
        First::Opened(opened) => opened?,
    };
    // The events alone decide from here: the terminal event carries the
    // state and its error.  When Redis drops the subscription, the stream
    // ends, and a new subscription reads the state afresh, so no change
    // falls between them.
    loop {
        while let Some(event) = events.next().await {
            if let Event::State(event) = event?
                && event.state.is_terminal()
            {
                return outcome(
                    docket,
                    key,
                    event.state,
                    event.error,
                    event.error_type,
                    None,
                )
                .await;
            }
        }
        events = events::subscribe(docket, key, &Unneeded::default()).await?;
    }
}

/// What the first round trip of a wait found.
enum First {
    /// The run had ended, with this status and this reply to the read of its
    /// stored result.
    Ended(Status, Value),
    /// The run had not ended, and its subscription opened, or failed to.
    Opened(Result<Events>),
}

/// Reads the state and output of the run of `key` while its subscription
/// opens.
async fn first(docket: &Docket, key: &str) -> First {
    // A subscription's first event is the state as it is when the
    // subscription opens, so a run that has already ended needs none: one
    // round trip reads its state and the output it stored before it ended.
    // The subscription opens at the same time, so a run that has not ended
    // waits no longer than it would without the read, and one that has ended
    // drops the subscription, whether it opened, failed, or is still opening.
    let unneeded = Unneeded::default();
    let mut opening = pin!(maybe_done(events::subscribe(docket, key, &unneeded)));
    let mut reading = pin!(ended(docket, key));
    let ended = poll_fn(|cx| {
        let ended = reading.as_mut().poll(cx);
        if ended.is_pending() {
            // Done, the open keeps what it returned for later.
            let _ = opening.as_mut().poll(cx);
        }
        ended
    })
    .await;
    if let Some((status, stored)) = ended {
        unneeded.set();
        return First::Ended(status, stored);
    }
    opening.as_mut().await;
    let opened = opening.as_mut().take_output();
    First::Opened(opened.expect("the open has finished"))
}

/// The status of the run of `key`, and the reply to a read of its stored
/// result, when the run has ended.  The reply can be an error, which matters
/// only to a completed run.  A read that fails, or a state or progress record
/// that can't be read, decides nothing, so that the subscription's own read
/// reports it.
async fn ended(docket: &Docket, key: &str) -> Option<(Status, Value)> {
    let keys = docket.keys();
    let (runs, progress, stored): (Value, Value, Value) = redis::pipe()
        .hgetall(keys.runs(key))
        .hgetall(keys.progress(key))
        .get(keys.result(key))
        .ignore_errors()
        .query_async(&mut docket.handle())
        .await
        .ok()?;
    // The subscription's read fails on a progress record it can't decode.
    redis::from_redis_value::<HashMap<String, String>>(progress).ok()?;
    let runs = redis::from_redis_value::<HashMap<Vec<u8>, Vec<u8>>>(runs).ok();
    let text = runs.and_then(|runs| runs_text(runs).ok());
    let status = text.and_then(|text| Status::from_hash(&text))?;
    status.state.is_terminal().then_some((status, stored))
}

/// The output of a run that ended in `state`, from its `stored` result, or
/// from a read when the caller has none.
async fn outcome(
    docket: &Docket,
    key: &str,
    state: State,
    error: Option<String>,
    error_type: Option<String>,
    stored: Option<Value>,
) -> Result<serde_json::Value> {
    match state {
        State::Cancelled => Err(Error::TaskCancelled {
            key: key.to_owned(),
        }),
        State::Failed => Err(Error::TaskFailed {
            key: key.to_owned(),
            error_type,
            message: error.unwrap_or_else(|| "the task failed".to_owned()),
        }),
        _ => {
            let stored: Option<String> = match stored {
                Some(stored) => stored.extract_error().and_then(|stored| {
                    redis::from_redis_value(stored).map_err(redis::RedisError::from)
                })?,
                None => docket.handle().get(docket.keys().result(key)).await?,
            };
            match stored {
                Some(stored) => Ok(serde_json::from_str::<StoredResult>(&stored)?.ok),
                None => Ok(serde_json::Value::Null),
            }
        }
    }
}

/// What a worker stores for a task that completed.
#[derive(serde::Deserialize)]
struct StoredResult {
    ok: serde_json::Value,
}

impl<O> std::fmt::Debug for Execution<O> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Execution")
            .field("key", &self.key)
            .field("function", &self.function)
            .field("when", &self.when)
            .field("disposition", &self.disposition)
            .finish_non_exhaustive()
    }
}
