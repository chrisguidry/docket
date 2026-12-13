//! The Redis side of one delivery: its claim, its terminal state, and the
//! reschedules that take its place.

use std::collections::HashMap;
use std::time::Duration;

use opentelemetry::KeyValue;
use redis::Value;

use super::session::Delivery;
use crate::Timestamp;
use crate::behaviors::{AdmissionBlocked, AfterCompletion};
use crate::docket::{Docket, Placement};
use crate::error::Result;
use crate::execution::{Disposition, Message, State, runs_fields};
use crate::keys::WORKER_GROUP;
use crate::scripts;
use crate::telemetry::{self, format_duration};
use crate::wire::iso;

/// How soon a blocked task tries again when its hook names no delay.
const ADMISSION_RETRY_DELAY: Duration = Duration::from_millis(100);

/// What a claim found.
pub(super) enum Claim {
    /// The task is this worker's to run, at this generation.
    Claimed(i64),
    /// Someone cancelled the task.
    Cancelled,
    /// A newer copy of the task took its key.
    Superseded,
    /// The claim succeeded, but its copy of the runs hash could not be
    /// read.  This is the failure text the run stores.
    Unreadable(String),
    /// The claim's status could not be read, for this reason, so whether the
    /// claim succeeded is unknown.
    Unknown(String),
}

/// How a log line shows a reply, cut short so that a large reply does not
/// fill the log.
fn shown(reply: &Value) -> String {
    const LIMIT: usize = 100;
    let text = format!("{reply:?}");
    match text.char_indices().nth(LIMIT) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text,
    }
}

/// One delivery, as the worker records what becomes of it.
pub(super) struct Run<'a> {
    pub docket: &'a Docket,
    pub delivery: &'a Delivery,
    pub worker: &'a str,
    /// The task's own name, for its next perpetual run, as pydocket
    /// reschedules a perpetual task by its function.
    pub name: &'a str,
    /// The task's call, as its log lines show it.
    pub call: String,
}

impl Run<'_> {
    fn message(&self) -> &Message {
        &self.delivery.message
    }

    fn key(&self) -> &str {
        &self.delivery.message.key
    }

    /// The labels of this run's metrics.
    pub fn labels(&self) -> Vec<KeyValue> {
        telemetry::run_labels(self.docket.name(), self.worker, &self.message().function)
    }

    /// The labels of a metric that says where a task was turned away.
    pub fn labels_where(&self, place: &'static str) -> Vec<KeyValue> {
        let mut labels = self.labels();
        labels.push(KeyValue::new("docket.where", place));
        labels
    }

    /// Claims the delivery.  A claim refused for a superseded or cancelled
    /// task also acknowledges its message.
    pub async fn claim(&self) -> Result<Claim> {
        let keys = self.docket.keys();
        let key = self.key();
        let started_at = iso(self.docket.now());
        let payload = serde_json::json!({
            "type": "state",
            "key": key,
            "state": "running",
            "worker": self.worker,
            "started_at": started_at,
        });
        let call = scripts::Claim {
            runs_key: keys.runs(key),
            progress_key: keys.progress(key),
            known_key: keys.known(key),
            stream_id_key: keys.stream_id(key),
            state_channel: keys.state(key),
            stream_key: keys.stream(),
            worker: self.worker.to_owned(),
            started_at,
            generation: self.message().generation,
            state_payload: payload.to_string(),
            key_json: serde_json::Value::from(key).to_string(),
            worker_group_name: WORKER_GROUP.to_owned(),
            message_id: self.delivery.id.clone(),
            token: uuid::Uuid::now_v7().to_string(),
        }
        .call();
        let mut connection = self.docket.handle();
        // The reply is the claim's status, the runs hash, and the progress
        // hash.  The status decides what happens, so it is read on its own,
        // and the runs hash matters only to a claim that succeeded.
        let reply: Value = call.run(&mut connection).await?;
        let parts = match reply {
            Value::Array(parts) => parts,
            other => return Ok(Claim::Unknown(format!("a claim of {}", shown(&other)))),
        };
        let status = parts.first().unwrap_or(&Value::Nil);
        let Ok(status) = redis::from_redis_value_ref::<String>(status) else {
            let shown = shown(status);
            return Ok(Claim::Unknown(format!("a claim whose status is {shown}")));
        };
        let runs = parts.get(1).unwrap_or(&Value::Nil);
        Ok(match status.as_str() {
            "OK" => {
                let runs = redis::from_redis_value_ref::<HashMap<Vec<u8>, Vec<u8>>>(runs)
                    .map_err(|error| error.to_string())
                    .and_then(runs_fields);
                match runs {
                    Ok(runs) => Claim::Claimed(
                        runs.get("generation")
                            .and_then(|generation| generation.parse().ok())
                            .unwrap_or(self.message().generation),
                    ),
                    Err(reason) => Claim::Unreadable(format!(
                        "could not read the runs hash of a claim: {reason}"
                    )),
                }
            }
            "CANCELLED" => Claim::Cancelled,
            _ => Claim::Superseded,
        })
    }

    /// Ends a struck delivery as cancelled without running it.
    pub async fn strike(&self) -> Result<()> {
        let keys = self.docket.keys();
        let key = self.key();
        let mut connection = self.docket.handle();
        let () = redis::pipe()
            .hdel(keys.runs(key), &["known", "stream_id"])
            .ignore()
            .del(&[keys.known(key), keys.stream_id(key)])
            .ignore()
            .query_async(&mut connection)
            .await?;
        self.terminal(State::Cancelled, self.message().generation, Vec::new())
            .await
    }

    /// Records a terminal state and acknowledges the delivery.
    pub async fn terminal(
        &self,
        state: State,
        generation: i64,
        extra_fields: Vec<(String, Vec<u8>)>,
    ) -> Result<()> {
        self.end(state, generation, extra_fields, true).await
    }

    /// Ends the delivery as `terminal` does, and publishes its state only
    /// when `publish` is set.  A run that a replace superseded publishes
    /// nothing, because the key's task has not ended.
    pub async fn end(
        &self,
        state: State,
        generation: i64,
        extra_fields: Vec<(String, Vec<u8>)>,
        publish: bool,
    ) -> Result<()> {
        let keys = self.docket.keys();
        let key = self.key();
        let completed_at = iso(self.docket.now());
        let mut payload = serde_json::json!({
            "type": "state",
            "key": key,
            "state": state.as_str(),
            "completed_at": completed_at,
        });
        for (field, value) in &extra_fields {
            if matches!(field.as_str(), "error" | "error_type") {
                payload[field] = String::from_utf8_lossy(value).into_owned().into();
            }
        }
        let call = scripts::Terminal {
            runs_key: keys.runs(key),
            state_channel: keys.state(key),
            progress_key: keys.progress(key),
            stream_key: keys.stream(),
            generation,
            state: state.as_str().to_owned(),
            completed_at,
            ttl_seconds: self.docket.ttl_seconds(),
            state_payload: if publish {
                payload.to_string()
            } else {
                String::new()
            },
            worker_group_name: WORKER_GROUP.to_owned(),
            message_id: self.delivery.id.clone(),
            extra_fields,
        }
        .call();
        let mut connection = self.docket.handle();
        call.run::<Value, _>(&mut connection).await?;
        Ok(())
    }

    /// Puts the delivery back in the docket at `when`, acknowledging it in
    /// the same script.  With a nonzero `expected_generation`, a newer
    /// generation on the key refuses the reschedule and leaves the delivery
    /// pending.
    async fn reschedule(
        &self,
        when: Timestamp,
        attempt: u32,
        generation: i64,
        expected_generation: i64,
    ) -> Result<Disposition> {
        let mut message = self.message().clone();
        message.when = when;
        message.attempt = attempt;
        message.generation = generation;
        self.docket
            .place(Placement {
                message,
                replace: true,
                reschedule_message_id: self.delivery.id.clone(),
                expected_generation,
                propagate_trace: true,
            })
            .await
    }

    /// Schedules the next attempt of a failed run, unless a replace took the
    /// key while it ran.
    pub async fn retry(
        &self,
        when: Timestamp,
        generation: i64,
        duration: f64,
        error: &str,
    ) -> Result<()> {
        // The retry carries this run's generation, so a replace made while
        // it ran keeps its own time and arguments.
        let disposition = self
            .reschedule(when, self.message().attempt + 1, generation, generation)
            .await?;
        let metrics = &self.docket.telemetry().metrics;
        let took = format_duration(duration);
        tracing::error!(error, "↩ [{took}] {}", self.call);
        if disposition == Disposition::Superseded {
            metrics.tasks_superseded.add(1, &self.labels_where("retry"));
            tracing::info!("↬ [{took}] {} (superseded)", self.call);
            return self
                .end(
                    State::Failed,
                    generation,
                    vec![("error".into(), error.as_bytes().to_vec())],
                    false,
                )
                .await;
        }
        metrics.tasks_retried.add(1, &self.labels());
        tracing::info!("↫ [{took}] {}", self.call);
        Ok(())
    }

    /// Acts on a blocked admission: the hook already parked the task, or it
    /// goes back in the docket, or it is dropped.
    pub async fn blocked(&self, blocked: &AdmissionBlocked, generation: i64) -> Result<()> {
        if blocked.handled {
            return Ok(());
        }
        if !blocked.reschedule {
            tracing::debug!(
                "⏭ Task {} blocked by admission control, dropping",
                self.key()
            );
            return self
                .terminal(State::Cancelled, generation, Vec::new())
                .await;
        }
        tracing::debug!(
            "⏳ Task {} blocked by admission control, rescheduling",
            self.key()
        );
        let delay = blocked
            .retry_delay
            .filter(|delay| !delay.is_zero())
            .unwrap_or(ADMISSION_RETRY_DELAY);
        let when = self.docket.now().saturating_add(delay);
        self.reschedule(when, self.message().attempt, generation, 0)
            .await
            .map(drop)
    }

    /// Ends a completed task, after acting on its completion hook's decision.
    pub async fn succeed(
        &self,
        after: Option<&AfterCompletion>,
        output: serde_json::Value,
        generation: i64,
        duration: f64,
    ) -> Result<()> {
        let ending = match after {
            Some(after) => self.after_completion(after, generation, duration).await?,
            None => Ending::Normal,
        };
        if ending != Ending::Normal {
            let publish = ending == Ending::Handled;
            return self
                .end(State::Completed, generation, Vec::new(), publish)
                .await;
        }
        self.store(output, generation).await?;
        self.terminal(State::Completed, generation, self.result_field())
            .await?;
        tracing::info!("↩ [{}] {}", format_duration(duration), self.call);
        Ok(())
    }

    fn result_field(&self) -> Vec<(String, Vec<u8>)> {
        vec![("result_key".to_owned(), self.key().as_bytes().to_vec())]
    }

    /// Acts on a completion hook's decision, and returns what it leaves for
    /// the task's own ending.
    pub async fn after_completion(
        &self,
        after: &AfterCompletion,
        generation: i64,
        duration: f64,
    ) -> Result<Ending> {
        match after {
            AfterCompletion::Finish => Ok(Ending::Normal),
            AfterCompletion::Cancel => {
                // Cancel under this run's generation, so a replace made
                // while it ran survives the stop.
                if self.docket.cancel_quietly(self.key(), generation).await? {
                    return Ok(Ending::Normal);
                }
                self.superseded(duration);
                Ok(Ending::Superseded)
            }
            AfterCompletion::Reschedule { when, args } => {
                let mut message = self.message().clone();
                message.function = self.name.to_owned();
                message.when = *when;
                message.attempt = 1;
                if let Some(args) = args {
                    message.args = args.to_string();
                }
                // A perpetual task's next run is a replace, which checks
                // strikes and counts like any other.
                let disposition = self
                    .docket
                    .schedule(Placement {
                        message,
                        replace: true,
                        reschedule_message_id: String::new(),
                        expected_generation: generation,
                        propagate_trace: false,
                    })
                    .await?;
                if disposition == Disposition::Superseded {
                    self.superseded(duration);
                    return Ok(Ending::Superseded);
                }
                let metrics = &self.docket.telemetry().metrics;
                metrics.tasks_perpetuated.add(1, &self.labels());
                let took = format_duration(duration);
                tracing::info!("↫ [{took}] {}", self.call);
                Ok(Ending::Handled)
            }
        }
    }

    /// Records a completion hook's reschedule or cancel that a newer
    /// generation on the key refused.
    fn superseded(&self, duration: f64) {
        let metrics = &self.docket.telemetry().metrics;
        metrics
            .tasks_superseded
            .add(1, &self.labels_where("on_complete"));
        let took = format_duration(duration);
        tracing::info!("↬ [{took}] {} (superseded)", self.call);
    }

    /// Stores a completed task's output, or removes an earlier run's output
    /// when there is none to keep.  The script writes only while this run's
    /// generation is current, so a replaced run that finishes after its
    /// replacement cannot overwrite the replacement's output.
    async fn store(&self, output: serde_json::Value, generation: i64) -> Result<()> {
        let ttl = self.docket.ttl_seconds();
        let stored = if ttl == 0 || output.is_null() {
            String::new()
        } else {
            serde_json::json!({ "ok": output }).to_string()
        };
        let keys = self.docket.keys();
        let () = STORE_RESULT
            .key(keys.runs(self.key()))
            .key(keys.result(self.key()))
            .arg(generation)
            .arg(stored)
            .arg(ttl)
            .invoke_async(&mut self.docket.handle())
            .await?;
        Ok(())
    }
}

/// What a completion hook's decision leaves for a run's own ending.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Ending {
    /// The run ends as it would without the hook, and stores its output.
    Normal,
    /// The hook stopped or rescheduled the task, so the run stores nothing.
    Handled,
    /// A replace took the key while the run ran, so the run stores and
    /// publishes nothing: the key's task has not ended.
    Superseded,
}

/// docket-rs's own result layout, so this script is not one of the shared
/// ones in protocol/.
static STORE_RESULT: std::sync::LazyLock<redis::Script> =
    std::sync::LazyLock::new(|| redis::Script::new(include_str!("store_result.lua")));
