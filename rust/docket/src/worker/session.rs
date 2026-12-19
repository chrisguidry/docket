//! A worker's run: sessions of the poll loop, with a reconnect after Redis
//! goes away.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use redis::streams::{StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, RedisResult, Value};
use tokio::sync::watch;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use super::sweep::Sweep;
use super::{Settings, Until, cancellation, execute, heartbeat, perpetuals, sweep};
use crate::clock::Moved;
use crate::connection::Connection;
use crate::docket::{Docket, Limited};
use crate::error::{Error, Result};
use crate::execution::Message;
use crate::keys::WORKER_GROUP;

/// What every part of a running worker shares.
pub(crate) struct Shared {
    pub docket: Docket,
    pub settings: Settings,
    /// The `run_at_most` limits this worker counts its runs against.
    pub limited: Limited,
    active: Mutex<HashMap<String, Active>>,
    /// The last reply to the `CLUSTER SLOTS` in this worker's heartbeats, for
    /// the cancellation listener.  Only a cluster gets any.
    pub slots: watch::Sender<Value>,
}

/// A task this worker is running.
#[derive(Clone)]
pub(crate) struct Active {
    pub key: String,
    /// Stops the handler.
    pub cancel: CancellationToken,
    /// Set when the stop came from [`Docket::cancel`], not from shutdown.
    pub cancelled_by_docket: Arc<AtomicBool>,
}

impl Shared {
    pub fn new(docket: Docket, settings: Settings, limited: Limited) -> Self {
        Self {
            docket,
            settings,
            limited,
            active: Mutex::new(HashMap::new()),
            slots: watch::Sender::new(Value::Nil),
        }
    }

    pub fn start(&self, message_id: &str, key: &str) -> Active {
        let active = Active {
            key: key.to_owned(),
            cancel: CancellationToken::new(),
            cancelled_by_docket: Arc::new(AtomicBool::new(false)),
        };
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(message_id.to_owned(), active.clone());
        active
    }

    pub fn finish(&self, message_id: &str) {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(message_id);
    }

    /// The stream entries of the running tasks, for lease renewal.
    pub fn active_ids(&self) -> Vec<String> {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .keys()
            .cloned()
            .collect()
    }

    /// Stops the running copy of the task with this key, if there is one.
    pub fn cancel_key(&self, key: &str) {
        for active in self
            .active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .values()
            .filter(|active| active.key == key)
        {
            tracing::info!("Cancelling running task {key:?}");
            active.cancelled_by_docket.store(true, Ordering::SeqCst);
            active.cancel.cancel();
        }
    }

    /// Counts a time the worker went on after Redis dropped, refused, or
    /// timed out a command.
    pub fn disrupted(&self) {
        let labels = crate::telemetry::worker_labels(self.docket.name(), &self.settings.name);
        self.docket
            .telemetry()
            .metrics
            .redis_disruptions
            .add(1, &labels);
    }
}

/// One delivery from the stream.
pub(crate) struct Delivery {
    pub id: String,
    pub message: Message,
    /// The delivery came from the redelivery sweep, after another worker
    /// stopped renewing it.
    pub redelivered: bool,
}

pub(super) async fn run(worker: Arc<Shared>, until: Until) -> Result<()> {
    startup_log(&worker);
    let mut tasks = JoinSet::new();
    let mut cluster_down = false;
    loop {
        match session(&worker, &until, &mut tasks, cluster_down).await {
            Err(error) if error.is_redis_unavailable() => {
                cluster_down =
                    matches!(&error, Error::Redis(error) if error.code() == Some("CLUSTERDOWN"));
                worker.disrupted();
                tracing::warn!(
                    %error,
                    "Redis is unavailable, retrying in {:?}...",
                    worker.settings.reconnection_delay
                );
                let shutdown = shutdown_token(&until);
                tokio::select! {
                    () = tokio::time::sleep(worker.settings.reconnection_delay) => {}
                    () = shutdown.cancelled() => return Ok(()),
                }
            }
            result => return result,
        }
    }
}

/// Lists the tasks the worker runs, as pydocket's worker does when it
/// starts, with each task's fields in place of a Python signature.
fn startup_log(worker: &Shared) {
    let docket = &worker.docket;
    tracing::info!(
        "Starting worker {:?} with the following tasks:",
        worker.settings.name
    );
    for name in docket.task_names() {
        let fields = docket
            .registered(&name)
            .map(|registered| registered.fields)
            .unwrap_or_default();
        let fields: Vec<&str> = fields.iter().map(|field| field.name).collect();
        tracing::info!("* {name}({})", fields.join(", "));
    }
}

fn shutdown_token(until: &Until) -> CancellationToken {
    match until {
        Until::Shutdown(token) => token.clone(),
        Until::Finished => CancellationToken::new(),
    }
}

async fn session(
    worker: &Arc<Shared>,
    until: &Until,
    tasks: &mut JoinSet<Result<()>>,
    cluster_down: bool,
) -> Result<()> {
    let shutdown = shutdown_token(until);
    let mut infrastructure = JoinSet::new();
    let result = async {
        // Opening the reader first makes an unreachable Redis an error here,
        // which the reconnect loop handles, rather than a silent wait below.
        let mut reader = worker.docket.backend().connect_after(cluster_down).await?;
        worker.docket.ensure_group(&mut reader).await?;
        cancellation::start(worker, &mut infrastructure).await;
        // A strike written before the worker started must stop its tasks, so
        // nothing runs until the strike stream is read.  That takes as long
        // as Redis is unreachable, so a shutdown does not wait for it.
        tokio::select! {
            () = worker.docket.strikes_loaded() => {}
            () = shutdown.cancelled() => return Ok(()),
        }
        if worker.settings.schedule_automatic_tasks {
            perpetuals::seed(worker).await?;
            infrastructure.spawn(perpetuals::reseed(Arc::clone(worker)));
        }
        infrastructure.spawn(scheduler(Arc::clone(worker)));
        infrastructure.spawn(sweep::renew_leases(Arc::clone(worker)));
        infrastructure.spawn(heartbeat::beat(Arc::clone(worker)));
        poll(worker, reader, until, &shutdown, tasks).await
    }
    .await;

    // Running tasks finish before the session ends, while their leases are
    // still renewed, so that no other worker takes them over mid-run.
    let drained = drain(tasks).await;
    infrastructure.shutdown().await;
    heartbeat::remove(worker).await;
    result.and(drained)
}

async fn poll(
    worker: &Arc<Shared>,
    mut reader: Connection,
    until: &Until,
    shutdown: &CancellationToken,
    tasks: &mut JoinSet<Result<()>>,
) -> Result<()> {
    let docket = &worker.docket;
    let settings = &worker.settings;
    let mut sweep = Sweep::new(Arc::clone(worker));

    loop {
        while let Some(finished) = tasks.try_join_next() {
            collect(finished)?;
        }
        // Every shutdown leaves the loop here, after the busy-slots wait gives
        // way or the hand-back below.
        if shutdown.is_cancelled() {
            return Ok(());
        }

        let available = settings.concurrency.saturating_sub(tasks.len());
        if available == 0 {
            tokio::select! {
                Some(finished) = tasks.join_next() => collect(finished)?,
                () = shutdown.cancelled() => {}
            }
            continue;
        }
        let count = available.min(settings.message_batch);

        let mut deliveries = Vec::new();
        if sweep.due().await? {
            deliveries.extend(sweep.claim(count).await?);
        }
        if deliveries.len() < count && !shutdown.is_cancelled() {
            // Shutdown must not drop this read.  Redis goes on serving a
            // dropped read until its connection closes, and a task it served
            // would wait in this worker's pending list for the redelivery
            // timeout.
            deliveries.extend(read(worker, &mut reader, count - deliveries.len()).await?);
        }
        if shutdown.is_cancelled() {
            hand_back(worker, &deliveries).await;
            continue;
        }

        let found = !deliveries.is_empty();
        for delivery in deliveries {
            tasks.spawn(execute::run(Arc::clone(worker), delivery));
        }

        if !found
            && tasks.is_empty()
            && let Some(clock) = docket.clock().skipping_idle_time()
        {
            skip_idle_time(docket, clock).await;
        }

        if matches!(until, Until::Finished)
            && !found
            && tasks.is_empty()
            && !has_work(docket).await?
        {
            return Ok(());
        }
    }
}

async fn read(worker: &Shared, reader: &mut Connection, count: usize) -> Result<Vec<Delivery>> {
    let docket = &worker.docket;
    let block = docket
        .backend()
        .block(worker.settings.minimum_check_interval)
        .as_millis()
        .try_into()
        .unwrap_or(usize::MAX);
    let options = StreamReadOptions::default()
        .group(WORKER_GROUP, &worker.settings.name)
        .count(count)
        .block(block);
    let stream = docket.keys().stream();
    let reply: RedisResult<Option<StreamReadReply>> = reader
        .xread_options(&[stream.as_str()], &[">"], &options)
        .await;
    let entries = regrouping(docket, reply)
        .await?
        .flatten()
        .into_iter()
        .flat_map(|reply| reply.keys)
        .flat_map(|key| key.ids);
    Ok(deliveries(docket, entries, false).await)
}

/// Puts deliveries that a stopping worker will not start back on the stream,
/// as redeliveries for another worker.  One that `requeue.lua` refuses, such
/// as a run that a dead worker had started, stays pending for the sweep.
async fn hand_back(worker: &Shared, deliveries: &[Delivery]) {
    let keys = worker.docket.keys();
    for Delivery { id, message, .. } in deliveries {
        let state = serde_json::json!({
            "type": "state",
            "key": message.key,
            "state": "queued",
            "when": crate::wire::iso(message.when),
        });
        let call = crate::scripts::Requeue {
            stream_key: keys.stream(),
            runs_key: keys.runs(&message.key),
            progress_key: keys.progress(&message.key),
            state_channel: keys.state(&message.key),
            worker_group_name: WORKER_GROUP.to_owned(),
            message_id: id.clone(),
            worker: worker.settings.name.clone(),
            generation: message.generation,
            started_at: String::new(),
            state_payload: state.to_string(),
            token: String::new(),
        }
        .call();
        let _: RedisResult<i64> = call.run(&mut worker.docket.handle()).await;
    }
}

/// The reply to a consumer group command, or `None` when Redis has no
/// group, which happens after someone deletes the stream.  The group is
/// created again, so the next command finds it.
pub(super) async fn regrouping<T>(docket: &Docket, reply: RedisResult<T>) -> Result<Option<T>> {
    regroup(docket, reply.as_ref().err()).await?;
    Ok(reply.ok())
}

/// Creates the group again when `error` says Redis has none, and passes on
/// any other error.
async fn regroup(docket: &Docket, error: Option<&redis::RedisError>) -> Result<()> {
    match error {
        Some(error) if error.code() == Some("NOGROUP") => {
            docket.ensure_group(&mut docket.handle()).await
        }
        Some(error) => Err(error.clone().into()),
        None => Ok(()),
    }
}

/// Turns stream entries into deliveries.  An entry that is not a task
/// message cannot run anywhere, so it is acknowledged and dropped.
pub(super) async fn deliveries(
    docket: &Docket,
    entries: impl Iterator<Item = redis::streams::StreamId>,
    redelivered: bool,
) -> Vec<Delivery> {
    let mut deliveries = Vec::new();
    for entry in entries {
        match Message::from_entry(&entry) {
            Ok(message) => deliveries.push(Delivery {
                id: entry.id,
                message,
                redelivered: redelivered || entry.map.contains_key("redelivered"),
            }),
            Err(error) => {
                tracing::warn!(id = %entry.id, %error, "dropping a stream entry that is not a task");
                let stream = docket.keys().stream();
                let _: RedisResult<()> = redis::pipe()
                    .xack(&stream, WORKER_GROUP, &[&entry.id])
                    .xdel(&stream, &[&entry.id])
                    .query_async(&mut docket.handle())
                    .await;
            }
        }
    }
    deliveries
}

/// Moves the docket's clock to its next scheduled task, for a test that
/// skips the time when nothing is due.  The scheduler moves the task onto
/// the stream on its next pass.  A read that fails leaves the clock alone,
/// and the worker's next read reports the trouble.
async fn skip_idle_time(docket: &Docket, clock: &Moved) {
    let next: RedisResult<Vec<(String, f64)>> = docket
        .handle()
        .zrange_withscores(docket.keys().queue(), 0, 0)
        .await;
    if let Ok(next) = next
        && let Some((_, when)) = next.first()
    {
        clock.advance_to(crate::wire::from_seconds(*when));
    }
}

/// Whether the docket holds any task, now or in the future.
async fn has_work(docket: &Docket) -> Result<bool> {
    let mut connection = docket.handle();
    let (stream, queue): (usize, usize) = redis::pipe()
        .xlen(docket.keys().stream())
        .zcard(docket.keys().queue())
        .query_async(&mut connection)
        .await?;
    Ok(stream > 0 || queue > 0)
}

fn collect(finished: std::result::Result<Result<()>, tokio::task::JoinError>) -> Result<()> {
    match finished {
        Ok(result) => result,
        Err(error) => Err(Error::Invalid(format!("a task's runner stopped: {error}"))),
    }
}

async fn drain(tasks: &mut JoinSet<Result<()>>) -> Result<()> {
    if !tasks.is_empty() {
        tracing::info!(
            "Shutdown requested, finishing {} active tasks...",
            tasks.len()
        );
    }
    let mut first_error = Ok(());
    while let Some(finished) = tasks.join_next().await {
        if let Err(error) = collect(finished) {
            tracing::warn!(%error, "a task ended with an error");
            if first_error.is_ok() {
                first_error = Err(error);
            }
        }
    }
    first_error
}

/// How many queue entries one `stream_due_tasks.lua` call scans, so that no
/// one call blocks Redis for long.
const DUE_TASKS_BATCH: i64 = 1000;

/// Moves due future tasks onto the stream.
async fn scheduler(worker: Arc<Shared>) {
    loop {
        if let Err(error) = stream_due_tasks(&worker.docket).await {
            tracing::error!(%error, "Error in scheduler loop");
        }
        tokio::time::sleep(worker.settings.scheduling_resolution).await;
    }
}

/// Moves every due task onto the stream, one batch per script call.  A call
/// that scans less than one batch found every due task.
async fn stream_due_tasks(docket: &Docket) -> Result<()> {
    let keys = docket.keys();
    loop {
        let call = crate::scripts::StreamDueTasks {
            queue_key: keys.queue(),
            stream_key: keys.stream(),
            now_timestamp: crate::wire::seconds(docket.now()),
            docket_prefix: keys.prefix().to_owned(),
            batch: DUE_TASKS_BATCH,
            completed_at: crate::wire::iso(docket.now()),
            ttl_seconds: docket.ttl_seconds(),
        }
        .call();
        let (_total, _due, scanned): (i64, i64, i64) = call.run(&mut docket.handle()).await?;
        if scanned < DUE_TASKS_BATCH {
            return Ok(());
        }
    }
}
