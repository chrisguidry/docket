//! Looking at what is in a docket, and emptying it.

use std::collections::HashMap;

use opentelemetry::context::FutureExt as _;
use redis::streams::{StreamPendingCountReply, StreamRangeReply};
use redis::{AsyncCommands, RedisResult};

use super::Docket;
use crate::Timestamp;
use crate::error::Result;
use crate::execution::{Execution, Message, Status, runs_text};
use crate::keys::WORKER_GROUP;
use crate::scripts;
use crate::telemetry;
use crate::wire::{iso, parse_iso, seconds};

#[cfg(test)]
mod tests;

/// How many stream entries a snapshot reads.
const SNAPSHOT_LIMIT: usize = 1000;

/// How many queue entries and stream messages one `clear.lua` call removes,
/// so that no one call blocks Redis for long.
const CLEAR_BATCH: i64 = 1000;

/// What a docket holds at one moment.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Snapshot {
    /// When the snapshot was taken.
    pub taken: Timestamp,
    /// Every task in the docket, running or not.
    pub total_tasks: usize,
    /// Tasks that no worker has started.
    pub future: Vec<TaskSummary>,
    /// Tasks that a worker has started.
    pub running: Vec<TaskSummary>,
    /// The workers that have reported recently.
    pub workers: Vec<WorkerSummary>,
}

/// One task in a [`Snapshot`].
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct TaskSummary {
    /// The task's key.
    pub key: String,
    /// The task's name.
    pub function: String,
    /// When it is or was due.
    pub when: Timestamp,
    /// Its attempt number.
    pub attempt: u32,
    /// Its arguments.
    pub args: serde_json::Value,
    /// The worker running it.
    pub worker: Option<String>,
    /// When the worker running it started it.
    pub started: Option<Timestamp>,
}

impl TaskSummary {
    fn new(message: Message, worker: Option<String>) -> Self {
        Self {
            args: serde_json::from_str(&message.args).unwrap_or(serde_json::Value::Null),
            key: message.key,
            function: message.function,
            when: message.when,
            attempt: message.attempt,
            worker,
            started: None,
        }
    }
}

/// A worker that reported recently.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct WorkerSummary {
    /// The worker's name.
    pub name: String,
    /// When it last reported.
    pub last_seen: Timestamp,
    /// The tasks it can run.
    pub tasks: Vec<String>,
}

impl Docket {
    /// What the docket holds now.
    pub async fn snapshot(&self) -> Result<Snapshot> {
        let keys = self.keys();
        let taken = self.now();
        let mut connection = self.handle();
        self.ensure_group(&mut connection).await?;

        let (stream_length, queue_length, pending, entries, queued): (
            usize,
            usize,
            StreamPendingCountReply,
            StreamRangeReply,
            Vec<String>,
        ) = self
            .read(
                redis::pipe()
                    .xlen(keys.stream())
                    .zcard(keys.queue())
                    .xpending_count(keys.stream(), WORKER_GROUP, "-", "+", SNAPSHOT_LIMIT)
                    .xrange_count(keys.stream(), "-", "+", SNAPSHOT_LIMIT)
                    .zrange(keys.queue(), 0, -1),
            )
            .await?;

        let running_by_id: HashMap<String, String> = pending
            .ids
            .into_iter()
            .map(|entry| (entry.id, entry.consumer))
            .collect();

        let mut future = Vec::new();
        let mut running = Vec::new();
        for entry in entries.ids {
            let Ok(message) = Message::from_entry(&entry) else {
                continue;
            };
            match running_by_id.get(&entry.id) {
                Some(worker) => running.push(TaskSummary::new(message, Some(worker.clone()))),
                None => future.push(TaskSummary::new(message, None)),
            }
        }
        for key in queued {
            let parked: HashMap<String, Vec<u8>> = connection.hgetall(keys.parked(&key)).await?;
            if let Ok(message) = Message::from_fields(&parked) {
                future.push(TaskSummary::new(message, None));
            }
        }
        future.sort_by_key(|task| task.when);

        if !running.is_empty() {
            let mut started = redis::pipe();
            for task in &running {
                started.hget(keys.runs(&task.key), "started_at");
            }
            let started: Vec<Option<String>> = self.read(&started).await?;
            for (task, started) in running.iter_mut().zip(started) {
                task.started = started.as_deref().and_then(parse_iso);
            }
        }

        Ok(Snapshot {
            taken,
            total_tasks: stream_length + queue_length,
            future,
            running,
            workers: self.workers().await?,
        })
    }

    /// The replies to `pipeline`, a pipeline of reads, as `T`.
    async fn read<T: redis::FromRedisValue>(&self, pipeline: &redis::Pipeline) -> Result<T> {
        self.replies(pipeline).await.and_then(|replies| {
            let replies = redis::from_redis_value(redis::Value::Array(replies));
            replies
                .map_err(redis::RedisError::from)
                .map_err(crate::Error::from)
        })
    }

    /// The replies to `pipeline`, a pipeline of reads.  A cluster client sends
    /// a pipeline to one node, and while the docket's slot moves, the keys in
    /// it can be on two nodes: the old one answers for the keys it still has,
    /// and redirects the rest.  Then each read goes again on its own, which
    /// the cluster client follows to the node that has its key.
    async fn replies(&self, pipeline: &redis::Pipeline) -> Result<Vec<redis::Value>> {
        let moving = |error: &redis::RedisError| {
            matches!(
                error.retry_method(),
                redis::RetryMethod::AskRedirect | redis::RetryMethod::MovedRedirect
            )
        };
        match pipeline.query_async(&mut self.handle()).await {
            Err(error) if moving(&error) => self.read_individually(pipeline).await,
            replies => replies.map_err(crate::Error::from),
        }
    }

    async fn read_individually(&self, pipeline: &redis::Pipeline) -> Result<Vec<redis::Value>> {
        // redis-rs sends ASKING separately from the redirected command.
        // Only the next command on that connection can read the moved key,
        // so neither another read nor another caller may get in between.
        let mut connection = self.backend().connect().await?;
        let mut replies = Vec::with_capacity(pipeline.len());
        for command in pipeline.cmd_iter() {
            replies.push(command.query_async(&mut connection).await?);
        }
        Ok(replies)
    }

    /// The run of the task with this key, or `None` when the docket knows
    /// nothing of it, for example after its state expired.  A run whose
    /// record cannot be read returns
    /// [`Error::Undecodable`](crate::Error::Undecodable).
    pub async fn execution(&self, key: &str) -> Result<Option<Execution>> {
        let mut connection = self.handle();
        let runs: HashMap<Vec<u8>, Vec<u8>> = connection.hgetall(self.keys().runs(key)).await?;
        let runs = runs_text(runs)?;
        let Some(function) = runs.get("function") else {
            return Ok(None);
        };
        let status = Status::from_hash(&runs);
        let when = status
            .and_then(|status| status.when)
            .unwrap_or_else(|| self.now());
        Ok(Some(Execution::found(
            self.clone(),
            key.to_owned(),
            function.clone(),
            when,
            runs,
        )))
    }

    /// The workers that have reported recently.
    pub async fn workers(&self) -> Result<Vec<WorkerSummary>> {
        self.list_workers(self.keys().workers()).await
    }

    /// The workers that have reported recently and can run the task `name`.
    pub async fn task_workers(&self, name: &str) -> Result<Vec<WorkerSummary>> {
        self.list_workers(self.keys().task_workers(name)).await
    }

    async fn list_workers(&self, key: String) -> Result<Vec<WorkerSummary>> {
        let mut connection = self.handle();
        let oldest = seconds(self.now()) - self.heartbeat_window().as_secs_f64();
        let _: () = connection.zrembyscore(&key, 0, oldest).await?;
        let seen: Vec<(String, f64)> = connection.zrange_withscores(&key, 0, -1).await?;
        let mut workers = Vec::new();
        for (name, last_seen) in seen {
            let mut tasks: Vec<String> =
                connection.smembers(self.keys().worker_tasks(&name)).await?;
            tasks.sort();
            #[expect(
                clippy::cast_possible_truncation,
                reason = "microseconds since the epoch fit in i64"
            )]
            let last_seen = Timestamp::from_unix_micros((last_seen * 1_000_000.0) as i64)
                .unwrap_or(Timestamp::UNIX_EPOCH);
            workers.push(WorkerSummary {
                name,
                last_seen,
                tasks,
            });
        }
        Ok(workers)
    }

    /// How long a worker stays listed after its last heartbeat.
    pub(crate) fn heartbeat_window(&self) -> std::time::Duration {
        self.settings().heartbeat_interval * self.settings().missed_heartbeats
    }

    /// Removes every task that no worker has started, and returns how many
    /// tasks the docket held.  Each removed task is cancelled, as
    /// [`Docket::cancel`] cancels one: its key is free for a new task at
    /// once, and a caller waiting on its result gets
    /// [`Error::TaskCancelled`](crate::Error::TaskCancelled).  Running tasks
    /// finish, and tasks that wait for a [`ConcurrencyLimit`] slot stay, since
    /// they are in neither the stream nor the queue.
    ///
    /// It clears the docket in batches, so other clients can use Redis
    /// between them.  A worker can start a task between two batches, and
    /// that task then runs.  A task added during a clear may or may not be
    /// cleared.
    ///
    /// [`ConcurrencyLimit`]: crate::ConcurrencyLimit
    pub async fn clear(&self) -> Result<usize> {
        let span = self
            .telemetry()
            .producer_span("docket.clear", self.labels());
        let cleared = self.clear_tasks().with_context(span.clone()).await;
        telemetry::end(&span, cleared.as_ref().map(|_| Vec::new()));
        cleared
    }

    async fn clear_tasks(&self) -> Result<usize> {
        let keys = self.keys();
        let mut connection = self.handle();
        let mut total: usize = 0;
        loop {
            let call = scripts::Clear {
                stream_key: keys.stream(),
                queue_key: keys.queue(),
                docket_prefix: keys.prefix().to_owned(),
                completed_at: iso(self.now()),
                ttl_seconds: self.ttl_seconds(),
                batch: CLEAR_BATCH,
            }
            .call();
            let cleared: i64 = call.run(&mut connection).await?;
            total += usize::try_from(cleared).unwrap_or_default();
            // A call that clears less than one batch emptied the stream and
            // the queue, so the clear ends there even while new tasks keep
            // arriving.
            if cleared < CLEAR_BATCH {
                return Ok(total);
            }
        }
    }

    /// Creates the workers' consumer group if it does not exist yet.
    pub(crate) async fn ensure_group(
        &self,
        connection: &mut impl redis::aio::ConnectionLike,
    ) -> Result<()> {
        let created: RedisResult<()> = redis::cmd("XGROUP")
            .arg("CREATE")
            .arg(self.keys().stream())
            .arg(WORKER_GROUP)
            .arg("0-0")
            .arg("MKSTREAM")
            .query_async(connection)
            .await;
        match created {
            Err(error) if error.code() != Some("BUSYGROUP") => Err(error.into()),
            _ => Ok(()),
        }
    }
}
