//! What a stopping worker does with the deliveries in flight: it finishes
//! its read, within a bound, and hands back what it will not start.

use std::future::Future;

use redis::RedisResult;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::session::{Delivery, Shared, read_block};
use crate::error::Result;
use crate::keys::WORKER_GROUP;
use crate::scripts;
use crate::wire::iso;

/// Runs `read` to its end, even when shutdown comes meanwhile.
///
/// Dropping a read's future tells Redis nothing: the read keeps blocking on
/// the server until its block runs out or its connection closes, and an
/// XADD in that time delivers its entry to the read.  The entry lands in
/// this worker's pending list, where no other worker's read finds it, and a
/// worker that had walked away would leave it there until the redelivery
/// sweep.  Finishing the read lets [`hand_back`] put the entry back on the
/// stream.
///
/// Once shutdown comes, the read gets its block plus the
/// `reconnection_delay`, counted from its start, so a Redis that stops
/// answering cannot keep the worker from stopping.  `None` means the read
/// did not answer in time, and the caller should drop it with its
/// connection.
pub(super) async fn read_through_shutdown(
    worker: &Shared,
    read: impl Future<Output = Result<Vec<Delivery>>>,
    shutdown: &CancellationToken,
) -> Option<Result<Vec<Delivery>>> {
    let bound = read_block(worker) + worker.settings.reconnection_delay;
    let deadline = Instant::now() + bound;
    tokio::pin!(read);
    tokio::select! {
        read = &mut read => return Some(read),
        () = shutdown.cancelled() => {}
    }
    let read = tokio::time::timeout_at(deadline, read).await.ok();
    if read.is_none() {
        tracing::warn!(
            "Redis did not answer the worker's last read within {bound:?} of its start, \
             so the worker stops without it; any task that read took stays in this \
             worker's pending list until the redelivery sweep takes it"
        );
    }
    read
}

/// Puts deliveries that this worker took after it was told to stop back on
/// the stream, as new entries marked as redeliveries, for another worker to
/// run.  The hand-back gets the `reconnection_delay` in all, for the same
/// reason the read does; a delivery not handed back by then stays in this
/// worker's pending list for the redelivery sweep.
pub(super) async fn hand_back(worker: &Shared, deliveries: Vec<Delivery>) {
    let handing = async {
        for delivery in &deliveries {
            hand_back_one(worker, delivery).await;
        }
    };
    let bound = worker.settings.reconnection_delay;
    if tokio::time::timeout(bound, handing).await.is_err() {
        let keys: Vec<&str> = deliveries
            .iter()
            .map(|delivery| delivery.message.key.as_str())
            .collect();
        let ids: Vec<&str> = deliveries
            .iter()
            .map(|delivery| delivery.id.as_str())
            .collect();
        tracing::warn!(
            ?keys,
            ?ids,
            "Gave up handing back tasks after {bound:?} without an answer from Redis; \
             any not yet handed back stay in this worker's pending list until the \
             redelivery sweep takes them"
        );
    }
}

async fn hand_back_one(worker: &Shared, delivery: &Delivery) {
    let key = &delivery.message.key;
    let outcome = match requeue(worker, delivery).await {
        Ok(1) => return,
        // requeue.lua refuses a run that another worker started, which is
        // most of what a sweep takes over, and a delivery that a cancel or a
        // replacement made stale.
        Ok(_) => {
            tracing::warn!(
                "Task {key:?} could not go back on the stream, so the next redelivery \
                 sweep takes it"
            );
            make_sweepable(worker, delivery).await
        }
        Err(error) => Err(error),
    };
    if let Err(error) = outcome {
        tracing::warn!(
            %error,
            "Failed to hand back task {key:?}, so it stays pending until the redelivery \
             sweep takes it"
        );
    }
}

async fn requeue(worker: &Shared, delivery: &Delivery) -> RedisResult<i64> {
    let docket = &worker.docket;
    let keys = docket.keys();
    let message = &delivery.message;
    let payload = serde_json::json!({
        "type": "state",
        "key": message.key,
        "state": "queued",
        "when": iso(message.when),
    });
    scripts::Requeue {
        stream_key: keys.stream(),
        runs_key: keys.runs(&message.key),
        progress_key: keys.progress(&message.key),
        state_channel: keys.state(&message.key),
        worker_group_name: WORKER_GROUP.to_owned(),
        message_id: delivery.id.clone(),
        worker: worker.settings.name.clone(),
        generation: message.generation,
        // Only a run that a worker claimed has a start time and a claim
        // token, and requeue.lua reads them only for such a run.
        started_at: String::new(),
        state_payload: payload.to_string(),
        token: String::new(),
    }
    .call()
    .run(&mut docket.handle())
    .await
}

/// Gives a delivery still in this worker's pending list an idle time of a
/// whole redelivery timeout, so the next sweep by any worker takes it.  The
/// sweep that gave it to this worker reset its idle time, so otherwise it
/// would wait a whole timeout more.  XCLAIM leaves alone a delivery that is
/// no longer pending.
async fn make_sweepable(worker: &Shared, delivery: &Delivery) -> RedisResult<()> {
    let docket = &worker.docket;
    let idle = u64::try_from(worker.settings.redelivery_timeout.as_millis()).unwrap_or(u64::MAX);
    let _: Vec<String> = redis::cmd("XCLAIM")
        .arg(docket.keys().stream())
        .arg(WORKER_GROUP)
        .arg(&worker.settings.name)
        .arg(0)
        .arg(&delivery.id)
        .arg("IDLE")
        .arg(idle)
        .arg("JUSTID")
        .query_async(&mut docket.handle())
        .await?;
    Ok(())
}
