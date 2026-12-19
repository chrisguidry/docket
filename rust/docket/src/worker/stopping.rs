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

/// Runs `read` to its end, even when shutdown comes meanwhile.  Dropping a
/// read's future tells the server nothing, so the read keeps waiting there
/// until its block runs out or its connection closes, and an XADD meanwhile
/// delivers its entry to the read.  The entry lands in this worker's pending
/// list, where no other worker's read finds it, and waits for the
/// redelivery sweep.
///
/// Once shutdown comes, the read gets until its block plus the
/// `reconnection_delay` from its start.  The block is what a server that is
/// answering takes; the reconnection delay is how long the worker already
/// gives a Redis that went away before it tries again, and the margin past
/// the block is spent on the same uncertainty.  Without that bound, a
/// connection that stopped answering without closing would hold up the
/// shutdown until TCP keepalive noticed, 45 seconds by default, or for good
/// without keepalive, since data connections have no response timeout by
/// default.  `None` means the read did not answer by then, and the caller
/// should drop it with its connection.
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
            "The worker's read for new tasks did not answer within {bound:?} of its start, \
             so the worker stops without it.  A task that read delivered stays pending \
             until the redelivery sweep takes it."
        );
    }
    read
}

/// Puts deliveries that this worker took after it was told to stop back on
/// the stream, as new entries marked as redeliveries, for another worker.  A
/// shutdown stops the worker from taking new tasks, so it starts none of
/// them.  The hand-back gets the `reconnection_delay` in all, for the same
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
            "Gave up handing back tasks after {bound:?}.  Those not handed back stay \
             pending until the redelivery sweep takes them."
        );
    }
}

async fn hand_back_one(worker: &Shared, delivery: &Delivery) {
    let key = &delivery.message.key;
    let outcome = match requeue(worker, delivery).await {
        Ok(1) => return,
        // requeue.lua refuses a run that another worker started, which is
        // what the sweep usually takes over, and a delivery that a cancel or
        // a replacement made stale.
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
/// sweep that gave it to this worker reset its idle time, and otherwise it
/// would wait a whole timeout more.  A delivery that left the pending list
/// is not claimed again.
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
