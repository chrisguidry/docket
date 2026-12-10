//! Stopping a running task when someone cancels it.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use super::session::Shared;
use crate::connection::Topics;
use crate::error::Result;

/// How long the listener waits to subscribe again after Redis drops it.
const RETRY_DELAY: Duration = Duration::from_secs(1);

/// Starts the listener and waits until its subscription is confirmed, so
/// that no cancel sent after the worker starts can be missed.
pub(super) async fn start(worker: &Arc<Shared>, infrastructure: &mut JoinSet<()>) {
    let (subscribed, confirmed) = oneshot::channel();
    infrastructure.spawn(listen(Arc::clone(worker), Some(subscribed)));
    // The listener's task holds the sender until it has subscribed or failed
    // its first attempt; either way the worker can go on.
    let _ = confirmed.await;
}

async fn listen(worker: Arc<Shared>, mut subscribed: Option<oneshot::Sender<()>>) {
    let docket = &worker.docket;
    loop {
        let pubsub = docket
            .backend()
            .subscribe(Topics::Pattern(docket.keys().cancel_pattern()))
            .await;
        if let Some(subscribed) = subscribed.take() {
            let _ = subscribed.send(());
        }
        let pubsub = match pubsub {
            Ok(pubsub) => pubsub,
            Err(error) => {
                reconnect(&worker, &error.to_string()).await;
                continue;
            }
        };
        // Docket publishes the task's key, so a message that is not text
        // names no task.
        let mut keys =
            pubsub.filter_map(|message| std::future::ready(message.get_payload::<String>().ok()));
        while let Some(key) = keys.next().await {
            worker.cancel_key(&key);
            if let Err(error) = forget_waiter(docket, &key).await {
                tracing::warn!(%error, %key, "cleaning up a cancelled waiter failed");
            }
        }
        reconnect(&worker, "the subscription ended").await;
    }
}

/// Counts and logs a lost subscription, then waits before the next one.  The
/// log leaves out the arguments that Redis repeats when it does not know a
/// command, because those of HELLO are the credentials.
async fn reconnect(worker: &Shared, error: &str) {
    worker.disrupted();
    let error = error.split(", with args beginning with").next();
    let error = error.unwrap_or_default();
    tracing::warn!(%error, "Redis error in cancellation listener, reconnecting...");
    tokio::time::sleep(RETRY_DELAY).await;
}

/// Removes a cancelled task from the concurrency waiter stream it is parked
/// on, and cancels the safeguard that would have woken it.  The wake scripts
/// drop a waiter whose run is no longer parked anyway, so this only tidies
/// up.  The script does nothing unless the record is still cancelled and
/// names the entry read here, because a replace can put a new run in place
/// and park it before this cancel's publish arrives; then the safeguard is
/// the new run's and stays too.
async fn forget_waiter(docket: &crate::Docket, key: &str) -> Result<()> {
    let keys = docket.keys();
    let mut connection = docket.handle();
    let runs: std::collections::HashMap<Vec<u8>, Vec<u8>> =
        redis::AsyncCommands::hgetall(&mut connection, keys.runs(key)).await?;
    let runs = crate::execution::runs_text(runs)?;
    let (Some(stream), Some(entry)) = (runs.get("waiter_stream"), runs.get("waiter_entry_id"))
    else {
        return Ok(());
    };
    let call = crate::scripts::CancelCleanup {
        waiters_stream: stream.clone(),
        progress_key: keys.progress(key),
        runs_key: keys.runs(key),
        waiter_index: keys.waiter_index(),
        parked_total: keys.parked_total(),
        waiter_entry_id: entry.clone(),
    }
    .call();
    let cleaned: Option<i64> = call.run(&mut connection).await?;
    if cleaned == Some(0) {
        return Ok(());
    }
    docket
        .cancel(&format!("{}{key}", crate::behaviors::SAFEGUARD_PREFIX))
        .await
}
