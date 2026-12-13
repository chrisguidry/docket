//! Stopping a running task when someone cancels it.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use futures::future::OptionFuture;
use redis::{Msg, RedisResult};
use tokio::sync::oneshot;
use tokio::task::JoinSet;

use super::session::Shared;
use crate::connection::{Subscription, Topics, with_slots};
use crate::error::Result;

/// How long the listener keeps reading its old subscription after the new one
/// is open.  The cluster bus brings a message to the old primary after the new
/// one has handled it, so a cancel published as the listener moves can reach
/// only the old subscription, and after the new one is confirmed.
const OVERLAP: Duration = Duration::from_millis(100);

/// What the listener logs when it could not move to a new primary.
const NOT_MOVED: &str = "The cancellation listener could not move to the docket's new primary";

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
    loop {
        let pubsub = subscribe(&worker, subscribed.is_some()).await;
        if let Some(subscribed) = subscribed.take() {
            let _ = subscribed.send(());
        }
        let mut pubsub = match pubsub {
            Ok(pubsub) => pubsub,
            Err(error) => {
                reconnect(&worker, &error.to_string()).await;
                continue;
            }
        };
        while let Some(next) = hear(&worker, pubsub).await {
            tracing::info!("The cancellation listener moved to the docket's new primary");
            pubsub = next;
        }
        reconnect(&worker, "the subscription ended").await;
    }
}

async fn subscribe(worker: &Shared, starting: bool) -> RedisResult<Subscription> {
    let docket = &worker.docket;
    let topics = Topics::Pattern(docket.keys().cancel_pattern());
    let pubsub = docket.backend().subscribe(topics.clone()).await?;
    // A removed primary can answer with a complete but stale slot map.
    // Check with the node serving our keys before letting the worker run a
    // task. Its cancel could come before even the first heartbeat.
    if starting && docket.backend().is_cluster() {
        let mut check = redis::pipe();
        check.xlen(docket.keys().stream());
        let checked = with_slots::<(u64,)>(check, &mut docket.handle(), true).await;
        if let Ok((_, Some(slots))) = checked
            && pubsub.left_owner(slots).is_some()
            && let Ok(next) = docket.backend().subscribe_on_owner(topics).await
        {
            return Ok(next);
        }
    }
    Ok(pubsub)
}

/// Subscribes on the primary of the docket's slot, or says why it could not.
async fn subscribe_on_owner(worker: &Shared) -> Result<Subscription, String> {
    let docket = &worker.docket;
    let topics = Topics::Pattern(docket.keys().cancel_pattern());
    let subscribed = docket.backend().subscribe_on_owner(topics).await;
    subscribed.map_err(|error| error.to_string())
}

/// Stops the tasks that `pubsub` names, until Redis drops it or a heartbeat
/// finds that the subscription is not on the docket's primary: the slot has a
/// new one, or the subscription opened on the URL's address.  Then this
/// returns a subscription on the primary, because the old node can leave the
/// cluster and run on, and it relays nothing from then on.
///
/// The old subscription is in use until the new one is open, and for
/// [`OVERLAP`] after.  If the new one doesn't open on the primary, the next
/// heartbeat tries again, and only the first try for each primary warns.
async fn hear(worker: &Shared, mut pubsub: Subscription) -> Option<Subscription> {
    let mut slots = worker.slots.subscribe();
    let mut opening = None;
    let mut warned = None;
    loop {
        tokio::select! {
            biased;
            message = pubsub.next() => cancel(worker, &message?).await,
            Some((owner, next)) = OptionFuture::from(opening.as_mut()) => {
                opening = None;
                match next {
                    Ok(next) => {
                        overlap(worker, pubsub).await;
                        return Some(next);
                    }
                    Err(error) if warned.as_ref() != Some(&owner) => {
                        tracing::warn!(%error, %owner, NOT_MOVED);
                        warned = Some(owner);
                    }
                    Err(_) => {}
                }
            }
            Ok(()) = slots.changed(), if opening.is_none() => {
                let reply = slots.borrow_and_update().clone();
                if let Some(owner) = pubsub.left_owner(reply) {
                    opening = Some(Box::pin(async { (owner, subscribe_on_owner(worker).await) }));
                }
            }
        }
    }
}

/// Stops the tasks that `old` names until [`OVERLAP`] has passed, while the
/// new subscription keeps its messages for later.  A cancel that both deliver
/// is handled twice, and the second changes nothing.
async fn overlap(worker: &Shared, mut old: Subscription) {
    let end = tokio::time::sleep(OVERLAP);
    tokio::pin!(end);
    loop {
        tokio::select! {
            biased;
            Some(message) = old.next() => cancel(worker, &message).await,
            () = &mut end => return,
        }
    }
}

/// Stops the task that `message` names.  Docket publishes the task's key, so a
/// message that is not text names no task.
async fn cancel(worker: &Shared, message: &Msg) {
    let Ok(key) = message.get_payload::<String>() else {
        return;
    };
    worker.cancel_key(&key);
    if let Err(error) = forget_waiter(&worker.docket, &key).await {
        tracing::warn!(%error, %key, "cleaning up a cancelled waiter failed");
    }
}

/// Counts and logs a lost subscription, then waits before the next one.
async fn reconnect(worker: &Shared, error: &str) {
    worker.disrupted();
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

#[cfg(all(test, feature = "memory"))]
mod tests {
    use std::collections::HashMap;

    use super::{overlap, subscribe};
    use crate::Docket;
    use crate::worker::Worker;
    use crate::worker::session::Shared;

    /// A cluster test can't control whether the old primary's late message
    /// arrives before or after the new subscription is confirmed, so this
    /// test delivers one to the old subscription during the overlap.
    #[tokio::test]
    async fn the_old_subscription_stops_a_task_during_the_overlap() {
        let docket = Docket::connect("overlap", "memory://cancellation-overlap")
            .await
            .unwrap();
        let settings = Worker::new(docket.clone()).settings;
        let worker = Shared::new(docket.clone(), settings, docket.limit_runs(&HashMap::new()));
        let active = worker.start("1-0", "the-task");
        let old = subscribe(&worker, true).await.unwrap();

        docket.cancel("the-task").await.unwrap();
        overlap(&worker, old).await;

        assert!(active.cancel.is_cancelled());
    }
}
