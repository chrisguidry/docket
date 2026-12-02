use std::collections::HashMap;
use std::time::Duration;

use redis::AsyncCommands;
use rstest::rstest;

use super::{PARKED_DEPTH_BATCH, acquire_or_park, cancel_unless_parked, hold, parked_depth};
use crate::behaviors::tests::{Attach, Logs, Noop, admit, blocked, context, memory, unreachable};
use crate::behaviors::{Behavior, ConcurrencyLimit, Released};
use crate::context::Context;
use crate::docket::Docket;

const ONE_AT_A_TIME: Attach = |hooks| ConcurrencyLimit::new(1).attach(hooks);

async fn scheduled_keys(docket: &Docket) -> Vec<String> {
    let snapshot = docket.snapshot().await.unwrap();
    snapshot.future.into_iter().map(|task| task.key).collect()
}

#[tokio::test]
async fn a_release_wakes_the_task_parked_behind_it() {
    let docket = memory().await;
    let holder = admit(ONE_AT_A_TIME, context(&docket, "a")).await;
    let parked = blocked(admit(ONE_AT_A_TIME, context(&docket, "b")).await);
    assert_eq!(parked.reason(), "the concurrency limit is reached");
    assert!(parked.handled);
    assert_eq!(scheduled_keys(&docket).await, ["__safeguard__:b"]);

    let release = holder.ok().unwrap().release.unwrap();
    release(Released::Ran).await;

    assert_eq!(scheduled_keys(&docket).await, ["b"]);
}

/// Runs the admission script that `call` holds, as a client sends it.
async fn send(docket: &Docket, call: &crate::scripts::Call) -> i64 {
    let mut connection = docket.connection().await.unwrap();
    call.run(&mut connection).await.unwrap()
}

/// A client sent the admission script again after the first send parked the
/// task, and the holder's release woke the task in between.  The repeat must
/// not take the freed slot, or the task runs twice: now and when woken.
#[tokio::test]
async fn a_repeated_park_leaves_the_task_to_its_wake() {
    let docket = memory().await;
    let holder = admit(ONE_AT_A_TIME, context(&docket, "a")).await;
    let parked = context(&docket, "b");
    let slots = docket.keys().concurrency(None, "noop");
    // A scheduled task's record holds the generation its message carries.
    let mut redis = docket.redis().await.unwrap();
    let _: i64 = redis
        .hset(docket.keys().runs("b"), "generation", 1)
        .await
        .unwrap();
    let call = acquire_or_park(&parked, &parked.delivery().message, &slots, 1, 1_000.0, 60);

    let first = send(&docket, &call).await;
    let release = holder.ok().unwrap().release.unwrap();
    release(Released::Ran).await;
    let repeat = send(&docket, &call).await;

    assert_eq!((first, repeat), (0, 0));
    assert_eq!(scheduled_keys(&docket).await, ["b"]);
}

/// The context of a delivery of the noop task under `key`, as the stream
/// message `message_id`, whose message carries `generation`, the same as the
/// task's record.
async fn delivered(
    docket: &Docket,
    key: &str,
    message_id: &str,
    generation: i64,
    redelivered: bool,
) -> Context {
    let mut redis = docket.redis().await.unwrap();
    let _: i64 = redis
        .hset(docket.keys().runs(key), "generation", generation)
        .await
        .unwrap();
    let mut builder =
        crate::testing::ContextBuilder::named(docket, "noop", serde_json::json!({})).key(key);
    builder.generation = generation;
    builder.redelivered = redelivered;
    message_id.clone_into(&mut builder.message_id);
    builder.build()
}

/// The admission script for `ctx` under a limit of one, at the same instant
/// every time.
fn one_at_a_time(docket: &Docket, ctx: &Context) -> crate::scripts::Call {
    let slots = docket.keys().concurrency(None, "noop");
    acquire_or_park(ctx, &ctx.delivery().message, &slots, 1, 1_000.0, 60)
}

/// Only the token tells a repeat from a distinct delivery, so a delivery of
/// the same key that arrives in the same instant still parks.
#[tokio::test]
async fn another_delivery_at_the_same_instant_parks() {
    let docket = memory().await;
    let first = delivered(&docket, "k", "0-1", 1, false).await;
    let second = delivered(&docket, "k", "0-2", 1, false).await;

    let first = send(&docket, &one_at_a_time(&docket, &first)).await;
    let second = send(&docket, &one_at_a_time(&docket, &second)).await;

    assert_eq!((first, second), (1, 0));
}

/// A replace that moved the key to a later time superseded the claimed
/// delivery, which parked nothing, so only the replacement waits in the
/// queue, without a safeguard beside it.
#[tokio::test]
async fn a_delivery_replaced_for_later_leaves_no_safeguard() {
    let docket = memory().await;
    let original = delivered(&docket, "k", "0-1", 1, false).await;
    let later = std::time::SystemTime::now() + Duration::from_mins(1);
    docket.replace(Noop, "k", later).await.unwrap();

    let superseded = blocked(admit(ONE_AT_A_TIME, original).await);

    assert!(superseded.handled);
    assert_eq!(scheduled_keys(&docket).await, ["k"]);
}

/// The first send took the slot, and a replace put a newer delivery in
/// place, which parks behind that slot.  The repeat runs, as the first send
/// would have, and its release wakes the replacement.
#[tokio::test]
async fn a_repeat_of_an_acquire_that_a_replace_superseded_runs_once() {
    let docket = memory().await;
    let original = delivered(&docket, "k", "0-1", 1, false).await;
    let call = one_at_a_time(&docket, &original);

    let first = send(&docket, &call).await;
    let replacement = delivered(&docket, "k", "0-2", 2, false).await;
    let replacement = send(&docket, &one_at_a_time(&docket, &replacement)).await;
    let repeat = send(&docket, &call).await;
    let slots = docket.keys().concurrency(None, "noop");
    let waiters = format!("{slots}:waiters");
    let held = hold(
        docket.clone(),
        slots.clone(),
        waiters.clone(),
        "k".to_owned(),
        1,
        Duration::from_mins(5),
        60,
    );
    held.release.unwrap()(Released::Ran).await;

    assert_eq!((first, replacement, repeat), (1, 0, 1));
    let mut redis = docket.redis().await.unwrap();
    assert_eq!(redis.zcard::<_, u64>(&slots).await.unwrap(), 0);
    assert_eq!(redis.xlen::<_, u64>(&waiters).await.unwrap(), 0);
    assert_eq!(scheduled_keys(&docket).await, ["k"]);
}

#[tokio::test]
async fn a_repeat_of_a_takeover_of_its_own_stale_slot_is_admitted() {
    let docket = memory().await;
    let slots = docket.keys().concurrency(None, "noop");
    let mut redis = docket.redis().await.unwrap();
    let _: i64 = redis.zadd(&slots, "k", 1.0).await.unwrap();
    let redelivery = delivered(&docket, "k", "0-1", 1, true).await;
    let call = one_at_a_time(&docket, &redelivery);

    let first = send(&docket, &call).await;
    let repeat = send(&docket, &call).await;

    assert_eq!((first, repeat), (1, 1));
}

/// A message from before generations were tracked carries generation 0,
/// and is admitted whatever generation the task's record holds.
#[tokio::test]
async fn a_delivery_without_a_generation_is_admitted() {
    let docket = memory().await;
    let ctx = context(&docket, "a");
    let mut redis = docket.redis().await.unwrap();
    let _: i64 = redis
        .hset(docket.keys().runs("a"), "generation", 5)
        .await
        .unwrap();
    let mut message = ctx.delivery().message.clone();
    message.generation = 0;
    let slots = docket.keys().concurrency(None, "noop");

    let acquired = send(
        &docket,
        &acquire_or_park(&ctx, &message, &slots, 1, 1_000.0, 60),
    )
    .await;

    assert_eq!(acquired, 1);
}

/// The count of parked tasks, as a heartbeat reads it.
async fn depth(docket: &Docket) -> u64 {
    depth_from(docket, 0).await
}

/// The count of parked tasks, from a read that starts its batch at `cursor`.
async fn depth_from(docket: &Docket, cursor: i64) -> u64 {
    let mut connection = docket.connection().await.unwrap();
    parked_depth(docket, &mut connection, cursor).await.unwrap()
}

/// The count that the docket's index holds for each waiter stream.
async fn indexed(docket: &Docket) -> HashMap<String, u64> {
    let mut connection = docket.connection().await.unwrap();
    connection
        .zrange_withscores(docket.keys().waiter_index(), 0, -1)
        .await
        .unwrap()
}

/// Runs the safeguard's script on the `mixed` limit, as a worker on this
/// release does, and returns how many waiters it woke.
async fn scavenge(docket: &Docket) -> i64 {
    let keys = docket.keys();
    let slots = keys.concurrency(None, "mixed");
    let mut connection = docket.connection().await.unwrap();
    crate::scripts::ScavengeAndWake {
        waiters_stream: format!("{slots}:waiters"),
        slots_key: slots,
        stream_key: keys.stream(),
        queue_key: keys.queue(),
        waiter_index: keys.waiter_index(),
        parked_total: keys.parked_total(),
        max_concurrent: 1,
        stale_threshold: crate::wire::seconds(docket.now()) - 60.0,
        runs_prefix: keys.runs_prefix(),
        state_prefix: keys.state_prefix(),
        parked_prefix: keys.parked_prefix(),
    }
    .call()
    .run(&mut connection)
    .await
    .unwrap()
}

/// The context of the delivery that a wake gave the parked task `key`, whose
/// message carries the generation that the wake raised.
async fn woken(docket: &Docket, key: &str) -> crate::context::Context {
    let mut redis = docket.redis().await.unwrap();
    let mut builder =
        crate::testing::ContextBuilder::named(docket, "noop", serde_json::json!({})).key(key);
    builder.generation = redis
        .hget(docket.keys().runs(key), "generation")
        .await
        .unwrap();
    builder.build()
}

#[tokio::test]
async fn the_parked_depth_counts_the_tasks_behind_a_limit() {
    let docket = memory().await;
    assert_eq!(depth(&docket).await, 0);

    let holder = admit(ONE_AT_A_TIME, context(&docket, "a")).await;
    assert_eq!(depth(&docket).await, 0);
    blocked(admit(ONE_AT_A_TIME, context(&docket, "b")).await);
    blocked(admit(ONE_AT_A_TIME, context(&docket, "c")).await);
    assert_eq!(depth(&docket).await, 2);
    let waiters = format!("{}:waiters", docket.keys().concurrency(None, "noop"));
    assert_eq!(indexed(&docket).await, HashMap::from([(waiters, 2)]));

    // The release wakes one waiter for the one slot it frees.
    let release = holder.ok().unwrap().release.unwrap();
    release(Released::Ran).await;
    assert_eq!(depth(&docket).await, 1);

    // The woken task takes the slot, and its release wakes the last waiter.
    let woken = admit(ONE_AT_A_TIME, woken(&docket, "b").await).await;
    let release = woken.ok().unwrap().release.unwrap();
    release(Released::Ran).await;
    assert_eq!(depth(&docket).await, 0);
    assert_eq!(indexed(&docket).await, HashMap::new());
}

#[tokio::test]
async fn the_parked_depth_fails_without_redis() {
    let docket = unreachable().await;
    let mut connection = docket.handle();

    assert!(parked_depth(&docket, &mut connection, 0).await.is_err());
}

/// A worker on a release that keeps no count wakes the tasks on a stream
/// and deletes it, and the count for the stream stays as it was.  The next
/// script on the stream corrects the count and the total.
#[tokio::test]
async fn a_script_corrects_the_count_that_another_release_left() {
    let docket = memory().await;
    let keys = docket.keys();
    let waiters = format!("{}:waiters", keys.concurrency(None, "mixed"));
    let mut connection = docket.connection().await.unwrap();
    let () = connection
        .zadd(keys.waiter_index(), &waiters, 3)
        .await
        .unwrap();
    let () = connection.set(keys.parked_total(), 3).await.unwrap();

    assert_eq!(scavenge(&docket).await, 0);

    assert_eq!(indexed(&docket).await, HashMap::new());
    assert_eq!(depth(&docket).await, 0);
}

/// The total is the sum of the index's counts, so a total left behind
/// without any index entries is cleared instead of reported.
#[tokio::test]
async fn an_empty_index_means_no_parked_tasks() {
    let docket = memory().await;
    let keys = docket.keys();
    let mut connection = docket.connection().await.unwrap();
    let () = connection.set(keys.parked_total(), 5).await.unwrap();

    assert_eq!(depth(&docket).await, 0);

    let total: Option<u64> = connection.get(keys.parked_total()).await.unwrap();
    assert_eq!(total, None);
}

/// When no script runs on a stream again, the heartbeat's reads correct its
/// count.  Each read checks one batch of streams, and reads with an
/// advancing cursor reach all of them.
#[tokio::test]
async fn reads_correct_the_counts_that_another_release_left() {
    let docket = memory().await;
    let keys = docket.keys();
    let gone = PARKED_DEPTH_BATCH + 4;
    let kept = format!("{}:waiters", keys.concurrency(None, "kept"));
    let mut connection = docket.connection().await.unwrap();
    let _: String = connection
        .xadd(&kept, "*", &[("key", "parked")])
        .await
        .unwrap();
    let () = connection
        .zadd(keys.waiter_index(), &kept, 1)
        .await
        .unwrap();
    for number in 0..gone {
        let stream = format!(
            "{}:waiters",
            keys.concurrency(None, &format!("gone-{number}"))
        );
        let () = connection
            .zadd(keys.waiter_index(), stream, 2)
            .await
            .unwrap();
    }
    let () = connection
        .set(keys.parked_total(), 1 + 2 * gone)
        .await
        .unwrap();

    let first = depth_from(&docket, 0).await;
    assert!(1 < first && first < 41, "one batch is corrected: {first}");
    assert_eq!(depth_from(&docket, PARKED_DEPTH_BATCH).await, 1);
    assert_eq!(indexed(&docket).await, HashMap::from([(kept, 1)]));
}

/// A worker on a release that keeps no count parks a task without counting
/// it.  The next script on the stream counts it.
#[tokio::test]
async fn a_script_counts_the_task_that_another_release_parked() {
    let docket = memory().await;
    let slots = docket.keys().concurrency(None, "mixed");
    let mut connection = docket.connection().await.unwrap();
    let now = crate::wire::seconds(docket.now());
    let () = connection.zadd(&slots, "holder", now).await.unwrap();
    let _: String = connection
        .xadd(
            format!("{slots}:waiters"),
            "*",
            &[("key", "parked-by-another-release")],
        )
        .await
        .unwrap();
    assert_eq!(depth(&docket).await, 0);

    assert_eq!(scavenge(&docket).await, 0);

    assert_eq!(depth(&docket).await, 1);
}

/// The score that marks when the noop task's slot was last renewed.
async fn renewed_at(docket: &Docket) -> f64 {
    let mut connection = docket.connection().await.unwrap();
    let slots = docket.keys().concurrency(None, "noop");
    connection.zscore(slots, "a").await.unwrap()
}

#[tokio::test]
async fn a_held_slot_is_renewed() {
    let docket = memory().await;
    // A 40 ms redelivery timeout renews the slot every 10 ms.
    let mut short_lease =
        crate::testing::ContextBuilder::named(&docket, "noop", serde_json::json!({})).key("a");
    short_lease.redelivery_timeout = Duration::from_millis(40);
    let _holder = admit(ONE_AT_A_TIME, short_lease.build()).await;
    let acquired = renewed_at(&docket).await;

    let renewal = async {
        while renewed_at(&docket).await <= acquired {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };

    tokio::time::timeout(Duration::from_secs(10), renewal)
        .await
        .expect("the slot is renewed in time");
}

#[tokio::test]
async fn a_slot_without_redis_warns_on_renewal_and_release() {
    let (logs, _guard) = Logs::capture();
    let docket = unreachable().await;
    let timeout = Duration::from_millis(40);
    let admitted = hold(
        docket,
        "slots".into(),
        "waiters".into(),
        "a".into(),
        1,
        timeout,
        1,
    );

    logs.wait_for("Concurrency lease renewal failed for").await;
    let release = admitted.release.unwrap();
    release(Released::Ran).await;

    assert!(logs.contains("releasing a concurrency slot failed"));
}

#[rstest]
#[case::still_parked(Some("scheduled"), Some("1-0"), vec!["__safeguard__:a".to_owned()])]
#[case::scheduled_for_later(Some("scheduled"), None, vec![])]
#[case::already_woken(Some("queued"), None, vec![])]
#[case::already_gone(None, None, vec![])]
#[tokio::test]
async fn a_safeguard_stays_only_while_its_task_is_parked(
    #[case] state: Option<&str>,
    #[case] waiter_entry: Option<&str>,
    #[case] expected: Vec<String>,
) {
    let docket = memory().await;
    docket
        .add(Noop)
        .key("__safeguard__:a")
        .after(Duration::from_secs(60))
        .await
        .unwrap();

    cancel_unless_parked(&docket, "__safeguard__:a", state, waiter_entry)
        .await
        .unwrap();

    assert_eq!(scheduled_keys(&docket).await, expected);
}
