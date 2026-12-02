//! The safeguard that a park schedules in the same script.

use std::collections::HashMap;
use std::time::Duration;

use redis::AsyncCommands;

use super::tests::{ONE_AT_A_TIME, delivered, woken};
use super::{SafeguardWake, safeguard_wake};
use crate::behaviors::tests::{Attach, Noop, admit, blocked, context, memory};
use crate::behaviors::{Behavior, ConcurrencyLimit};
use crate::docket::Docket;

const ONE_IN_SCOPE_ONE: Attach = |hooks| ConcurrencyLimit::new(1).scope("one").attach(hooks);
const ONE_IN_SCOPE_TWO: Attach = |hooks| ConcurrencyLimit::new(1).scope("two").attach(hooks);

/// The arguments of the safeguard that the key `key` has scheduled.
async fn safeguard_of(docket: &Docket, key: &str) -> SafeguardWake {
    let mut redis = docket.redis().await.unwrap();
    let args: String = redis
        .hget(
            docket.keys().parked(&format!("__safeguard__:{key}")),
            "args",
        )
        .await
        .unwrap();
    serde_json::from_str(&args).unwrap()
}

/// chrisguidry/docket#664: a replace supersedes a parked delivery, and the
/// replacement parks behind another limit.  The superseded delivery's
/// safeguard can still be in the queue then, scheduled after the replace by a
/// worker that adds it apart from the park, so the park replaces it with one
/// for the replacement's limit.  Once that limit's holder stops renewing its
/// slot, the safeguard frees the slot and wakes the replacement.
#[tokio::test]
async fn a_replacement_parked_behind_another_limit_is_woken_by_its_safeguard() {
    let docket = memory().await;
    let _one = admit(ONE_IN_SCOPE_ONE, context(&docket, "holder-one")).await;
    let _two = admit(ONE_IN_SCOPE_TWO, context(&docket, "holder-two")).await;
    blocked(
        admit(
            ONE_IN_SCOPE_ONE,
            delivered(&docket, "k", "0-1", 1, false).await,
        )
        .await,
    );
    let superseded = safeguard_of(&docket, "k").await;
    docket.replace(Noop, "k", docket.now()).await.unwrap();
    docket
        .add(superseded)
        .key("__safeguard__:k")
        .after(Duration::from_mins(5))
        .await
        .unwrap();

    blocked(admit(ONE_IN_SCOPE_TWO, woken(&docket, "k").await).await);

    let two = docket.keys().concurrency(Some("two"), "noop");
    let safeguard = safeguard_of(&docket, "k").await;
    assert_eq!(safeguard.waiters_stream, format!("{two}:waiters"));
    let mut redis = docket.redis().await.unwrap();
    let _: i64 = redis.zadd(&two, "holder-two", 1.0).await.unwrap();
    safeguard_wake(context(&docket, "__safeguard__:k"), safeguard)
        .await
        .unwrap();
    let state: String = redis.hget(docket.keys().runs("k"), "state").await.unwrap();
    assert_eq!(state, "queued");
}

/// The parked hash and record of the safeguard `__safeguard__:b`, which this
/// takes out of the docket.
async fn take_safeguard(docket: &Docket) -> (HashMap<String, String>, HashMap<String, String>) {
    let keys = docket.keys();
    let mut redis = docket.redis().await.unwrap();
    let parked = redis.hgetall(keys.parked("__safeguard__:b")).await.unwrap();
    let record = redis.hgetall(keys.runs("__safeguard__:b")).await.unwrap();
    let _: i64 = redis
        .del(&[keys.parked("__safeguard__:b"), keys.runs("__safeguard__:b")])
        .await
        .unwrap();
    let _: i64 = redis.zrem(keys.queue(), "__safeguard__:b").await.unwrap();
    (parked, record)
}

/// A worker on an earlier release runs, replaces, and removes the safeguard
/// that a park writes, so the park writes the same parked hash and record
/// that an add of the safeguard writes.
#[tokio::test]
async fn the_safeguard_a_park_writes_matches_an_add_of_it() {
    let docket = memory().await;
    let _holder = admit(ONE_AT_A_TIME, context(&docket, "a")).await;
    blocked(admit(ONE_AT_A_TIME, context(&docket, "b")).await);
    let (parked, record) = take_safeguard(&docket).await;

    let when = crate::wire::parse_iso(&parked["when"]).unwrap();
    let args: SafeguardWake = serde_json::from_str(&parked["args"]).unwrap();
    docket
        .add(args)
        .key("__safeguard__:b")
        .at(when)
        .await
        .unwrap();

    assert_eq!(take_safeguard(&docket).await, (parked, record));
}
