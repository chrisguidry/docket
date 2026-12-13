use std::time::Duration;

use docket::{Disposition, State, Strike, Task};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};

use crate::support::{Noop, docket, within, worker};
use crate::undecodable::docket_key;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "charge")]
struct Charge {
    customer: u32,
}

async fn snapshot(docket: &docket::Docket, count: &str, fields: &[(&str, &str)]) {
    let mut redis = docket.redis().await.unwrap();
    let mut entry = vec![("direction", "snapshot"), ("count", count)];
    entry.extend_from_slice(fields);
    let _: String = redis
        .xadd(docket_key(docket, "strikes"), "*", &entry)
        .await
        .unwrap();
}

const RULES: &[(&str, &str)] = &[
    ("0:function", "charge"),
    ("0:parameter", "customer"),
    ("0:operator", "=="),
    ("0:value", "7"),
    ("1:function", "refund"),
    ("1:operator", "=="),
    ("1:value", "null"),
];

#[tokio::test]
async fn a_snapshot_replaces_prior_strikes_and_later_changes_still_apply() {
    let first = docket().await;
    first.strike(Strike::task::<Charge>()).await.unwrap();
    snapshot(&first, "2", RULES).await;
    let mut redis = first.redis().await.unwrap();
    let _: String = redis
        .xadd(
            docket_key(&first, "strikes"),
            "*",
            &[("direction", "unknown"), ("function", "charge")],
        )
        .await
        .unwrap();
    first.strike(Strike::task::<Noop>()).await.unwrap();
    let reader = docket::Docket::connect(first.name(), crate::support::shared_url(&first))
        .await
        .unwrap();
    within(10, reader.strikes_loaded()).await;
    let allowed = reader.add(Charge { customer: 8 }).await.unwrap();
    let struck = reader.add(Charge { customer: 7 }).await.unwrap();
    assert_eq!(allowed.disposition(), &Disposition::Scheduled);
    assert_eq!(struck.disposition(), &Disposition::Struck);
    let later = reader.add(Noop).await.unwrap();
    assert_eq!(later.disposition(), &Disposition::Struck);
}

#[tokio::test]
async fn a_partial_snapshot_cannot_replace_valid_strikes() {
    let (logs, _guard) = crate::logs::Logs::capture();
    let first = docket().await;
    first.strike(Strike::task::<Charge>()).await.unwrap();
    snapshot(&first, "3", RULES).await;
    let reader = docket::Docket::connect(first.name(), crate::support::shared_url(&first))
        .await
        .unwrap();
    within(10, reader.strikes_loaded()).await;
    assert!(logs.contains("Skipping unreadable strike snapshot"));
    let struck = reader.add(Charge { customer: 8 }).await.unwrap();
    assert_eq!(struck.disposition(), &Disposition::Struck);
}

#[tokio::test]
async fn a_whole_task_missing_its_value_cannot_erase_a_previous_strike() {
    let first = docket().await;
    first.strike(Strike::task::<Charge>()).await.unwrap();
    snapshot(
        &first,
        "1",
        &[("0:function", "other"), ("0:operator", "==")],
    )
    .await;
    let reader = docket::Docket::connect(first.name(), crate::support::shared_url(&first))
        .await
        .unwrap();
    within(10, reader.strikes_loaded()).await;
    let struck = reader.add(Charge { customer: 8 }).await.unwrap();
    assert_eq!(struck.disposition(), &Disposition::Struck);
}

#[tokio::test]
async fn an_empty_snapshot_lifts_a_strike_on_a_live_reader() {
    let first = docket().await;
    first.strike(Strike::task::<Charge>()).await.unwrap();
    snapshot(&first, "0", &[]).await;
    within(5, async {
        while first
            .add(Charge { customer: 1 })
            .await
            .unwrap()
            .disposition()
            == &Disposition::Struck
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn a_struck_task_is_not_added() {
    let docket = docket().await;
    docket
        .strike(Strike::task::<Charge>().field("customer").eq(7))
        .await
        .unwrap();
    let struck = docket.add(Charge { customer: 7 }).await.unwrap();
    let allowed = docket.add(Charge { customer: 8 }).await.unwrap();
    assert_eq!(struck.disposition(), &Disposition::Struck);
    assert_eq!(allowed.disposition(), &Disposition::Scheduled);
}

#[tokio::test]
async fn a_strike_stops_a_task_that_was_already_added() {
    let docket = docket().await;
    docket.register(|_ctx, _: Noop| async { Ok::<_, std::io::Error>(()) });
    let execution = docket.add(Noop).await.unwrap();
    docket.strike(Strike::task::<Noop>()).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(
        execution.status().await.unwrap().unwrap().state,
        State::Cancelled
    );
}

#[tokio::test]
async fn restore_lifts_a_strike() {
    let docket = docket().await;
    docket.strike(Strike::task::<Noop>()).await.unwrap();
    docket.restore(Strike::task::<Noop>()).await.unwrap();
    let execution = docket.add(Noop).await.unwrap();
    assert_eq!(execution.disposition(), &Disposition::Scheduled);
}

#[tokio::test]
async fn another_connection_to_the_docket_loads_its_strikes() {
    let first = docket().await;
    first
        .strike(Strike::any_task().field("customer").ge(100))
        .await
        .unwrap();

    let second = docket::Docket::connect(first.name(), crate::support::shared_url(&first))
        .await
        .unwrap();
    within(10, second.strikes_loaded()).await;

    let struck = second.add(Charge { customer: 100 }).await.unwrap();
    assert_eq!(struck.disposition(), &Disposition::Struck);
}

#[tokio::test]
async fn a_strike_reaches_a_docket_that_is_already_connected() {
    let first = docket().await;
    let second = docket::Docket::connect(first.name(), crate::support::shared_url(&first))
        .await
        .unwrap();
    within(10, second.strikes_loaded()).await;

    first.strike(Strike::task::<Charge>()).await.unwrap();

    within(10, async {
        loop {
            if second
                .add(Charge { customer: 1 })
                .after(Duration::from_secs(60))
                .await
                .unwrap()
                .disposition()
                == &Disposition::Struck
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

async fn strike_entries(docket: &docket::Docket) -> redis::streams::StreamRangeReply {
    let mut redis = docket.redis().await.unwrap();
    redis
        .xrange(docket_key(docket, "strikes"), "-", "+")
        .await
        .unwrap()
}

#[tokio::test]
async fn automatic_compaction_preserves_rules_and_clears_live_readers() {
    let first = docket().await;
    let reader = docket::Docket::connect(first.name(), crate::support::shared_url(&first))
        .await
        .unwrap();
    within(10, reader.strikes_loaded()).await;
    let customer = Strike::task::<Charge>().field("customer").eq(7);
    for _ in 0..99 {
        first.strike(customer.clone()).await.unwrap();
    }
    first.strike(Strike::task::<Noop>()).await.unwrap();
    let entries = strike_entries(&first).await;
    assert_eq!(entries.ids.len(), 1);
    assert_eq!(
        redis::from_redis_value::<String>(entries.ids[0].map["direction"].clone()).unwrap(),
        "snapshot"
    );
    within(10, async {
        while reader.add(Noop).await.unwrap().disposition() != &Disposition::Struck {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    let fresh = docket::Docket::connect(first.name(), crate::support::shared_url(&first))
        .await
        .unwrap();
    within(10, fresh.strikes_loaded()).await;
    assert_eq!(
        fresh
            .add(Charge { customer: 7 })
            .await
            .unwrap()
            .disposition(),
        &Disposition::Struck
    );
    assert_eq!(
        fresh.add(Noop).await.unwrap().disposition(),
        &Disposition::Struck
    );
    for _ in 0..99 {
        first.restore(customer.clone()).await.unwrap();
    }
    first.restore(Strike::task::<Noop>()).await.unwrap();
    let entries = strike_entries(&first).await;
    assert_eq!(entries.ids.len(), 1);
    assert_eq!(
        redis::from_redis_value::<String>(entries.ids[0].map["count"].clone()).unwrap(),
        "0"
    );
    within(10, async {
        while reader.add(Noop).await.unwrap().disposition() == &Disposition::Struck {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
}

#[tokio::test]
async fn automatic_compaction_preserves_undecodable_history() {
    let first = docket().await;
    let mut redis = first.redis().await.unwrap();
    let _: String = redis
        .xadd(
            docket_key(&first, "strikes"),
            "*",
            &[("direction", "future-operation")],
        )
        .await
        .unwrap();
    for _ in 0..100 {
        first.strike(Strike::task::<Charge>()).await.unwrap();
    }
    let entries = strike_entries(&first).await;
    assert_eq!(entries.ids.len(), 101);
    assert_eq!(
        redis::from_redis_value::<String>(entries.ids[0].map["direction"].clone()).unwrap(),
        "future-operation"
    );
}
