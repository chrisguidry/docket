//! Snapshots of a docket on a cluster whose slot is moving.  The tests return
//! at once on any other backend.

use redis::AsyncCommands;
use serde::{Deserialize, Serialize};

use crate::connection::slots;
use crate::docket::Docket;
use crate::keys::WORKER_GROUP;

#[derive(Serialize, Deserialize, docket_rs_macros::Task)]
#[task(name = "noop", crate = crate)]
struct Noop;

/// A docket with one task that a worker named `w` has claimed, and that
/// started at `started`.
async fn running(url: &str, started: &str) -> Docket {
    let name = format!("moving-{}", uuid::Uuid::now_v7());
    let docket = Docket::connect(name, url).await.unwrap();
    docket.snapshot().await.unwrap();
    let execution = docket.add(Noop).await.unwrap();
    let keys = docket.keys();
    let mut redis = docket.redis().await.unwrap();
    let _: redis::Value = redis::cmd("XREADGROUP")
        .arg("GROUP")
        .arg(WORKER_GROUP)
        .arg("w")
        .arg("STREAMS")
        .arg(keys.stream())
        .arg(">")
        .query_async(&mut redis)
        .await
        .unwrap();
    let () = redis
        .hset(keys.runs(execution.key()), "started_at", started)
        .await
        .unwrap();
    docket
}

/// While a slot moves, its old node answers for the keys it still has, and
/// sends `ASK` for the ones it has moved, which the new node answers for.
#[tokio::test]
async fn a_snapshot_reads_a_docket_whose_slot_is_moving() {
    let Some(url) = slots::cluster_url() else {
        return;
    };
    let docket = running(&url, "2026-12-11T12:00:00+00:00").await;
    let keys = docket.keys();
    let key = docket.snapshot().await.unwrap().running[0].key.clone();

    let mut moving = slots::start_moving(&url, &keys.stream()).await;
    moving.migrate(&[keys.stream(), keys.runs(&key)]).await;
    let snapshot = docket.snapshot().await;
    moving.finish().await;

    let snapshot = snapshot.unwrap();
    assert_eq!(snapshot.running.len(), 1);
    assert!(snapshot.running[0].started.is_some());
}
