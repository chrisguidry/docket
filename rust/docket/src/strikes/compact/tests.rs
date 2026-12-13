use redis::AsyncCommands;

use super::{compact, successor, try_compact};
use crate::docket::Docket;
use crate::telemetry::tests::Logs;

async fn history() -> Docket {
    let docket = Docket::connect("history", format!("memory://{}", uuid::Uuid::now_v7()))
        .await
        .unwrap();
    let mut pipeline = redis::pipe();
    for seq in 1..=100 {
        pipeline.xadd(
            "history",
            format!("1-{seq}"),
            &[
                ("direction", "strike"),
                ("function", "charge"),
                ("operator", "=="),
                ("value", "null"),
            ],
        );
    }
    pipeline.exec_async(&mut docket.handle()).await.unwrap();
    docket
}

#[tokio::test]
async fn a_newer_restore_prevents_a_stale_snapshot() {
    let docket = history().await;
    let mut redis = docket.handle();
    let _: String = redis
        .xadd(
            "history",
            "1-101",
            &[
                ("direction", "restore"),
                ("function", "charge"),
                ("operator", "=="),
                ("value", "null"),
            ],
        )
        .await
        .unwrap();
    try_compact(&mut redis, "history", "1-100").await.unwrap();
    assert_eq!(redis.xlen::<_, usize>("history").await.unwrap(), 101);
}

#[tokio::test]
async fn another_writer_already_trimmed_the_history() {
    let docket = history().await;
    let mut redis = docket.handle();
    compact(&mut redis, "history", "1-100").await;
    try_compact(&mut redis, "history", "1-100").await.unwrap();
    assert_eq!(redis.xlen::<_, usize>("history").await.unwrap(), 1);
}

#[tokio::test]
async fn an_incomplete_snapshot_prevents_trimming() {
    let (logs, _guard) = Logs::capture();
    let docket = history().await;
    let mut redis = docket.handle();
    let _: String = redis
        .xadd(
            "history",
            "1-101",
            &[("direction", "snapshot"), ("count", "1")],
        )
        .await
        .unwrap();
    try_compact(&mut redis, "history", "1-101").await.unwrap();
    assert_eq!(redis.xlen::<_, usize>("history").await.unwrap(), 101);
    assert!(logs.contains("Cannot compact unreadable strike snapshot"));
}

#[tokio::test]
async fn a_failed_append_without_a_newer_entry_is_an_error() {
    let docket = history().await;
    let mut redis = docket.handle();
    let _: String = redis
        .xadd(
            "history",
            "1-101",
            &[
                ("direction", "restore"),
                ("function", "charge"),
                ("operator", "=="),
                ("value", "null"),
            ],
        )
        .await
        .unwrap();
    let _: usize = redis.xdel("history", &["1-101"]).await.unwrap();
    assert!(try_compact(&mut redis, "history", "1-100").await.is_err());
    assert_eq!(redis.xlen::<_, usize>("history").await.unwrap(), 100);
}

#[test]
fn malformed_ids_have_no_successor() {
    assert_eq!(successor("1"), None);
    assert_eq!(successor("1-nope"), None);
}

#[tokio::test]
async fn exhausted_sequence_cannot_overwrite_the_history() {
    let docket = history().await;
    let mut redis = docket.handle();
    let id = format!("1-{}", u64::MAX);
    let _: String = redis
        .xadd(
            "history",
            &id,
            &[
                ("direction", "restore"),
                ("function", "charge"),
                ("operator", "=="),
                ("value", "null"),
            ],
        )
        .await
        .unwrap();
    try_compact(&mut redis, "history", &id).await.unwrap();
    assert_eq!(redis.xlen::<_, usize>("history").await.unwrap(), 101);
}

#[tokio::test]
async fn a_compaction_error_leaves_the_key_alone() {
    let (logs, _guard) = Logs::capture();
    let docket = history().await;
    let mut redis = docket.handle();
    let () = redis.set("history", "replaced").await.unwrap();
    compact(&mut redis, "history", "1-100").await;
    assert_eq!(redis.get::<_, String>("history").await.unwrap(), "replaced");
    assert!(logs.contains("Could not compact history"));
}

#[tokio::test]
async fn a_python_whole_task_strike_keeps_its_pickled_value() {
    let (logs, _guard) = Logs::capture();
    let docket = history().await;
    let mut redis = docket.handle();
    let pickle = b"\x80\x05N.";
    let _: String = redis
        .xadd(
            "history",
            "1-101",
            &[
                ("direction", b"strike".as_slice()),
                ("function", b"refund"),
                ("operator", b"=="),
                ("value", pickle),
            ],
        )
        .await
        .unwrap();
    try_compact(&mut redis, "history", "1-101").await.unwrap();
    assert_eq!(redis.xlen::<_, usize>("history").await.unwrap(), 101);
    assert!(logs.contains("Cannot compact unreadable strike instruction"));
}

#[tokio::test]
async fn a_snapshot_resets_the_count_even_if_its_writer_never_trimmed() {
    let docket = history().await;
    let mut redis = docket.handle();
    let _: String = redis
        .xadd(
            "history",
            "1-101",
            &[
                ("direction", "snapshot"),
                ("count", "1"),
                ("0:function", "charge"),
                ("0:operator", "=="),
                ("0:value", "null"),
            ],
        )
        .await
        .unwrap();
    compact(&mut redis, "history", "1-101").await;
    assert_eq!(redis.xlen::<_, usize>("history").await.unwrap(), 101);
}
