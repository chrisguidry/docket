//! A worker that stops while its read waits, on memory://, where the test
//! can add to the stream without yielding to the worker.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use redis::AsyncCommands;
use redis::streams::StreamPendingReply;
use tokio_util::sync::CancellationToken;

use super::Worker;
use crate::Docket;
use crate::keys::WORKER_GROUP;
use crate::memory::MemoryServer;

#[derive(serde::Serialize, serde::Deserialize)]
struct Noop;

impl crate::Task for Noop {
    const NAME: &'static str = "noop";
    type Output = ();
}

#[tokio::test(start_paused = true)]
async fn a_task_added_as_a_waiting_worker_stops_goes_to_the_next_worker() {
    let url = format!("memory://{}", uuid::Uuid::now_v7());
    let docket = Docket::connect("shutdown", &url).await.unwrap();
    let redelivered = Arc::new(AtomicBool::new(false));
    let seen = Arc::clone(&redelivered);
    docket.register(move |ctx: crate::Context, _: Noop| {
        seen.store(ctx.redelivered(), Ordering::SeqCst);
        async { Ok::<_, std::io::Error>(()) }
    });
    // The task's entry stays off the stream until the worker waits in its
    // read.
    docket.add(Noop).key("added-at-shutdown").await.unwrap();
    let server = MemoryServer::open(&url);
    let store = server.store();
    let stream = Bytes::from(docket.keys().stream());
    let (id, fields) = store
        .xrange(&stream, (0, 0), (u64::MAX, u64::MAX), None)
        .unwrap()
        .remove(0);
    store.xdel(&stream, &[id]).unwrap();
    let shutdown = CancellationToken::new();
    let stopping = tokio::spawn(
        Worker::new(docket.clone())
            .name("stopping")
            .minimum_check_interval(Duration::from_secs(30))
            .run_until(shutdown.clone().cancelled_owned()),
    );
    // The paused clock moves only once no task can run, so when this sleep
    // ends the worker is waiting in its read.
    tokio::time::sleep(Duration::from_millis(1)).await;

    // The worker stops before the engine serves the entry to its read.
    let (ms, seq) = store.xadd(stream, fields, None).unwrap();
    let runs = Bytes::from(docket.keys().runs("added-at-shutdown"));
    let stream_id = (Bytes::from("stream_id"), Bytes::from(format!("{ms}-{seq}")));
    store.hset(runs, vec![stream_id]).unwrap();
    shutdown.cancel();
    stopping.await.unwrap().unwrap();

    let pending: StreamPendingReply = docket
        .handle()
        .xpending(docket.keys().stream(), WORKER_GROUP)
        .await
        .unwrap();
    assert_eq!(pending.count(), 0);
    Worker::new(docket.clone())
        .name("successor")
        .run_until_finished()
        .await
        .unwrap();
    // The stopping worker handed the task back rather than running it.
    assert!(redelivered.load(Ordering::SeqCst));
}
