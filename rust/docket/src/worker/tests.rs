//! A stopping worker's waiting read on memory://, where the test needs the
//! engine's store.  tests/docket/shutdown.rs covers Redis.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use bytes::Bytes;
use redis::AsyncCommands;
use redis::streams::StreamPendingReply;
use tokio_util::sync::CancellationToken;

use super::Worker;
use crate::keys::WORKER_GROUP;
use crate::memory::MemoryServer;
use crate::{Docket, State};

#[derive(serde::Serialize, serde::Deserialize)]
struct Noop;

impl crate::Task for Noop {
    const NAME: &'static str = "noop";
    type Output = ();
}

/// The engine serves a waiting read when the read's session runs, after the
/// XADD that wakes it.  The XADD here happens on this test's thread, just
/// before the shutdown.  A stopping worker that walked away from its read
/// either left the task in its pending list until the redelivery timeout,
/// when the session served the read first, or left it unread, when the
/// worker closed its connection first; the successor then runs it as a first
/// delivery.  Only a worker that finished its read hands the task back.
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
    let server = MemoryServer::open(&url);
    let store = server.store();
    let stream = Bytes::from(docket.keys().stream());
    // The task's entry waits off the stream until the worker waits in its
    // read.
    docket.add(Noop).key("added-at-shutdown").await.unwrap();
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
    // With the clock paused, tokio moves it forward only once no task can
    // run (see `tokio::time::pause`), so when this sleep ends the worker has
    // nothing left to do but wait in its read.
    tokio::time::sleep(Duration::from_millis(1)).await;

    let (ms, seq) = store.xadd(stream.clone(), fields, None).unwrap();
    let runs = Bytes::from(docket.keys().runs("added-at-shutdown"));
    let moved = vec![(Bytes::from("stream_id"), Bytes::from(format!("{ms}-{seq}")))];
    store.hset(runs, moved).unwrap();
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
    let execution = docket
        .execution("added-at-shutdown")
        .await
        .unwrap()
        .unwrap();
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(
        (status.state, status.worker.as_deref()),
        (State::Completed, Some("successor"))
    );
    // The stopping worker's read took the task and handed it back.  Without
    // this, a worker that dropped its read before the engine served it would
    // pass, whatever order the runtime ran the woken tasks in.
    assert!(redelivered.load(Ordering::SeqCst));
}
