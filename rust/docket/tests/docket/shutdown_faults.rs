//! A stopping worker gives up on a read or a hand-back that Redis does not
//! answer in time.

use std::time::Duration;

use tokio_util::sync::CancellationToken;

use crate::logs::Logs;
use crate::shutdown::{SWEEP_AFTER, abandon_with_junk, on_junk};
use crate::support::proxy::Proxy;
use crate::support::{Echo, docket_through, proxy, within, worker};

const REQUEUE: &str = include_str!("../../lua/requeue.lua");

/// Without a response timeout, a read on a connection that stopped answering
/// would hold up the shutdown forever.
#[tokio::test]
async fn a_worker_whose_read_never_answers_still_stops() {
    let Some(proxy) = proxy().await else { return };
    let (logs, _guard) = Logs::capture();
    let docket = docket_through(&proxy).await;
    proxy.hold("XREADGROUP");
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(
        worker(&docket)
            .reconnection_delay(Duration::from_millis(100))
            .run_until(shutdown.clone().cancelled_owned()),
    );
    within(10, async {
        while proxy.count("XREADGROUP") == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;

    shutdown.cancel();
    within(10, run).await.unwrap().unwrap();

    assert!(logs.contains("did not answer"));
}

/// Leaves a task that nobody started for the stopping worker's sweep, sets
/// up the proxy's faults with `faults`, and stops that worker as the sweep
/// takes the task over.
async fn stop_while_sweeping(proxy: &Proxy, logs: Logs, faults: impl FnOnce(&Proxy)) {
    let docket = docket_through(proxy).await;
    docket.add(Echo::new("queued")).key("queued").await.unwrap();
    abandon_with_junk(&docket, &proxy.url()).await;
    faults(proxy);
    let stopping = worker(&docket)
        .name("stopping")
        .redelivery_timeout(SWEEP_AFTER)
        .reconnection_delay(Duration::from_millis(500));
    within(10, stopping.run_until(on_junk(logs))).await.unwrap();
}

#[tokio::test]
async fn a_worker_warns_of_a_task_it_could_not_hand_back() {
    let Some(proxy) = proxy().await else { return };
    let (logs, _guard) = Logs::capture();

    stop_while_sweeping(&proxy, logs.clone(), |proxy| proxy.fail_script(REQUEUE, 1)).await;

    assert!(logs.contains("Failed to hand back task \"queued\""));
}

/// When requeue.lua refuses a task, the worker claims it again to give it
/// back its idle time, and warns when that fails too.
#[tokio::test]
async fn a_worker_warns_of_a_refused_task_it_could_not_claim_again() {
    let Some(proxy) = proxy().await else { return };
    let (logs, _guard) = Logs::capture();

    stop_while_sweeping(&proxy, logs.clone(), |proxy| {
        proxy.answer_script(REQUEUE, 1, Some(b":0\r\n".to_vec()));
        proxy.fail("XCLAIM", 1);
    })
    .await;

    assert!(logs.contains("Task \"queued\" could not go back on the stream"));
    assert!(logs.contains("Failed to hand back task \"queued\""));
}

/// The hand-back gets a bound of its own, the reconnection delay, so a Redis
/// that answers slowly cannot hold up the shutdown either.
#[tokio::test]
async fn a_worker_stops_handing_back_when_redis_answers_too_slowly() {
    let Some(proxy) = proxy().await else { return };
    let (logs, _guard) = Logs::capture();

    stop_while_sweeping(&proxy, logs.clone(), |proxy| {
        proxy.answer_script_after(REQUEUE, b":1\r\n", Duration::from_secs(2));
    })
    .await;

    assert!(logs.contains("Gave up handing back tasks after 500ms"));
    assert!(logs.contains("keys=[\"queued\"]"));
}
