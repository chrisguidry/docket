use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use docket::Timestamp;
use docket::behaviors::ForcedRetry;
use docket::{Docket, Event, ExponentialRetry, Retry, State, Task};
use futures::StreamExt;
use serde::{Deserialize, Serialize};

use crate::support::telemetry::value;
use crate::support::{Noop, docket, url, within, worker};

fn failing(
    attempts: &Arc<AtomicU32>,
    succeed_on: u32,
) -> impl Fn(docket::Context, Noop) -> std::future::Ready<Result<(), std::io::Error>> + use<> {
    let attempts = Arc::clone(attempts);
    move |ctx, _| {
        attempts.fetch_add(1, Ordering::SeqCst);
        std::future::ready(if ctx.attempt() >= succeed_on {
            Ok(())
        } else {
            Err(std::io::Error::other(format!(
                "attempt {} failed",
                ctx.attempt()
            )))
        })
    }
}

#[tokio::test]
async fn retry_runs_a_failing_task_again() {
    let docket = docket().await;
    let attempts = Arc::new(AtomicU32::new(0));
    docket
        .register(failing(&attempts, 3))
        .with(Retry::attempts(3));
    let execution = docket.add(Noop).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    let lookup = docket.execution(execution.key()).await.unwrap().unwrap();
    assert_eq!(lookup.attempt(), 3);
    assert_eq!(
        execution.status().await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn a_task_fails_after_its_last_attempt() {
    let docket = docket().await;
    let attempts = Arc::new(AtomicU32::new(0));
    docket
        .register(failing(&attempts, 99))
        .with(Retry::attempts(2));
    let execution = docket.add(Noop).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(status.state, State::Failed);
    assert_eq!(status.error.as_deref(), Some("attempt 2 failed"));
    let error = execution.result().await.unwrap_err();
    assert_eq!(
        error.to_string(),
        format!("task {} failed: attempt 2 failed", execution.key())
    );
}

#[tokio::test]
async fn without_a_retry_a_task_fails_at_once() {
    let docket = docket().await;
    let attempts = Arc::new(AtomicU32::new(0));
    docket.register(failing(&attempts, 99));
    docket.add(Noop).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn exponential_retry_waits_longer_each_time() {
    let docket = docket().await;
    let attempts = Arc::new(AtomicU32::new(0));
    docket
        .register(failing(&attempts, 3))
        .with(ExponentialRetry::attempts(3).minimum_delay(Duration::from_millis(100)));
    docket.add(Noop).await.unwrap();

    let started = tokio::time::Instant::now();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    // 100 ms after the first attempt, then 200 ms after the second.
    assert!(started.elapsed() >= Duration::from_millis(300));
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn a_forced_retry_spends_an_attempt() {
    let docket = docket().await;
    let attempts = Arc::new(AtomicU32::new(0));
    let counted = Arc::clone(&attempts);
    docket
        .register(move |ctx, _: Noop| {
            counted.fetch_add(1, Ordering::SeqCst);
            async move {
                if ctx.attempt() < 2 {
                    return Err(ForcedRetry::after(Duration::from_millis(50)));
                }
                Ok(())
            }
        })
        .with(Retry::forever());
    let execution = docket.add(Noop).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        execution.status().await.unwrap().unwrap().state,
        State::Completed
    );
}

#[tokio::test]
async fn a_panicking_handler_fails_the_task() {
    let docket = docket().await;
    docket.register(|_ctx, _: Noop| async move { explode() });
    let execution = docket.add(Noop).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(status.state, State::Failed);
    assert_eq!(
        status.error.as_deref(),
        Some("the task's handler panicked: the handler blew up")
    );
}

fn explode() -> Result<(), std::io::Error> {
    panic!("the handler blew up")
}

/// An error whose `Display` fails, by returning an error or by panicking, as
/// a buggy one can.
#[derive(Debug)]
struct Unprintable {
    panics: bool,
}

impl std::fmt::Display for Unprintable {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        assert!(!self.panics, "the error's Display blew up");
        Err(std::fmt::Error)
    }
}

impl std::error::Error for Unprintable {}

/// The run fails with the text that pydocket stores for an exception whose
/// `__str__` raises, and the worker goes on.
#[rstest::rstest]
#[case::returns_an_error(false)]
#[case::panics(true)]
#[tokio::test]
async fn a_handler_error_that_cannot_be_displayed_fails_the_task(#[case] panics: bool) {
    let docket = docket().await;
    docket.register(move |_ctx, _: Noop| async move { Err::<(), _>(Unprintable { panics }) });
    let execution = docket.add(Noop).await.unwrap();

    let finished = within(10, worker(&docket).run_until_finished()).await;

    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(
        (status.state, status.error.as_deref()),
        (State::Failed, Some("<exception str() failed>"))
    );
    finished.unwrap();
}

#[tokio::test]
async fn retry_waits_its_delay_between_attempts() {
    let docket = docket().await;
    let attempts = Arc::new(AtomicU32::new(0));
    docket
        .register(failing(&attempts, 2))
        .with(Retry::attempts(2).delay(Duration::from_millis(200)));
    docket.add(Noop).await.unwrap();

    let started = tokio::time::Instant::now();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert!(started.elapsed() >= Duration::from_millis(200));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn exponential_retry_can_retry_forever() {
    let docket = docket().await;
    let attempts = Arc::new(AtomicU32::new(0));
    docket
        .register(failing(&attempts, 4))
        .with(ExponentialRetry::forever().minimum_delay(Duration::from_millis(10)));
    let execution = docket.add(Noop).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(attempts.load(Ordering::SeqCst), 4);
    assert_eq!(
        execution.status().await.unwrap().unwrap().state,
        State::Completed
    );
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Task)]
#[task(name = "flaky")]
struct Flaky {
    round: String,
}

#[tokio::test]
async fn a_retry_gives_way_to_a_replacement() {
    let docket = docket().await;
    let runs = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&runs);
    let replacement_due = Timestamp::now() + Duration::from_millis(500);
    docket
        .register(move |ctx: docket::Context, args: Flaky| {
            recorded
                .lock()
                .unwrap()
                .push((args.round.clone(), ctx.attempt(), Timestamp::now()));
            async move {
                if args.round == "first" {
                    if ctx.attempt() == 1 {
                        let replacement = Flaky {
                            round: "replacement".to_owned(),
                        };
                        ctx.docket()
                            .replace(replacement, ctx.key(), replacement_due)
                            .await?;
                    }
                    return Err("the first run fails".into());
                }
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            }
        })
        .with(Retry::attempts(2));
    let first = Flaky {
        round: "first".to_owned(),
    };
    docket.add(first).key("flaky").await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    let runs = runs.lock().unwrap().clone();
    let rounds: Vec<(&str, u32)> = runs
        .iter()
        .map(|(round, attempt, _)| (round.as_str(), *attempt))
        .collect();
    assert_eq!(rounds, [("first", 1), ("replacement", 1)]);
    assert!(runs[1].2 >= replacement_due);
    let labels = ["docket.task=flaky", "docket.where=retry"];
    assert_eq!(
        value(&docket, "docket_tasks_superseded", &labels),
        Some(1.0)
    );
}

#[tokio::test]
async fn a_retry_that_gives_way_publishes_no_ending() {
    // A run that a replace superseded ends without a state event, so a
    // caller waiting on the key waits for the replacement, not the failure.
    let docket = docket().await;
    docket
        .register(move |ctx: docket::Context, args: Flaky| async move {
            if args.round == "first" {
                let replacement = Flaky {
                    round: "replacement".to_owned(),
                };
                let soon = Timestamp::now() + Duration::from_millis(200);
                ctx.docket().replace(replacement, ctx.key(), soon).await?;
                return Err("the first run fails".into());
            }
            Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
        })
        .with(Retry::attempts(2));
    let first = Flaky {
        round: "first".to_owned(),
    };
    let execution = docket.add(first).key("flaky").await.unwrap();
    let mut events = execution.subscribe().await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    let ending = within(10, async {
        loop {
            if let Some(Ok(Event::State(event))) = events.next().await
                && event.state.is_terminal()
            {
                return event.state;
            }
        }
    })
    .await;
    assert_eq!(ending, State::Completed);
}

#[tokio::test]
async fn a_retry_runs_again_after_a_replacement_that_already_finished() {
    // With no execution_ttl, the replacement deletes the key's runs hash when
    // it ends, before the first run fails.  Redis cannot tell this hash apart
    // from one that an eviction removed, and pydocket 0.26.2 retried those
    // runs, so a missing hash lets the retry go on.
    let docket = Docket::builder(format!("docket-test-{}", uuid::Uuid::now_v7()), url())
        .execution_ttl(Duration::ZERO)
        .connect()
        .await
        .unwrap();
    let runs = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&runs);
    docket
        .register(move |ctx: docket::Context, args: Flaky| {
            recorded
                .lock()
                .unwrap()
                .push((args.round.clone(), ctx.attempt()));
            async move {
                if args.round == "first" {
                    if ctx.attempt() == 1 {
                        let replacement = Flaky {
                            round: "replacement".to_owned(),
                        };
                        ctx.docket()
                            .replace(replacement, ctx.key(), Timestamp::now())
                            .await?;
                        while ctx.docket().execution(ctx.key()).await?.is_some() {
                            tokio::time::sleep(Duration::from_millis(10)).await;
                        }
                    }
                    return Err("the first run fails".into());
                }
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(())
            }
        })
        .with(Retry::attempts(2));
    let first = Flaky {
        round: "first".to_owned(),
    };
    docket.add(first).key("flaky").await.unwrap();

    within(10, worker(&docket).concurrency(2).run_until_finished())
        .await
        .unwrap();

    let runs = runs.lock().unwrap().clone();
    let rounds: Vec<(&str, u32)> = runs
        .iter()
        .map(|(round, attempt)| (round.as_str(), *attempt))
        .collect();
    assert_eq!(rounds, [("first", 1), ("replacement", 1), ("first", 2)]);
}

/// A handler that is a plain function returning `std::future::ready(...)`,
/// as `failing` above is, does its work when the worker calls it, before the
/// future exists.
#[tokio::test]
async fn a_handler_that_panics_before_its_future_fails_the_task() {
    let docket = docket().await;
    docket.register(|_ctx, _: Noop| std::future::ready(explode()));
    let execution = docket.add(Noop).await.unwrap();

    let finished = within(10, worker(&docket).run_until_finished()).await;

    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(
        (status.state, status.error.as_deref()),
        (
            State::Failed,
            Some("the task's handler panicked: the handler blew up")
        )
    );
    finished.unwrap();
}
