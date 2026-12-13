use crate::support::{Noop, docket, within, worker};
use docket::behaviors::{Behavior, BoxError, Hooks, Outcome, Runtime, TaskFuture};
use docket::{ConcurrencyLimit, Context, Cron, Debounce, Perpetual, Retry, State, Timeout};
use std::time::Duration;

async fn check(ctx: Context, _: Noop) -> std::io::Result<()> {
    if ctx.timeout().is_some() {
        std::future::pending::<()>().await;
    }
    Ok(())
}

#[tokio::test]
async fn only_the_worker_with_a_timeout_stops_the_task() {
    let docket = docket().await;
    docket.register(check);
    let limited = docket.add(Noop).await.unwrap();
    within(
        10,
        worker(&docket)
            .with(Timeout::after(Duration::from_millis(50)))
            .run_until_finished(),
    )
    .await
    .unwrap();
    assert_eq!(
        limited.status().await.unwrap().unwrap().state,
        State::Failed
    );

    let ordinary = docket.add(Noop).await.unwrap();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();
    ordinary.result().await.unwrap();
}

#[tokio::test]
async fn a_worker_behavior_conflict_fails_the_run() {
    let docket = docket().await;
    docket.register(check).with(Retry::attempts(1));
    let run = docket.add(Noop).await.unwrap();
    let worker = worker(&docket).with(Retry::forever());
    assert!(format!("{worker:?}").contains("Retry"));
    within(10, worker.run_until_finished()).await.unwrap();
    assert!(
        run.result()
            .await
            .unwrap_err()
            .to_string()
            .contains("failure")
    );
}

#[tokio::test]
async fn a_registration_refuses_duplicate_behaviors() {
    let docket = docket().await;
    let register = || docket.register(check);
    let timeout = Timeout::after(Duration::from_secs(1));
    assert!(register().with(timeout).try_with(timeout).is_err());
    assert!(
        register()
            .with(Retry::forever())
            .try_with(Retry::forever())
            .is_err()
    );
    assert!(
        register()
            .with(ConcurrencyLimit::new(1))
            .try_with(ConcurrencyLimit::new(2))
            .is_err()
    );
    assert!(
        register()
            .with(Debounce::new(Duration::ZERO))
            .try_with(Debounce::new(Duration::ZERO))
            .is_err()
    );
    assert!(
        register()
            .with(Perpetual::every(Duration::from_secs(1)))
            .try_with(Cron::new("0 * * * *").unwrap().manual())
            .is_err()
    );
    assert!(
        worker(&docket)
            .with(Retry::forever())
            .try_with(Retry::forever())
            .is_err()
    );
}

struct ReplaceError;

impl Behavior<Noop> for ReplaceError {
    fn attach(self, hooks: &mut Hooks<'_, Noop>) {
        hooks.runtime(self);
    }
}

impl Runtime for ReplaceError {
    async fn run<'a>(&'a self, _: &'a Context, task: TaskFuture<'a>) -> Outcome {
        task.await
            .map_err(|_| -> BoxError { "a different error".into() })
    }
}

#[tokio::test]
async fn a_runtime_can_replace_a_handlers_error() {
    let docket = docket().await;
    docket
        .register(|_, _: Noop| async { Err(std::io::Error::other("original")) })
        .with(ReplaceError);
    let execution = docket.add(Noop).await.unwrap();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(status.error.as_deref(), Some("a different error"));
    assert_eq!(status.error_type, None);
}

#[tokio::test]
#[should_panic(expected = "duplicate failure hook")]
async fn a_registration_panics_on_conflicting_hooks() {
    docket()
        .await
        .register(check)
        .with(Retry::forever())
        .with(Retry::forever());
}

#[tokio::test]
#[should_panic(expected = "duplicate failure hook")]
async fn a_worker_panics_on_conflicting_hooks() {
    let _ = worker(&docket().await)
        .with(Retry::forever())
        .with(Retry::forever());
}
