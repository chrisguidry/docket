use std::sync::{Arc, Mutex};

use crate::support::{Noop, docket, within, worker};
use docket::Timestamp;

/// The worker's name and the due time a handler saw.
type Seen = (String, Timestamp);

#[tokio::test]
async fn a_handler_knows_its_worker_and_when_it_was_due() {
    let docket = docket().await;
    let seen: Arc<Mutex<Option<Seen>>> = Arc::default();
    let recorded = Arc::clone(&seen);
    docket.register(move |ctx: docket::Context, _: Noop| {
        *recorded.lock().unwrap() = Some((ctx.worker().to_owned(), ctx.when()));
        async { Ok::<_, std::io::Error>(()) }
    });
    let execution = docket.add(Noop).await.unwrap();

    within(10, worker(&docket).name("the-worker").run_until_finished())
        .await
        .unwrap();

    // Messages carry times to the microsecond.
    let expected = Some((
        "the-worker".to_owned(),
        Timestamp::from_unix_micros(execution.when().as_unix_micros()).unwrap(),
    ));
    assert_eq!(*seen.lock().unwrap(), expected);
}

#[tokio::test]
async fn a_handler_sees_its_attempt_policy_progress_and_replacement() {
    use crate::support::Echo;
    use docket::{Context, Retry};
    use std::time::Duration;

    let docket = docket().await;
    docket
        .register(|ctx: Context, _: Echo| async move {
            let run = ctx.docket().execution(ctx.key()).await?.unwrap();
            assert!(!ctx.redelivered());
            assert_eq!(run.args(), serde_json::json!({"text":"first"}));
            assert_eq!(run.attempt(), 1);
            assert_eq!(run.generation(), ctx.generation());
            assert_eq!(run.result_key(), None);
            assert!(!ctx.is_superseded().await?);
            let retry = ctx.retry().unwrap();
            assert_eq!(retry.attempts, Some(1));
            assert_eq!(retry.delay, Duration::from_secs(2));
            ctx.progress().set_total(3).await?;
            ctx.progress().set_message(Some("writing")).await?;
            ctx.progress().increment(2).await?;
            let report = ctx.progress().snapshot().await?;
            assert_eq!(report.total, 3);
            assert_eq!(report.current, Some(2));
            assert_eq!(report.message.as_deref(), Some("writing"));

            ctx.docket()
                .replace(Noop, ctx.key(), Timestamp::now())
                .await?;
            assert!(ctx.is_superseded().await?);
            assert!(run.is_superseded().await?);
            Ok::<_, docket::Error>("stale".to_owned())
        })
        .with(Retry::attempts(1).delay(Duration::from_secs(2)));
    docket.register(|_, _: Noop| async { Ok::<_, std::io::Error>(()) });
    let added = docket.add(Echo::new("first")).await.unwrap();
    assert!(!added.is_superseded().await.unwrap());
    within(10, worker(&docket).concurrency(1).run_until_finished())
        .await
        .unwrap();

    let run = docket.execution(added.key()).await.unwrap().unwrap();
    assert_eq!(run.result_key(), Some(added.key()));
    assert_eq!(run.function(), <Noop as docket::Task>::NAME);
    assert_eq!(run.generation(), 2);
}

#[tokio::test]
async fn a_handler_sees_exponential_backoff_on_its_current_attempt() {
    let docket = docket().await;
    docket
        .register(|ctx: docket::Context, _: Noop| async move {
            assert_eq!(
                ctx.retry().unwrap().delay,
                std::time::Duration::from_secs(1)
            );
            Ok::<_, std::io::Error>(())
        })
        .with(docket::ExponentialRetry::attempts(1));
    let run = docket.add(Noop).await.unwrap();
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();
    run.result().await.unwrap();
}

#[tokio::test]
async fn a_generation_check_reports_an_unreadable_generation() {
    use redis::AsyncCommands;
    let docket = docket().await;
    let added = docket.add(Noop).await.unwrap();
    let run = docket.execution(added.key()).await.unwrap().unwrap();
    let key = crate::undecodable::docket_key(&docket, &format!("runs:{}", added.key()));
    let () = docket
        .redis()
        .await
        .unwrap()
        .hset(key, "generation", "unknown")
        .await
        .unwrap();
    assert!(run.is_superseded().await.is_err());
}
