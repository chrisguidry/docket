//! `result()` of a run that has already ended, which reads the run's state
//! and output while its subscription opens.

use std::time::Duration;

use docket::Docket;
use redis::AsyncCommands;
use rstest::rstest;

use crate::support::{Echo, docket, docket_through, proxy, within, worker};
use crate::undecodable::{PICKLED, docket_key};

/// How a run ends before anyone asks for its result.
#[derive(Clone, Copy)]
enum Ending {
    Completed,
    Failed,
    Cancelled,
}

/// A run of `Echo` with the key `key`, ended as `ending`.  "fail" fails.
async fn ended(docket: &Docket, key: &str, ending: Ending) -> docket::Execution<String> {
    docket.register(|_ctx, args: Echo| async move {
        match args.text.as_str() {
            "fail" => Err(std::io::Error::other("broke")),
            _ => Ok(args.text),
        }
    });
    let text = match ending {
        Ending::Failed => "fail",
        Ending::Completed | Ending::Cancelled => "done",
    };
    let call = docket.add(Echo::new(text)).key(key);
    let execution = match ending {
        Ending::Cancelled => call.after(Duration::from_secs(60)).await.unwrap(),
        Ending::Completed | Ending::Failed => call.await.unwrap(),
    };
    if matches!(ending, Ending::Cancelled) {
        docket.cancel(key).await.unwrap();
    }
    within(10, worker(docket).run_until_finished())
        .await
        .unwrap();
    execution
}

/// What `result()` returned, as text.
fn outcome(result: docket::Result<String>) -> String {
    result.unwrap_or_else(|error| error.to_string())
}

/// A run that has ended returns its result without waiting for a
/// subscription, so it returns while every SUBSCRIBE fails, even when the
/// failure comes before the read.  The proxy that fails them stands in front
/// of one server, so this runs on `redis://` URLs only.
#[rstest]
#[case::completed(Ending::Completed, "done")]
#[case::failed(Ending::Failed, "task k failed: broke")]
#[case::cancelled(Ending::Cancelled, "task k was cancelled")]
#[tokio::test]
async fn an_ended_run_returns_its_result_while_subscriptions_fail(
    #[case] ending: Ending,
    #[case] expected: &str,
) {
    let Some(proxy) = proxy().await else { return };
    let docket = docket_through(&proxy).await;
    let execution = ended(&docket, "k", ending).await;

    proxy.fail("SUBSCRIBE", 100);
    proxy.hold("GET");
    let waiting = tokio::spawn(async move { execution.result().await });
    within(10, async {
        while proxy.count("SUBSCRIBE") == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    proxy.release();

    assert_eq!(outcome(within(10, waiting).await.unwrap()), expected);
}

/// A results key that holds another type, which only something other than
/// docket writes, fails only the result of a completed run, whose output
/// docket reads from it.
#[rstest]
#[case::failed(Ending::Failed, "task k failed: broke")]
#[case::cancelled(Ending::Cancelled, "task k was cancelled")]
#[case::completed(
    Ending::Completed,
    "\"WRONGTYPE\": Operation against a key holding the wrong kind of value"
)]
#[tokio::test]
async fn a_results_key_of_another_type_fails_only_a_completed_run(
    #[case] ending: Ending,
    #[case] expected: &str,
) {
    let docket = docket().await;
    let execution = ended(&docket, "k", ending).await;
    let mut redis = docket.redis().await.unwrap();
    let results = docket_key(&docket, "results:k");
    let _: () = redis.del(&results).await.unwrap();
    let _: () = redis.hset(&results, "field", "a hash").await.unwrap();

    assert_eq!(outcome(within(10, execution.result()).await), expected);
}

/// How a test damages a run's progress record.
#[derive(Clone, Copy)]
enum Damage {
    /// A field whose value is not UTF-8 text.
    NotText,
    /// A key of another type.
    AnotherType,
}

/// A run whose progress record can't be read fails `result()` with the error
/// that `subscribe()` reports, whether or not the run has ended.
#[rstest]
#[tokio::test]
async fn an_unreadable_progress_record_fails_the_result_of_an_ended_run(
    #[values(Ending::Completed, Ending::Failed, Ending::Cancelled)] ending: Ending,
    #[values(Damage::NotText, Damage::AnotherType)] damage: Damage,
) {
    let docket = docket().await;
    let execution = ended(&docket, "k", ending).await;
    let mut redis = docket.redis().await.unwrap();
    let progress = docket_key(&docket, "progress:k");
    let _: () = redis.del(&progress).await.unwrap();
    let _: () = match damage {
        Damage::NotText => redis.hset(&progress, "message", PICKLED).await.unwrap(),
        Damage::AnotherType => redis.set(&progress, "a string").await.unwrap(),
    };
    let reported = execution.subscribe().await.err().unwrap().to_string();

    assert_eq!(outcome(within(10, execution.result()).await), reported);
}

/// A run that has not ended waits for its end while its results key holds
/// another type, because only the end of the run writes that key.
#[tokio::test]
async fn a_waiting_result_is_not_failed_by_a_results_key_of_another_type() {
    let docket = docket().await;
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let execution = docket
        .add(Echo::new("later"))
        .key("k")
        .after(Duration::from_millis(200))
        .await
        .unwrap();
    let mut redis = docket.redis().await.unwrap();
    let results = docket_key(&docket, "results:k");
    let _: () = redis.hset(&results, "field", "a hash").await.unwrap();

    let waiting = tokio::spawn(async move { execution.result().await });
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(within(10, waiting).await.unwrap().unwrap(), "later");
}

/// A first read that fails decides nothing: the run waits on its events as
/// it would without that read.
#[tokio::test]
async fn a_result_waits_on_its_events_when_the_first_read_fails() {
    let Some(proxy) = proxy().await else { return };
    let docket = docket_through(&proxy).await;
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let execution = docket
        .add(Echo::new("later"))
        .after(Duration::from_millis(200))
        .await
        .unwrap();

    proxy.cut_reply("GET");
    let waiting = tokio::spawn(async move { execution.result().await });
    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(within(10, waiting).await.unwrap().unwrap(), "later");
}
