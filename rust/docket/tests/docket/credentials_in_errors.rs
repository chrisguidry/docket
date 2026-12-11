//! Errors from a server without HELLO, which repeats the arguments of the
//! `HELLO 3 AUTH` that docket sends, and those are the credentials.

use docket::Docket;
use futures::future::BoxFuture;

use crate::credentials::split;
use crate::logs::Logs;
use crate::support::{Echo, proxy, within, worker};

/// With a credentials provider, the cancellation listener's subscription
/// speaks RESP3.
#[rstest::rstest]
#[case::redis_7_and_later("'3' 'AUTH' 'bob' 'hunter2' ")]
#[case::redis_6("`3`, `AUTH`, `bob`, `hunter2`, ")]
#[tokio::test]
async fn the_cancel_listener_logs_no_credentials_that_redis_repeats(#[case] arguments: &str) {
    let (logs, _guard) = Logs::capture();
    let Some(proxy) = proxy().await else { return };
    let (url, provider) = split(&proxy.url());
    let error = format!("ERR unknown command 'HELLO', with args beginning with: {arguments}");
    proxy.always_fail_with("HELLO", &error);
    let docket = Docket::builder(format!("docket-test-{}", uuid::Uuid::now_v7()), url)
        .credentials_provider(provider)
        .connect()
        .await
        .unwrap();

    let running = tokio::spawn(worker(&docket).run_forever());

    logs.wait_for("Redis error in cancellation listener, reconnecting... error=")
        .await;
    assert!(logs.contains("unknown command 'HELLO'"));
    assert!(!logs.contains("hunter2"));
    running.abort();
}

/// With a credentials provider, a subscription to a run's events speaks
/// RESP3.
#[rstest::rstest]
#[case::redis_7_and_later("'3' 'AUTH' 'bob' 'hunter2' ")]
#[case::redis_6("`3`, `AUTH`, `bob`, `hunter2`, ")]
#[tokio::test]
async fn a_refused_subscribe_gives_no_credentials_that_redis_repeats(#[case] arguments: &str) {
    let Some(proxy) = proxy().await else { return };
    let (url, provider) = split(&proxy.url());
    let error = format!("ERR unknown command 'HELLO', with args beginning with: {arguments}");
    proxy.always_fail_with("HELLO", &error);
    let docket = Docket::builder(format!("docket-test-{}", uuid::Uuid::now_v7()), url)
        .credentials_provider(provider)
        .connect()
        .await
        .unwrap();
    let execution = docket.add(Echo::new("refused")).await.unwrap();

    let error = within(10, execution.subscribe()).await.err().unwrap();

    assert!(
        error.to_string().contains("unknown command 'HELLO'"),
        "{error}"
    );
    assert!(!error.to_string().contains("hunter2"), "{error}");
}

type Use = fn(Docket) -> BoxFuture<'static, docket::Result<()>>;

fn snapshot(docket: Docket) -> BoxFuture<'static, docket::Result<()>> {
    Box::pin(async move { docket.snapshot().await.map(drop) })
}

fn application(docket: Docket) -> BoxFuture<'static, docket::Result<()>> {
    Box::pin(async move { docket.redis().await.map(drop) })
}

/// A URL can ask for RESP3, so every connection starts with `HELLO 3 AUTH`.
#[rstest::rstest]
#[case::own_commands(snapshot)]
#[case::an_applications_commands(application)]
#[tokio::test]
async fn a_refused_connection_gives_no_credentials_that_redis_repeats(#[case] using: Use) {
    let Some(proxy) = proxy().await else { return };
    let arguments = "'3' 'AUTH' 'bob' 'hunter2' ";
    let error = format!("ERR unknown command 'HELLO', with args beginning with: {arguments}");
    proxy.always_fail_with("HELLO", &error);
    let url = format!("{}?protocol=resp3", proxy.url());
    let docket = Docket::connect(format!("docket-test-{}", uuid::Uuid::now_v7()), url)
        .await
        .unwrap();

    let error = within(10, using(docket)).await.unwrap_err();

    assert!(
        error.to_string().contains("unknown command 'HELLO'"),
        "{error}"
    );
    assert!(!error.to_string().contains("hunter2"), "{error}");
}

/// A cluster client that reaches no node fails with an I/O error, which an
/// application can match on to retry.  Taking the credentials out of it must
/// not make it a server error.
#[tokio::test]
async fn a_refused_cluster_connection_stays_an_io_error() {
    let Some(proxy) = proxy().await else { return };
    let error =
        "ERR unknown command 'HELLO', with args beginning with: '3' 'AUTH' 'bob' 'hunter2' ";
    proxy.always_fail_with("HELLO", error);
    let url = proxy.url().replacen("redis://", "redis+cluster://", 1);
    let url = format!("{}?protocol=resp3", url.trim_end_matches("/0"));
    let connected = Docket::connect(format!("docket-test-{}", uuid::Uuid::now_v7()), url).await;
    let error = match connected {
        Ok(docket) => within(10, snapshot(docket)).await.unwrap_err(),
        Err(error) => error,
    };

    let docket::Error::Redis(error) = error else {
        panic!("{error}")
    };
    assert!(!error.to_string().contains("hunter2"), "{error}");
    assert!(error.is_io_error(), "{error}");
}
