use std::marker::PhantomData;
use std::time::Duration;

use rstest::rstest;
use serde::{Deserialize, Serialize};

use super::{
    AdmissionBlocked, Admitted, Behavior, ConcurrencyLimit, Cooldown, Debounce, ErasedHooks, Hooks,
    NotAdmitted, RateLimit,
};
use crate::context::Context;
use crate::docket::Docket;
use crate::scripts;
use crate::wire::millis;

#[derive(Serialize, Deserialize, docket_rs_macros::Task)]
#[task(name = "noop", crate = crate)]
pub(super) struct Noop;

/// A docket whose Redis refuses every connection.
pub(super) async fn unreachable() -> Docket {
    Docket::connect("unreachable", "redis://127.0.0.1:1/0")
        .await
        .unwrap()
}

pub(super) use crate::telemetry::tests::Logs;

/// A docket on an in-process Redis of its own.
pub(super) async fn memory() -> Docket {
    Docket::connect("memory", format!("memory://{}", uuid::Uuid::now_v7()))
        .await
        .unwrap()
}

/// The context of a first delivery of the noop task under `key`.  Its
/// redelivery timeout is the default five minutes, so a concurrency slot that
/// it holds does not go stale while a test runs on a slow machine.
pub(super) fn context(docket: &Docket, key: &str) -> Context {
    Context::for_tests(docket, key, "noop")
}

pub(super) type Attach = fn(&mut Hooks<'_, Noop>);

/// Runs the one admission hook that `attach` gives a task.
pub(super) async fn admit(attach: Attach, ctx: Context) -> Result<Admitted, NotAdmitted> {
    let mut erased = ErasedHooks::default();
    attach(&mut Hooks {
        erased: &mut erased,
        task: PhantomData,
    });
    erased.admissions[0](ctx).await
}

/// The block that an admission hook answered with.
pub(super) fn blocked(admitted: Result<Admitted, NotAdmitted>) -> AdmissionBlocked {
    match admitted {
        Err(NotAdmitted::Blocked(blocked)) => blocked,
        Err(NotAdmitted::Failed(error)) => panic!("the admission failed: {error}"),
        Ok(_) => panic!("the task was admitted"),
    }
}

/// The error of an admission hook that could not decide.
pub(super) fn failed(admitted: Result<Admitted, NotAdmitted>) -> String {
    match admitted {
        Err(NotAdmitted::Failed(error)) => error.to_string(),
        Err(NotAdmitted::Blocked(blocked)) => panic!("the admission blocked: {blocked}"),
        Ok(_) => panic!("the task was admitted"),
    }
}

#[rstest]
#[case::concurrency(|hooks: &mut Hooks<'_, Noop>| ConcurrencyLimit::new(1).attach(hooks), "taking a concurrency slot failed")]
#[case::cooldown(|hooks: &mut Hooks<'_, Noop>| Cooldown::new(Duration::from_secs(1)).attach(hooks), "checking the cooldown failed")]
#[case::debounce(|hooks: &mut Hooks<'_, Noop>| Debounce::new(Duration::from_secs(1)).attach(hooks), "debouncing failed")]
#[case::rate_limit(|hooks: &mut Hooks<'_, Noop>| RateLimit::new(1).attach(hooks), "checking the rate limit failed")]
#[tokio::test]
async fn an_unreachable_redis_fails_the_task(#[case] attach: Attach, #[case] reason: &str) {
    let docket = unreachable().await;
    let error = failed(admit(attach, context(&docket, "a")).await);
    assert!(error.starts_with(reason), "{error}");
}

#[tokio::test]
async fn a_concurrency_limit_on_a_missing_field_fails_the_task() {
    let docket = unreachable().await;
    let attach: Attach = |hooks| ConcurrencyLimit::per_field("customer", 1).attach(hooks);
    let error = failed(admit(attach, context(&docket, "a")).await);
    assert_eq!(
        error,
        "the noop task's arguments have no customer field to limit by"
    );
}

/// A missing field counts as `null`, as an omitted argument counts as its
/// default `None` in pydocket, so the first call holds the limit for the
/// second.
#[rstest]
#[case::cooldown(|hooks: &mut Hooks<'_, Noop>| Cooldown::per_field("customer", Duration::from_secs(60)).attach(hooks))]
#[case::debounce(|hooks: &mut Hooks<'_, Noop>| Debounce::per_field("customer", Duration::from_secs(60)).scope("tests").attach(hooks))]
#[case::rate_limit(|hooks: &mut Hooks<'_, Noop>| RateLimit::per_field("customer", 1).attach(hooks))]
#[tokio::test]
async fn a_limit_on_a_missing_field_counts_it_as_null(#[case] attach: Attach) {
    let docket = memory().await;

    let first = admit(attach, context(&docket, "a")).await;
    let second = admit(attach, context(&docket, "b")).await;

    assert!(!matches!(first, Err(NotAdmitted::Failed(_))));
    blocked(second);
}

#[tokio::test]
async fn a_cooldown_admits_one_call_and_drops_the_next() {
    let docket = memory().await;
    let attach: Attach = |hooks| Cooldown::new(Duration::from_secs(60)).attach(hooks);

    let first = admit(attach, context(&docket, "a")).await;
    let second = blocked(admit(attach, context(&docket, "b")).await);

    assert!(first.is_ok());
    assert_eq!(second.reason(), "the task is cooling down");
    assert!(!second.reschedule);
}

#[tokio::test]
async fn debounce_holds_the_first_call_drops_rivals_and_then_runs_it() {
    let docket = memory().await;
    let attach: Attach = |hooks| Debounce::new(Duration::from_millis(100)).attach(hooks);

    let waiting = blocked(admit(attach, context(&docket, "a")).await);
    let rival = blocked(admit(attach, context(&docket, "b")).await);
    // The first call runs once no call has come for the settle time.
    tokio::time::sleep(Duration::from_millis(110)).await;
    let settled = admit(attach, context(&docket, "a")).await;

    assert_eq!(waiting.reason(), "waiting for calls to settle");
    assert_eq!(waiting.retry_delay, Some(Duration::from_millis(100)));
    assert_eq!(rival.reason(), "a newer call is settling");
    assert!(!rival.reschedule);
    assert!(settled.is_ok());
}

/// Once a scope's keys expire it remembers nothing, so a call under the old
/// winner's key is a new call and waits out its settle.
#[tokio::test]
async fn debounce_treats_a_reused_key_as_new_once_its_keys_expire() {
    let docket = memory().await;
    let call = || {
        scripts::Debounce {
            winner_key: "winner:{scope}".to_owned(),
            seen_key: "last_seen:{scope}".to_owned(),
            execution_key: "customer-1".to_owned(),
            settle_ms: 10,
            now_ms: millis(docket.now()),
            ttl_ms: 100,
        }
        .call()
    };

    let _: (i64, i64) = super::run_script(&docket, &call()).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let reused: (i64, i64) = super::run_script(&docket, &call()).await.unwrap();

    assert_eq!(reused, (2, 10));
}

/// Nine settles reach a 250 ms pass from 28 ms up, and a 1 s pass from
/// 112 ms up.
#[rstest]
#[case(25, 250, 1025)]
#[case(27, 250, 1027)]
#[case(28, 250, 280)]
#[case(200, 250, 2000)]
#[case(5000, 250, 50000)]
#[case(111, 1000, 4111)]
#[case(112, 1000, 1120)]
#[case(200, 1000, 2000)]
#[case(i64::MAX, 250, i64::MAX)]
#[case(1, u64::MAX, i64::MAX)]
fn debounce_keys_last_ten_settles_unless_that_is_shorter_than_a_pass(
    #[case] settle_ms: i64,
    #[case] resolution_ms: u64,
    #[case] expected: i64,
) {
    let resolution = Duration::from_millis(resolution_ms);
    assert_eq!(super::debounce::ttl_ms(settle_ms, resolution), expected);
}

#[rstest]
#[case::waits(|hooks: &mut Hooks<'_, Noop>| RateLimit::new(1).attach(hooks), true)]
#[case::drops(|hooks: &mut Hooks<'_, Noop>| RateLimit::new(1).drop_excess().attach(hooks), false)]
#[tokio::test]
async fn a_rate_limit_admits_up_to_its_limit(#[case] attach: Attach, #[case] reschedule: bool) {
    let docket = memory().await;

    let first = admit(attach, context(&docket, "a")).await;
    let second = blocked(admit(attach, context(&docket, "b")).await);

    assert!(first.is_ok());
    assert_eq!(second.reason(), "the rate limit is reached");
    assert_eq!(second.reschedule, reschedule);
}

/// Two runs of one key admitted in the same millisecond are two entries in
/// the window, not one admission sent twice.
#[tokio::test]
async fn two_admissions_of_one_key_in_one_millisecond_count_twice() {
    let docket = memory().await;
    let limit = RateLimit::new(1);
    let ctx = context(&docket, "k");
    let (first, _) = limit.count(&ctx, "limited", 1_000_000);
    let (second, _) = limit.count(&ctx, "limited", 1_000_000);

    let first: (i64, i64) = super::run_script(&docket, &first).await.unwrap();
    let second: (i64, i64) = super::run_script(&docket, &second).await.unwrap();

    assert_eq!((first.0, second.0), (1, 2));
}
