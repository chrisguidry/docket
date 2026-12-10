//! docket under the ACL users that `docs/production.md` gives.

use std::sync::Arc;
use std::time::Duration;

use docket::{Cooldown, Debounce, Docket, Event, RateLimit, Registration, State};
use futures::StreamExt;
use rstest::rstest;
use tokio::sync::Notify;

use crate::credentials::nodes;
use crate::support::{Echo, Noop, within, worker};

/// The docs name each example's docket, user, and password.
const NAME: &str = "orders";
const USER: &str = "docket-user";
const PASSWORD: &str = "secure-password";

#[derive(Clone, Copy)]
enum Commands {
    All,
    OnlyRequired,
}

/// The comment above the docs' example for the server at `url`.
fn title(commands: Commands, url: &str) -> &'static str {
    let scheme = url.split("://").next().unwrap();
    match (commands, scheme) {
        (Commands::All, "redis+cluster") => "# All commands (cluster)",
        (Commands::All, _) => "# All commands (standalone and Sentinel)",
        (Commands::OnlyRequired, "redis+cluster") => "# Only the required commands (cluster)",
        (Commands::OnlyRequired, "redis+sentinel") => "# Only the required commands (Sentinel)",
        (Commands::OnlyRequired, _) => "# Only the required commands (standalone)",
    }
}

/// The rules of the `ACL SETUSER` under `title` in the docs.
fn documented(title: &str) -> String {
    let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/production.md");
    let docs = std::fs::read_to_string(path).unwrap().replace('\r', "");
    let example = format!("{title}\nACL SETUSER {USER} ");
    let (_, rules) = docs
        .split_once(&example)
        .unwrap_or_else(|| panic!("{path} has no ACL SETUSER {USER} under {title:?}"));
    let rules = rules.replace("\\\n", " ");
    let rules = rules.lines().next().unwrap();
    assert!(rules.contains(NAME), "{title:?} names no docket {NAME:?}");
    rules.to_owned()
}

/// The suite's server as `name`, in database 1 where the server has more than
/// one, which takes a SELECT.
fn url_for(name: &str, suite: &str) -> String {
    let (scheme, rest) = suite.split_once("://").unwrap();
    let host = rest.rsplit('@').next().unwrap();
    let server = match scheme {
        "redis+cluster" => host.to_owned(),
        "redis+sentinel" => format!("{host}/1"),
        _ => format!("{}/1", host.split('/').next().unwrap()),
    };
    format!("{scheme}://{name}:{PASSWORD}@{server}")
}

/// A docket of the test's own, as a user that the docs' example makes on
/// every node of the suite's server, or `None` on `memory://`, which has no
/// users.
async fn docket_as_documented(commands: Commands) -> Option<Docket> {
    let suite = std::env::var("DOCKET_TEST_URL")
        .ok()
        .filter(|url| !url.is_empty())?;
    let name = format!("docket-test-{}", uuid::Uuid::now_v7());
    let rules = documented(title(commands, &suite)).replace(NAME, &name);
    for mut node in nodes(&suite).await {
        redis::cmd("ACL")
            .arg("SETUSER")
            .arg(&name)
            .arg(rules.split_whitespace().collect::<Vec<_>>())
            .query_async::<()>(&mut node)
            .await
            .unwrap();
    }
    let url = url_for(&name, &suite);
    Some(Docket::connect(name, url).await.unwrap())
}

#[rstest]
#[case::all_commands(Commands::All)]
#[case::only_required_commands(Commands::OnlyRequired)]
#[tokio::test]
async fn a_documented_user_runs_a_task_and_follows_it(#[case] commands: Commands) {
    let Some(docket) = docket_as_documented(commands).await else {
        return;
    };
    docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) });
    let execution = docket.add(Echo::new("permitted")).await.unwrap();
    let events = execution.subscribe().await.unwrap();
    let running = tokio::spawn(worker(&docket).run_forever());

    assert_eq!(within(10, execution.result()).await.unwrap(), "permitted");
    let completed = events.any(async |event| {
        matches!(event.unwrap(), Event::State(state) if state.state == State::Completed)
    });
    assert!(within(10, completed).await);
    running.abort();
}

#[rstest]
#[case::all_commands(Commands::All)]
#[case::only_required_commands(Commands::OnlyRequired)]
#[tokio::test]
async fn a_documented_user_cancels_a_running_task(#[case] commands: Commands) {
    let Some(docket) = docket_as_documented(commands).await else {
        return;
    };
    let started = Arc::new(Notify::new());
    let signal = Arc::clone(&started);
    docket.register(move |_ctx, _: Noop| {
        signal.notify_one();
        std::future::pending::<Result<(), std::io::Error>>()
    });
    let execution = docket.add(Noop).await.unwrap();
    let running = tokio::spawn(worker(&docket).run_until_finished());
    within(10, started.notified()).await;

    docket.cancel(execution.key()).await.unwrap();

    let finished = tokio::time::timeout(Duration::from_secs(10), running).await;
    assert!(finished.is_ok(), "the cancelled task still runs");
    let status = execution.status().await.unwrap().unwrap();
    assert_eq!(status.state, State::Cancelled);
}

/// On a cluster, these keep their keys outside the docket's hash tag.
#[rstest]
#[case::rate_limit(|task: Registration<Echo>| drop(task.with(RateLimit::new(1).per(Duration::from_secs(1)))))]
#[case::cooldown(|task: Registration<Echo>| drop(task.with(Cooldown::new(Duration::from_secs(1)))))]
#[case::debounce(|task: Registration<Echo>| drop(task.with(Debounce::new(Duration::from_millis(200)))))]
#[tokio::test]
async fn a_documented_user_runs_a_task_with_an_admission_control(
    #[case] attach: fn(Registration<Echo>),
    #[values(Commands::All, Commands::OnlyRequired)] commands: Commands,
) {
    let Some(docket) = docket_as_documented(commands).await else {
        return;
    };
    attach(docket.register(|_ctx, args: Echo| async move { Ok::<_, std::io::Error>(args.text) }));
    let execution = docket.add(Echo::new("admitted")).await.unwrap();

    within(10, worker(&docket).run_until_finished())
        .await
        .unwrap();

    assert_eq!(execution.result().await.unwrap(), "admitted");
}
