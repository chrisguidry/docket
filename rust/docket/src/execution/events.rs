//! Following a run's state and progress events over pub/sub.

use std::collections::{HashMap, VecDeque};
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::future::{BoxFuture, OptionFuture};
use futures::{Stream, StreamExt, stream};
use redis::{Msg, Value};
use serde::Deserialize;
use tokio::time::{Instant, Interval, MissedTickBehavior};

use super::{State, Status, progress, runs_text};
use crate::Timestamp;
use crate::connection::{Subscription, Topics, Unneeded, with_slots};
use crate::docket::Docket;
use crate::error::{Error, Result};

/// One change to a run.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub enum Event {
    /// The run's state changed.
    State(StateEvent),
    /// The run reported progress.
    Progress(ProgressEvent),
}

/// A run's new state.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[non_exhaustive]
pub struct StateEvent {
    /// The new state.
    #[serde(deserialize_with = "state")]
    pub state: State,
    /// When the task is due, for a scheduled or queued task.
    #[serde(default, deserialize_with = "time")]
    pub when: Option<Timestamp>,
    /// The worker running the task.
    #[serde(default)]
    pub worker: Option<String>,
    /// When the worker started it.
    #[serde(default, deserialize_with = "time")]
    pub started_at: Option<Timestamp>,
    /// When it ended.
    #[serde(default, deserialize_with = "time")]
    pub completed_at: Option<Timestamp>,
    /// Why it failed.
    #[serde(default)]
    pub error: Option<String>,
    /// The error type a worker recorded for a failure.
    #[serde(default)]
    pub error_type: Option<String>,
}

/// A run's progress.
#[derive(Clone, Debug, PartialEq, Deserialize)]
#[non_exhaustive]
pub struct ProgressEvent {
    /// How far the task has come, or `None` before it starts.
    pub current: Option<i64>,
    /// Where it is going.
    pub total: i64,
    /// What it says it is doing.
    #[serde(default)]
    pub message: Option<String>,
    /// When it last reported.
    #[serde(default, deserialize_with = "time")]
    pub updated_at: Option<Timestamp>,
}

fn state<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<State, D::Error> {
    let text = String::deserialize(deserializer)?;
    State::parse(&text).ok_or_else(|| serde::de::Error::custom(format!("{text} is not a state")))
}

fn time<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Timestamp>, D::Error> {
    Ok(Option::<String>::deserialize(deserializer)?.and_then(|text| crate::wire::parse_iso(&text)))
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "lowercase")]
enum Payload {
    State(StateEvent),
    Progress(ProgressEvent),
}

/// A run's events.  It ends only when Redis drops the subscription.
pub struct Events {
    inner: Pin<Box<dyn Stream<Item = Result<Event>> + Send>>,
}

impl Stream for Events {
    type Item = Result<Event>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

/// What Redis holds about a run: its state, and its progress.
type Saved = (HashMap<Vec<u8>, Vec<u8>>, HashMap<String, String>);

/// What a cluster subscription logs when it could not move to the slot's new
/// primary.
const NOT_MOVED: &str =
    "A subscription to a run's events could not move to the docket's new primary";

/// Follows the run of `key`.  A caller that can drop this before it finishes,
/// because it no longer needs the events, sets `unneeded` first.
///
/// On a cluster, the events check the slot's primary once every heartbeat
/// interval while they are open, and move to a new one, because the old
/// primary can leave the cluster and run on, and it relays nothing from then
/// on.
pub(super) async fn subscribe(docket: &Docket, key: &str, unneeded: &Unneeded) -> Result<Events> {
    let (pubsub, initial) = open(docket, key, Some(unneeded)).await?;
    let messages = if docket.backend().is_cluster() {
        follow(docket.clone(), key.to_owned(), pubsub).boxed()
    } else {
        pubsub.map(|message| decode(&message)).boxed()
    };
    Ok(Events {
        inner: Box::pin(stream::iter(initial).chain(messages)),
    })
}

/// Subscribes to the run of `key`, and reads its state and progress once the
/// subscription is confirmed.  With `unneeded`, the subscription can open on
/// the URL's address when the slot's primary does not answer; without it, it
/// opens only on the primary.
async fn open(
    docket: &Docket,
    key: &str,
    unneeded: Option<&Unneeded>,
) -> Result<(Subscription, Vec<Result<Event>>)> {
    let keys = docket.keys();
    let topics = Topics::Channels(vec![keys.state(key), keys.progress(key)]);
    // At most two rounds: the second follows a slot that moved, and doesn't
    // check again.
    let mut check = true;
    let (pubsub, (runs, progress)) = loop {
        let pubsub = match unneeded {
            Some(unneeded) => {
                let opening = docket
                    .backend()
                    .subscribe_unless(topics.clone(), unneeded.clone());
                opening.await?
            }
            None => docket.backend().subscribe_on_owner(topics.clone()).await?,
        };
        // Reading after the subscription is confirmed means no change can fall
        // between the read and the first message.
        let mut read = redis::pipe();
        read.hgetall(keys.runs(key)).hgetall(keys.progress(key));
        let ask = check && pubsub.has_unconfirmed_owner();
        let (saved, slots): (Saved, _) = with_slots(read, &mut docket.handle(), ask).await?;
        if !slots.is_some_and(|slots| pubsub.moved(slots)) {
            break (pubsub, saved);
        }
        check = false;
    };
    let mut initial = Vec::new();
    if let Some(status) = Status::from_hash(&runs_text(runs)?) {
        initial.push(Ok(Event::State(StateEvent {
            state: status.state,
            when: status.when,
            worker: status.worker,
            started_at: status.started_at,
            completed_at: status.completed_at,
            error: status.error,
            error_type: status.error_type,
        })));
    }
    let snapshot = progress::snapshot(&progress);
    initial.push(Ok(Event::Progress(ProgressEvent {
        current: snapshot.current,
        total: snapshot.total,
        message: snapshot.message,
        updated_at: snapshot.updated_at,
    })));
    Ok((pubsub, initial))
}

fn decode(message: &Msg) -> Result<Event> {
    let payload: String = message.get_payload().map_err(Error::from)?;
    Ok(match serde_json::from_str::<Payload>(&payload)? {
        Payload::State(event) => Event::State(event),
        Payload::Progress(event) => Event::Progress(event),
    })
}

/// The shortest interval between two checks of the slot's primary, so that a
/// heartbeat interval of zero doesn't check without pause.
const SHORTEST_CHECK: Duration = Duration::from_millis(10);

/// A cluster subscription's events, and its checks of the slot's primary.
struct Following {
    docket: Docket,
    key: String,
    pubsub: Subscription,
    checks: Interval,
    /// The check or the move under way, if any.
    work: Option<BoxFuture<'static, Work>>,
    /// The state and progress read when the subscription moved, which come
    /// before its messages.
    moved: VecDeque<Result<Event>>,
    /// The new primary that the last failed move warned about.
    warned: Option<String>,
}

/// What a check or a move found.
enum Work {
    /// The `CLUSTER SLOTS` reply of the node serving the docket's keys, or
    /// `None` when the check failed.
    Checked(Option<Value>),
    /// A subscription on the primary with this ID, with the state and progress
    /// read once it was confirmed.
    Moved(String, Result<(Subscription, Vec<Result<Event>>)>),
}

/// The events of `pubsub`, which moves to the slot's new primary when a check
/// finds one.  The stream ends when Redis drops the subscription.
fn follow(
    docket: Docket,
    key: String,
    pubsub: Subscription,
) -> impl Stream<Item = Result<Event>> + Send {
    let period = docket.settings().heartbeat_interval.max(SHORTEST_CHECK);
    let mut checks = tokio::time::interval_at(Instant::now() + period, period);
    checks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let following = Following {
        docket,
        key,
        pubsub,
        checks,
        work: None,
        moved: VecDeque::new(),
        warned: None,
    };
    stream::unfold(following, |mut following| async move {
        loop {
            if let Some(event) = following.moved.pop_front() {
                return Some((event, following));
            }
            // The old subscription delivers while a check or a move is under
            // way, so one that hangs holds up no message.
            tokio::select! {
                biased;
                message = following.pubsub.next() => {
                    let event = decode(&message?);
                    return Some((event, following));
                }
                Some(done) = OptionFuture::from(following.work.as_mut()) => {
                    following.work = None;
                    following.finish(done);
                }
                _ = following.checks.tick(), if following.work.is_none() => following.check(),
            }
        }
    })
}

impl Following {
    /// Starts a check of the slot's primary, unless another check confirmed
    /// within the last second that the subscription is open there.  A keyed
    /// command asks the node that serves the docket's keys, because the old
    /// primary still answers on the subscription's own connection.
    fn check(&mut self) {
        if self.pubsub.is_confirmed() {
            return;
        }
        let docket = self.docket.clone();
        let mut read = redis::pipe();
        read.exists(docket.keys().runs(&self.key));
        self.work = Some(Box::pin(async move {
            let checked = with_slots::<(bool,)>(read, &mut docket.handle(), true).await;
            Work::Checked(checked.ok().and_then(|(_, slots)| slots))
        }));
    }

    /// Starts a move when a check found the subscription is not open on the
    /// slot's primary: the slot has a new one, or the subscription opened on
    /// the URL's address.  Switches to the new subscription once it is open.
    ///
    /// The new subscription reads the run's state and progress once it is
    /// confirmed, so a change that only the old one would have heard is in
    /// that read.  When it does not open, the old one stays, the next check
    /// tries again, and only the first failure for each primary warns.
    fn finish(&mut self, done: Work) {
        match done {
            Work::Checked(slots) => {
                if let Some(owner) = slots.and_then(|slots| self.pubsub.left_owner(slots)) {
                    let (docket, key) = (self.docket.clone(), self.key.clone());
                    self.work = Some(Box::pin(async move {
                        let opened = open(&docket, &key, None).await;
                        Work::Moved(owner, opened)
                    }));
                }
            }
            Work::Moved(_, Ok((next, initial))) => {
                self.pubsub = next;
                self.moved.extend(initial);
            }
            Work::Moved(owner, Err(error)) => {
                if self.warned.as_ref() != Some(&owner) {
                    tracing::warn!(%error, %owner, key = %self.key, NOT_MOVED);
                    self.warned = Some(owner);
                }
            }
        }
    }
}
