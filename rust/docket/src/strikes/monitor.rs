use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use redis::streams::{StreamReadOptions, StreamReadReply};
use redis::{AsyncCommands, Value};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::{Condition, Operator, SharedStrikes, Strike};
use crate::connection::Backend;
use crate::telemetry::{self, Telemetry};

/// How long one read of the strike stream waits for a new instruction,
/// unless the response timeout is too short for it.
const BLOCK: Duration = Duration::from_secs(60);

/// How long the monitor waits before it tries Redis again.
const RETRY_DELAY: Duration = Duration::from_secs(1);

/// Follows a docket's strike stream and keeps its [`Strikes`](super::Strikes)
/// current.  It stops when it is dropped.
pub(crate) struct Monitor {
    task: JoinHandle<()>,
    loaded: watch::Receiver<bool>,
}

impl Monitor {
    pub fn start(
        backend: Arc<Backend>,
        stream: String,
        strikes: SharedStrikes,
        docket: String,
        telemetry: Arc<Telemetry>,
    ) -> Self {
        let (loaded_sender, loaded) = watch::channel(false);
        let follower = Follower {
            backend,
            stream,
            strikes,
            docket,
            telemetry,
            counted: HashMap::new(),
        };
        let task = tokio::spawn(follower.follow(loaded_sender));
        Self { task, loaded }
    }

    /// Waits until the monitor has read every strike that existed when it
    /// started.
    pub async fn loaded(&self) {
        let mut loaded = self.loaded.clone();
        // The sender lives as long as the monitor's task, which only ends
        // when the monitor is dropped, so the wait cannot fail first.
        let _ = loaded.wait_for(|loaded| *loaded).await;
    }
}

impl Drop for Monitor {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// What the monitor's task works with.
struct Follower {
    backend: Arc<Backend>,
    stream: String,
    strikes: SharedStrikes,
    docket: String,
    telemetry: Arc<Telemetry>,
    /// The rules that the in-effect metric counts now, by their encoding.
    counted: HashMap<Vec<(&'static str, String)>, Strike>,
}

impl Drop for Follower {
    fn drop(&mut self) {
        self.count_none();
    }
}

impl Follower {
    async fn follow(mut self, loaded: watch::Sender<bool>) {
        let mut last_id = "0-0".to_owned();
        let mut cluster_down = false;
        loop {
            if let Ok(mut connection) = self.backend.connect_after(cluster_down).await {
                let error = self.read(&mut connection, &mut last_id, &loaded).await;
                cluster_down = error.code() == Some("CLUSTERDOWN");
            }
            self.telemetry
                .metrics
                .redis_disruptions
                .add(1, &telemetry::docket_labels(&self.docket));
            tracing::warn!("Redis is unavailable, sleeping for 1 second...");
            tokio::time::sleep(RETRY_DELAY).await;
        }
    }

    /// Reads strike instructions until Redis fails.
    async fn read(
        &mut self,
        connection: &mut crate::connection::Connection,
        last_id: &mut String,
        loaded: &watch::Sender<bool>,
    ) -> redis::RedisError {
        let block = self.backend.block(BLOCK);
        loop {
            let mut options = StreamReadOptions::default().count(100);
            if *loaded.borrow() {
                options = options.block(block.as_millis().try_into().unwrap_or(usize::MAX));
            }
            let reply: Option<StreamReadReply> = match connection
                .xread_options(&[self.stream.as_str()], &[last_id.as_str()], &options)
                .await
            {
                Ok(reply) => reply,
                Err(error) => return error,
            };
            let entries = reply
                .into_iter()
                .flat_map(|reply| reply.keys)
                .flat_map(|key| key.ids)
                .collect::<Vec<_>>();
            match entries.last() {
                Some(last) => last_id.clone_from(&last.id),
                None => {
                    loaded.send_replace(true);
                }
            }
            // An entry that is not a strike instruction changes nothing.
            for entry in entries {
                if text(&entry.map, "direction") == Some("snapshot") {
                    if let Some(rules) = snapshot(&entry.map) {
                        self.strikes.replace(&rules);
                        self.count_none();
                        for rule in &rules {
                            self.count(rule, false);
                        }
                    } else {
                        tracing::warn!("Skipping unreadable strike snapshot {}", entry.id);
                    }
                } else if let Some((strike, restore)) = decode(&entry.map) {
                    self.apply(&strike, restore);
                }
            }
        }
    }

    /// Puts one instruction in force, and logs and counts it.
    fn apply(&mut self, strike: &Strike, restore: bool) {
        self.strikes.apply(strike, restore);
        let verb = if restore { "Restoring" } else { "Striking" };
        tracing::info!("{verb} {}", super::call_repr(strike));
        self.count(strike, restore);
    }

    /// Counts a rule once however often it is struck, until it is restored.
    /// This follows the stream and not the rules in force, because those can
    /// include local changes that the monitor has yet to read.
    fn count(&mut self, strike: &Strike, restore: bool) {
        let rule = encode(strike, false);
        if restore {
            if self.counted.remove(&rule).is_some() {
                self.add(strike, -1);
            }
        } else if self.counted.insert(rule, strike.clone()).is_none() {
            self.add(strike, 1);
        }
    }

    fn count_none(&mut self) {
        for strike in std::mem::take(&mut self.counted).values() {
            self.add(strike, -1);
        }
    }

    fn add(&self, strike: &Strike, change: i64) {
        let mut labels = telemetry::docket_labels(&self.docket);
        labels.extend(super::labels(strike));
        self.telemetry
            .metrics
            .strikes_in_effect
            .add(change, &labels);
    }
}

/// The fields of a strike instruction, the same ones pydocket writes.  The
/// value is JSON, where pydocket writes a pickle.
pub(crate) fn encode(strike: &Strike, restore: bool) -> Vec<(&'static str, String)> {
    let mut fields = vec![(
        "direction",
        if restore { "restore" } else { "strike" }.to_owned(),
    )];
    if let Some(function) = &strike.function {
        fields.push(("function", function.clone()));
    }
    if let Some(condition) = &strike.condition {
        fields.push(("parameter", condition.field.clone()));
        fields.push(("operator", condition.operator.as_str().to_owned()));
        fields.push(("value", condition.value.to_string()));
    } else {
        fields.push(("operator", Operator::Equal.as_str().to_owned()));
        fields.push(("value", "null".to_owned()));
    }
    fields
}

pub(super) fn text<'a>(fields: &'a HashMap<String, Value>, name: &str) -> Option<&'a str> {
    match fields.get(name)? {
        Value::BulkString(bytes) => std::str::from_utf8(bytes).ok(),
        _ => None,
    }
}

/// One entry holds all the rules. Each field is prefixed with its rule's
/// zero-based index so the values can use the usual strike encoding.
pub(super) fn snapshot(fields: &HashMap<String, Value>) -> Option<Vec<Strike>> {
    let count: usize = text(fields, "count")?.parse().ok()?;
    let mut rows = HashMap::new();
    for (key, value) in fields {
        if matches!(key.as_str(), "direction" | "count") {
            continue;
        }
        let (index, field) = key.split_once(':')?;
        rows.entry(index)
            .or_insert_with(HashMap::new)
            .insert(field.to_owned(), value.clone());
    }
    if rows.len() != count {
        return None;
    }
    (0..count)
        .map(|index| {
            let row = rows.get(index.to_string().as_str())?;
            complete_rule(row)
        })
        .collect()
}

/// Snapshots must preserve every rule. A monitor can match a whole task
/// by name alone, but a writer must not replace a pickled value with JSON.
pub(super) fn complete_rule(fields: &HashMap<String, Value>) -> Option<Strike> {
    if !fields.contains_key("parameter") {
        Operator::parse(text(fields, "operator")?)?;
        serde_json::from_str::<serde_json::Value>(text(fields, "value")?).ok()?;
    }
    rule(fields)
}

pub(super) fn restore(fields: &HashMap<String, Value>) -> Option<bool> {
    match text(fields, "direction")? {
        "restore" => Some(true),
        "strike" => Some(false),
        _ => None,
    }
}

pub(super) fn decode(fields: &HashMap<String, Value>) -> Option<(Strike, bool)> {
    let restore = restore(fields)?;
    Some((rule(fields)?, restore))
}

fn rule(fields: &HashMap<String, Value>) -> Option<Strike> {
    let function = text(fields, "function").map(str::to_owned);
    let condition = if fields.contains_key("parameter") {
        Some(Condition {
            field: text(fields, "parameter")?.to_owned(),
            operator: Operator::parse(text(fields, "operator")?)?,
            value: serde_json::from_str(text(fields, "value")?).ok()?,
        })
    } else {
        function.as_ref()?;
        None
    };
    Some(Strike {
        function,
        condition,
    })
}
