//! Keep one complete set of rules and the changes that follow it.

use redis::streams::StreamRangeReply;
use redis::{AsyncCommands, RedisResult};

use super::{State, monitor};
use crate::connection::Handle;

pub(crate) const COMPACT_AFTER: usize = 100;

fn successor(id: &str) -> Option<String> {
    let (millis, seq) = id.split_once('-')?;
    Some(format!(
        "{millis}-{}",
        seq.parse::<u64>().ok()?.checked_add(1)?
    ))
}

pub(crate) async fn compact(connection: &mut Handle, stream: &str, last: &str) {
    // The write succeeded. A retry could undo a newer instruction.
    if let Err(error) = try_compact(connection, stream, last).await {
        tracing::warn!(%error, "Could not compact {stream}");
    }
}

async fn try_compact(connection: &mut Handle, stream: &str, last: &str) -> RedisResult<()> {
    // A monitor can lag behind our own writes. Replay the persisted prefix
    // instead of copying the rules from this process.
    let mut state = State::default();
    let mut start = String::from("-");
    let mut changes = 0;
    loop {
        let entries: StreamRangeReply = connection
            .xrange_count(stream, &start, last, COMPACT_AFTER)
            .await?;
        let Some(end) = entries.ids.last() else {
            // Another writer has already trimmed past our instruction.
            return Ok(());
        };
        for entry in &entries.ids {
            if monitor::text(&entry.map, "direction") == Some("snapshot") {
                let Some(rules) = monitor::snapshot(&entry.map) else {
                    tracing::warn!("Cannot compact unreadable strike snapshot {}", entry.id);
                    return Ok(());
                };
                state = State::default();
                for rule in rules {
                    state.apply(&rule, false);
                }
                changes = 0;
            } else {
                let Some((rule, restore)) =
                    monitor::complete_rule(&entry.map).zip(monitor::restore(&entry.map))
                else {
                    tracing::warn!("Cannot compact unreadable strike instruction {}", entry.id);
                    return Ok(());
                };
                state.apply(&rule, restore);
                changes += 1;
            }
        }
        let Some(next) = successor(&end.id) else {
            return Ok(());
        };
        start = next;
        if end.id == last {
            break;
        }
    }
    if changes < COMPACT_AFTER {
        return Ok(());
    }
    let rules = state.active();
    let mut fields = vec![
        (String::from("direction"), String::from("snapshot")),
        (String::from("count"), rules.len().to_string()),
    ];
    for (index, rule) in rules.iter().enumerate() {
        for (name, value) in monitor::encode(rule, false) {
            if name != "direction" {
                fields.push((format!("{index}:{name}"), value));
            }
        }
    }

    // Redis rejects the exact successor if any later instruction exists.
    // Trimming by ID preserves writers that arrive after the snapshot.
    let id: String = match connection.xadd(stream, &start, &fields).await {
        Ok(id) => id,
        Err(error) => {
            let newer: RedisResult<StreamRangeReply> =
                connection.xrange_count(stream, &start, "+", 1).await;
            if newer.is_ok_and(|entries| !entries.ids.is_empty()) {
                return Ok(());
            }
            return Err(error);
        }
    };
    redis::cmd("XTRIM")
        .arg(stream)
        .arg("MINID")
        .arg(id)
        .exec_async(connection)
        .await
}

#[cfg(all(test, feature = "memory"))]
mod tests;
