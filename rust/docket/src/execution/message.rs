//! The fields of a task's message, as the shared Lua scripts move it between
//! the stream, the queue's parked hashes, and the concurrency waiter streams.

use std::collections::HashMap;

use crate::Timestamp;
use crate::error::{Error, Result};
use crate::telemetry;
use crate::wire::{iso, parse_iso};

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Message {
    pub key: String,
    pub when: Timestamp,
    pub function: String,
    /// The task's arguments as JSON text.
    pub args: String,
    pub attempt: u32,
    pub generation: i64,
    /// The trace context the message arrived with, which links its run to
    /// the span that put it in the docket.
    pub trace: HashMap<String, String>,
}

impl Message {
    /// The fields in the order the scripts expect, then the current trace
    /// context.  `kwargs` exists because the scripts copy it into the run
    /// state, and Lua cannot write a missing value.  pydocket keeps keyword
    /// arguments there; docket-rs has none.
    ///
    /// A message takes the context current when it goes into the docket,
    /// not the one it arrived with, so a retry links to the run that failed.
    pub fn fields(&self) -> Vec<(String, Vec<u8>)> {
        let mut fields = self.untraced_fields();
        fields.extend(
            telemetry::inject()
                .into_iter()
                .map(|(field, value)| (field, value.into_bytes())),
        );
        fields
    }

    /// The fields in the order the scripts expect, without a trace context.
    pub fn untraced_fields(&self) -> Vec<(String, Vec<u8>)> {
        [
            ("key", self.key.clone()),
            ("when", iso(self.when)),
            ("function", self.function.clone()),
            ("args", self.args.clone()),
            ("kwargs", "{}".to_owned()),
            ("attempt", self.attempt.to_string()),
            ("generation", self.generation.to_string()),
        ]
        .into_iter()
        .map(|(field, value)| (field.to_owned(), value.into_bytes()))
        .collect()
    }

    /// The message in a stream entry, whose values Redis sends as bulk
    /// strings.
    pub fn from_entry(entry: &redis::streams::StreamId) -> Result<Self> {
        let fields = entry
            .map
            .iter()
            .map(|(field, value)| {
                let bytes = redis::FromRedisValue::from_redis_value_ref(value).unwrap_or_default();
                (field.clone(), bytes)
            })
            .collect();
        Self::from_fields(&fields)
    }

    pub fn from_fields(fields: &HashMap<String, Vec<u8>>) -> Result<Self> {
        let text = |field: &str| -> Result<String> {
            fields
                .get(field)
                .map(|value| String::from_utf8_lossy(value).into_owned())
                .ok_or_else(|| Error::Invalid(format!("a task message has no {field} field")))
        };
        let number = |field: &str| -> Result<i64> {
            text(field)?
                .parse()
                .map_err(|_| Error::Invalid(format!("a task message's {field} is not a number")))
        };
        let when = text("when")?;
        Ok(Self {
            key: text("key")?,
            when: parse_iso(&when)
                .ok_or_else(|| Error::Invalid(format!("a task message's when is {when}")))?,
            function: text("function")?,
            args: text("args")?,
            attempt: u32::try_from(number("attempt")?)
                .map_err(|_| Error::Invalid("a task message's attempt is out of range".into()))?,
            generation: if fields.contains_key("generation") {
                number("generation")?
            } else {
                0
            },
            trace: telemetry::carrier(fields),
        })
    }
}

#[cfg(test)]
mod tests;
