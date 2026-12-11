//! Errors without the arguments that Redis repeats from a command it does
//! not know, because those of `HELLO 3 AUTH` are the credentials.

use redis::RedisError;

#[cfg(test)]
mod tests;

/// What Redis writes before the arguments of a command that it does not know,
/// in the error it answers with.
const REPEATED_ARGUMENTS: &str = ", with args beginning with";

/// `error` without the arguments that Redis repeats when it does not know a
/// command.  A server without HELLO answers `HELLO 3 AUTH` with an error that
/// repeats the credentials, and the error can reach a log, a span, or the
/// application, on its own or as the detail of an error that redis-rs wraps
/// around it, such as a cluster's "Failed to create initial connections".
/// The error keeps its kind, its code, and its description.
pub(crate) fn without_repeated_arguments(error: RedisError) -> RedisError {
    let detail = error.detail().unwrap_or_default();
    let Some((kept, _)) = detail.split_once(REPEATED_ARGUMENTS) else {
        return error;
    };
    let kept = kept.to_owned();
    // An error of redis-rs's own has no code, and shows as its description,
    // its kind, and its detail.
    let Some(code) = error.code() else {
        let kind = error.kind();
        let shown = error.to_string();
        let description = shown.strip_suffix(&format!(" - {kind:?}: {detail}"));
        return RedisError::from((kind, interned(description.unwrap_or_default()), kept));
    };
    // The server's own error, which redis-rs builds only from a reply.
    let reply = format!("-{code} {kept}\r\n");
    redis::parse_redis_value(reply.as_bytes())
        .and_then(redis::Value::extract_error)
        .err()
        .unwrap_or(error)
}

/// `text` as a `&'static str`, which is the only description redis-rs takes.
/// Its descriptions are a fixed set of literals, so this keeps one copy of
/// each one it sees.
fn interned(text: &str) -> &'static str {
    static TEXTS: std::sync::Mutex<std::collections::BTreeSet<&'static str>> =
        std::sync::Mutex::new(std::collections::BTreeSet::new());
    let mut texts = TEXTS
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(text) = texts.get(text) {
        return text;
    }
    let text: &'static str = Box::leak(text.into());
    texts.insert(text);
    text
}
