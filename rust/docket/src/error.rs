/// Everything that can go wrong in docket.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// Redis refused a command or could not be reached.
    #[error(transparent)]
    Redis(redis::RedisError),

    /// A docket URL that docket cannot connect to.
    #[error("{url} is not a docket URL: {reason}")]
    Url {
        /// The URL as given, with `***` in place of its passwords.
        url: String,
        /// What is wrong with it.
        reason: String,
    },

    /// Task arguments or a result that do not convert to or from JSON.
    #[error(transparent)]
    Json(#[from] serde_json::Error),

    /// The task ended as failed.  This is the error of
    /// [`Execution::result`](crate::Execution::result).
    #[error("task {key} failed: {message}")]
    TaskFailed {
        /// The task's key.
        key: String,
        /// The handler's declared error type name, or the worker's timeout
        /// or panic type. Older workers and custom runtime hooks that can
        /// replace the handler's error may leave this unset.
        error_type: Option<String>,
        /// The error the task's handler returned.
        message: String,
    },

    /// The task was cancelled before it finished.
    #[error("task {key} was cancelled")]
    TaskCancelled {
        /// The task's key.
        key: String,
    },

    /// A setting or argument that docket cannot use, such as a
    /// concurrency of zero.
    #[error("{0}")]
    Invalid(String),

    /// A run's record in Redis that docket cannot read, such as a state
    /// that is not UTF-8 text.
    #[error("a run's record in Redis cannot be read: {0}")]
    Undecodable(String),

    /// A command of [`docket::cli`](crate::cli) could not write its output.
    #[cfg(feature = "cli")]
    #[error("could not write the output: {0}")]
    Output(std::io::Error),
}

/// A `Result` whose error is docket's [`Error`].
pub type Result<T, E = Error> = std::result::Result<T, E>;

impl From<redis::RedisError> for Error {
    fn from(error: redis::RedisError) -> Self {
        Self::Redis(crate::connection::without_repeated_arguments(error))
    }
}

impl Error {
    pub(crate) fn url(url: &str, reason: impl Into<String>) -> Self {
        Self::Url {
            url: crate::connection::redact(url),
            reason: reason.into(),
        }
    }

    /// Whether the error means that Redis is unavailable, so that a worker
    /// should reconnect instead of stopping.  Every error from Redis counts,
    /// because a server that refuses commands (for example a read-only
    /// replica after a failover) recovers the same way a lost one does.
    #[must_use]
    pub fn is_redis_unavailable(&self) -> bool {
        matches!(self, Self::Redis(_))
    }

    /// Whether Redis answered a command with an error that concerns that
    /// command alone, such as a script error or a key of the wrong type.
    /// The connection still works, so the other commands on it go on.  A
    /// lost connection, a timeout, and a reply that says the server cannot
    /// serve now (`READONLY` after a failover, `LOADING`, `CLUSTERDOWN`,
    /// `MASTERDOWN`, `TRYAGAIN`, or a redirect the cluster client did not
    /// follow) do not count, because they need a reconnect.  Nor does `OOM`:
    /// a server at its `maxmemory` refuses every write but still serves a
    /// worker's reads, so a worker that went on would read every ready task
    /// into its pending list without a pause and run none of them.  Redis
    /// 6.2 reports an `OOM` inside a script as an `ERR` whose text holds
    /// `-OOM`, so the text counts too.
    pub(crate) fn is_refused_command(&self) -> bool {
        matches!(
            self,
            Self::Redis(error) if matches!(
                error.kind(),
                redis::ErrorKind::Server(_) | redis::ErrorKind::Extension
            ) && matches!(error.retry_method(), redis::RetryMethod::NoRetry)
                && error.code() != Some("OOM")
                && !error.detail().is_some_and(|detail| detail.contains("-OOM "))
        )
    }
}

#[cfg(test)]
mod tests {
    use super::Error;

    /// A parse error, whether a bad conversion or a reply cut short, counts
    /// as unavailable: redis-rs gives both the same kind.
    #[test]
    fn a_parse_error_from_redis_rs_is_redis_being_unavailable() {
        let reply = redis::Value::BulkString(vec![0xff]);
        let parse = redis::from_redis_value::<String>(reply).unwrap_err();
        let error = Error::from(redis::RedisError::from(parse));
        assert!(error.to_string().contains("UTF-8"), "{error}");
        assert!(error.is_redis_unavailable());
    }
}
