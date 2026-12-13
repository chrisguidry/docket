//! A subscriber for applications that let the worker configure tracing.

use std::io::IsTerminal;

use tracing::{Level, Subscriber};

use super::WorkerArgs;

/// The minimum severity of a worker's logs.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
#[value(rename_all = "UPPER")]
pub enum LogLevel {
    /// Include debug events.
    Debug,
    /// Include informational events.
    Info,
    /// Include warnings.
    Warning,
    /// Include errors only.
    Error,
    /// Same as ERROR because tracing has no higher severity.
    Critical,
}

/// How the worker formats its logs.
#[derive(clap::ValueEnum, Clone, Copy, Debug, PartialEq, Eq)]
pub enum LogFormat {
    /// Colored terminal output.
    Rich,
    /// One event per line without terminal colors.
    Plain,
    /// One JSON object per line.
    Json,
}

impl Default for LogFormat {
    fn default() -> Self {
        Self::for_terminal(std::io::stdout().is_terminal())
    }
}

impl LogFormat {
    pub(super) fn for_terminal(terminal: bool) -> Self {
        if terminal { Self::Rich } else { Self::Plain }
    }
}

impl WorkerArgs {
    /// A subscriber configured by `--logging-level` and `--logging-format`.
    /// The application decides whether to install it. Calling [`Self::run`]
    /// leaves the application's existing subscriber in place.
    #[must_use]
    pub fn logging_subscriber(&self) -> Box<dyn Subscriber + Send + Sync> {
        let level = match self.logging_level {
            LogLevel::Debug => Level::DEBUG,
            LogLevel::Info => Level::INFO,
            LogLevel::Warning => Level::WARN,
            LogLevel::Error | LogLevel::Critical => Level::ERROR,
        };
        let builder = tracing_subscriber::fmt().with_max_level(level);
        match self.logging_format {
            LogFormat::Json => Box::new(builder.json().finish()),
            LogFormat::Plain => Box::new(builder.with_ansi(false).finish()),
            LogFormat::Rich => Box::new(builder.with_ansi(true).finish()),
        }
    }
}
