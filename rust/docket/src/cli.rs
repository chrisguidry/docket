//! A worker's command-line options and pydocket's operator commands, for an
//! application's own command line.
//!
//! docket-rs is a library, so it ships no worker binary.  [`WorkerArgs`]
//! gives an application's binary the same options, with the same
//! environment variables, as pydocket's `docket worker`, including the
//! healthcheck and Prometheus metrics servers that `--healthcheck-port` and
//! `--metrics-port` start:
//!
//! ```no_run
//! use clap::Parser;
//!
//! #[derive(Parser)]
//! struct Cli {
//!     #[command(flatten)]
//!     worker: docket::cli::WorkerArgs,
//!     /// The application's own options sit next to docket's.
//!     #[arg(long)]
//!     verbose: bool,
//! }
//!
//! # async fn example() -> docket::Result<()> {
//! let cli = Cli::parse();
//! let docket = cli.worker.docket().await?;
//! // Register the application's tasks here.
//! cli.worker.run(&docket).await
//! # }
//! ```
//!
//! [`WorkerArgs::docket_builder`] takes the settings that have no option,
//! and clap's `mut_arg` changes an option's default for the application:
//!
//! ```no_run
//! # use clap::{CommandFactory, FromArgMatches, Parser};
//! # use std::time::Duration;
//! # #[derive(Parser)]
//! # struct Cli {
//! #     #[command(flatten)]
//! #     worker: docket::cli::WorkerArgs,
//! # }
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let matches = Cli::command()
//!     .mut_arg("docket", |arg| arg.default_value("orders"))
//!     .get_matches();
//! let cli = Cli::from_arg_matches(&matches)?;
//! let docket = cli
//!     .worker
//!     .docket_builder()
//!     .execution_ttl(Duration::from_hours(1))
//!     .connect()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Operator commands
//!
//! [`Command`] holds pydocket's commands for operating a docket:
//! `snapshot`, `workers ls`, `workers for-task`, `strike`, `restore`,
//! `clear`, and `watch`.  pydocket's own CLI cannot serve a docket that
//! docket-rs workers use, because it reads task arguments and strike values
//! as pickles where docket-rs writes JSON.  A worker binary can carry the
//! commands under a subcommand of its own, so an operator runs them through
//! the binary, for example with `kubectl exec deploy/my-worker --
//! my-worker docket snapshot`.  The commands connect with the binary's
//! `--docket` and `--url` options, or `DOCKET_NAME` and `DOCKET_URL`, and
//! the defaults the binary gives them:
//!
//! ```no_run
//! use clap::{Parser, Subcommand};
//!
//! #[derive(Parser)]
//! struct Cli {
//!     #[command(flatten)]
//!     worker: docket::cli::WorkerArgs,
//!     #[command(subcommand)]
//!     command: Option<Commands>,
//! }
//!
//! #[derive(Subcommand)]
//! enum Commands {
//!     /// Inspect and manage the docket.
//!     #[command(subcommand)]
//!     Docket(docket::cli::Command),
//! }
//!
//! # async fn example() -> docket::Result<()> {
//! let cli = Cli::parse();
//! let docket = cli.worker.docket().await?;
//! match &cli.command {
//!     Some(Commands::Docket(command)) => command.run(&docket).await,
//!     None => {
//!         // Register the application's tasks here.
//!         cli.worker.run(&docket).await
//!     }
//! }
//! # }
//! ```
//!
//! The worker's options belong to the binary's top-level command, so they
//! come before the subcommand: `my-worker --docket orders docket snapshot`.
//! [`Command::run`] prints to stdout and returns any error, for the binary
//! to print to stderr before it exits with a failure.  A binary without a
//! worker can flatten [`DocketArgs`] in place of [`WorkerArgs`].  With the
//! `cli` feature, docket-rs also builds a `docket-rs` binary that does
//! exactly that.
//!
//! The commands differ from pydocket's in a few ways:
//!
//! - The tables have no colors, and they do not wrap to the terminal.
//! - `snapshot` has an `Arguments` column with each task's arguments as
//!   JSON, and no `--tasks` option, since it needs no tasks registered.
//! - A strike's value is JSON, so `strike` takes the types that JSON has:
//!   text is a string, and `str:`, `int:`, `float:`, `bool:`, and `json:`
//!   prefixes give the type, such as `int:7` or `json:[1,10]` for
//!   `between`.  A docket-rs worker cannot read a strike that pydocket's
//!   CLI writes, and a pydocket worker cannot read one that these commands
//!   write.
//! - `watch` prints a line for each change instead of redrawing a panel,
//!   and it fails when the docket knows nothing of the key.
//! - `workers for-task` does not set the task in bold.

use std::future::Future;
use std::sync::OnceLock;
use std::time::Duration;

use tokio::net::TcpListener;
use tokio::task::JoinSet;

use crate::docket::{Docket, DocketBuilder};
use crate::error::{Error, Result};
use crate::prometheus::Exporter;
use crate::worker::Worker;

mod commands;
mod display;
mod strike;
mod watch;

pub use commands::{Command, SnapshotArgs, WatchArgs, WorkersCommand};
pub use strike::StrikeArgs;

/// The options that name a docket, the same as [`WorkerArgs`]'s, for a
/// binary that runs [`Command`]s without a worker.  They are global, so
/// they can come before or after the command, as they come after it in
/// pydocket.
#[derive(clap::Args, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DocketArgs {
    /// The name of the docket.
    #[arg(
        long = "docket",
        env = "DOCKET_NAME",
        default_value = "docket",
        global = true
    )]
    pub docket: String,

    /// The URL of the Redis server.
    #[arg(
        long,
        env = "DOCKET_URL",
        hide_env_values = true,
        default_value = "redis://localhost:6379/0",
        global = true,
        value_parser = persistent_url
    )]
    pub url: String,
}

impl std::fmt::Debug for DocketArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DocketArgs")
            .field("docket", &self.docket)
            .field("url", &crate::connection::redact(&self.url))
            .finish()
    }
}

impl DocketArgs {
    /// Connects to the docket the options name.
    pub async fn docket(&self) -> Result<Docket> {
        Docket::connect(&self.docket, &self.url).await
    }
}

/// pydocket's `validate_url`: a `memory://` docket lives in one process, so
/// a command run from another one cannot see it.
fn persistent_url(url: &str) -> std::result::Result<String, String> {
    if url.starts_with("memory://") {
        return Err(
            "The memory:// URL scheme is not supported by the CLI.  The memory \
                    backend does not persist across processes; use Redis or Valkey."
                .to_owned(),
        );
    }
    Ok(url.to_owned())
}

/// A docket worker's command-line options.
#[derive(clap::Args, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct WorkerArgs {
    /// The name of the docket.
    #[arg(long = "docket", env = "DOCKET_NAME", default_value = "docket")]
    pub docket: String,

    /// The URL of the Redis server.
    // The URL may hold a password, so the help leaves out its value from the
    // environment, and `Debug` redacts it.
    #[arg(
        long,
        env = "DOCKET_URL",
        hide_env_values = true,
        default_value = "redis://localhost:6379/0"
    )]
    pub url: String,

    /// The name of the worker.  The default is `{hostname}#{pid}`.
    #[arg(long, env = "DOCKET_WORKER_NAME")]
    pub name: Option<String>,

    /// How many tasks run at once.
    #[arg(long, env = "DOCKET_WORKER_CONCURRENCY", default_value_t = 10)]
    pub concurrency: usize,

    /// How many deliveries one read takes at most.
    #[arg(long, env = "DOCKET_WORKER_MESSAGE_BATCH", default_value_t = 1000)]
    pub message_batch: usize,

    /// How long a delivery may go without renewal before another worker
    /// takes it over.
    #[arg(long, env = "DOCKET_WORKER_REDELIVERY_TIMEOUT", default_value = "5m", value_parser = parse_duration)]
    pub redelivery_timeout: Duration,

    /// How long to wait before reconnecting to Redis.
    #[arg(long, env = "DOCKET_WORKER_RECONNECTION_DELAY", default_value = "5s", value_parser = parse_duration)]
    pub reconnection_delay: Duration,

    /// How long one read waits for new tasks.
    #[arg(long, env = "DOCKET_WORKER_MINIMUM_CHECK_INTERVAL", default_value = "100ms", value_parser = parse_duration)]
    pub minimum_check_interval: Duration,

    /// How often to move due future tasks onto the stream.
    #[arg(long, env = "DOCKET_WORKER_SCHEDULING_RESOLUTION", default_value = "250ms", value_parser = parse_duration)]
    pub scheduling_resolution: Duration,

    /// Whether to schedule automatic perpetual tasks at startup.
    #[arg(
        long,
        env = "DOCKET_WORKER_SCHEDULE_AUTOMATIC_TASKS",
        default_value_t = true,
        action = clap::ArgAction::Set,
        value_name = "BOOL"
    )]
    pub schedule_automatic_tasks: bool,

    /// Make each task's span a child of the span that scheduled it, instead
    /// of starting a new trace that links back to it.
    #[arg(long, env = "DOCKET_WORKER_PARENT_TASK_SPANS")]
    pub parent_task_spans: bool,

    /// Stop once nothing is left to run, instead of on SIGTERM or SIGINT.
    #[arg(long)]
    pub until_finished: bool,

    /// The port to serve a healthcheck on.
    #[arg(long, env = "DOCKET_WORKER_HEALTHCHECK_PORT")]
    pub healthcheck_port: Option<u16>,

    /// The port to serve Prometheus metrics on.
    #[arg(long, env = "DOCKET_WORKER_METRICS_PORT")]
    pub metrics_port: Option<u16>,
}

impl std::fmt::Debug for WorkerArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WorkerArgs")
            .field("docket", &self.docket)
            .field("url", &crate::connection::redact(&self.url))
            .field("name", &self.name)
            .field("concurrency", &self.concurrency)
            .field("message_batch", &self.message_batch)
            .field("redelivery_timeout", &self.redelivery_timeout)
            .field("reconnection_delay", &self.reconnection_delay)
            .field("minimum_check_interval", &self.minimum_check_interval)
            .field("scheduling_resolution", &self.scheduling_resolution)
            .field("schedule_automatic_tasks", &self.schedule_automatic_tasks)
            .field("parent_task_spans", &self.parent_task_spans)
            .field("until_finished", &self.until_finished)
            .field("healthcheck_port", &self.healthcheck_port)
            .field("metrics_port", &self.metrics_port)
            .finish()
    }
}

/// The exporter that `--metrics-port` installs.  The global meter provider
/// is one per process, so the exporter that feeds it is too.
static EXPORTER: OnceLock<Exporter> = OnceLock::new();

fn exporter() -> &'static Exporter {
    EXPORTER.get_or_init(Exporter::install)
}

impl WorkerArgs {
    /// Connects to the docket the options name.  With `--metrics-port`, it
    /// first installs the Prometheus exporter as the global meter provider,
    /// because a docket binds its instruments when it connects.
    pub async fn docket(&self) -> Result<Docket> {
        self.docket_builder().connect().await
    }

    /// A builder for the docket the options name, for settings that have no
    /// option, such as [`execution_ttl`](crate::DocketBuilder::execution_ttl).
    /// With `--metrics-port`, it installs the Prometheus exporter, as
    /// [`docket`](Self::docket) does.
    #[must_use]
    pub fn docket_builder(&self) -> DocketBuilder {
        if self.metrics_port.is_some() {
            exporter();
        }
        Docket::builder(&self.docket, &self.url)
    }

    /// A worker with the options' settings.
    #[must_use]
    pub fn worker(&self, docket: &Docket) -> Worker {
        let worker = Worker::new(docket.clone())
            .concurrency(self.concurrency)
            .message_batch(self.message_batch)
            .redelivery_timeout(self.redelivery_timeout)
            .reconnection_delay(self.reconnection_delay)
            .minimum_check_interval(self.minimum_check_interval)
            .scheduling_resolution(self.scheduling_resolution)
            .schedule_automatic_tasks(self.schedule_automatic_tasks)
            .parent_task_spans(self.parent_task_spans);
        match &self.name {
            Some(name) => worker.name(name),
            None => worker,
        }
    }

    /// Runs a worker until nothing is left with `--until-finished`, or
    /// otherwise until SIGTERM or SIGINT, after which running tasks finish.
    /// The healthcheck and metrics servers answer on every address for as
    /// long as the worker runs.
    pub async fn run(&self, docket: &Docket) -> Result<()> {
        self.run_until(docket, shutdown_signal()).await
    }

    /// Runs a worker as [`run`](Self::run) does, but stops when `shutdown`
    /// completes instead of on a signal, for an application that handles
    /// signals itself or runs the worker next to other work.  With
    /// `--until-finished`, the worker stops once nothing is left, and
    /// `shutdown` is not awaited.
    pub async fn run_until(
        &self,
        docket: &Docket,
        shutdown: impl Future<Output = ()> + Send,
    ) -> Result<()> {
        let worker = self.worker(docket);
        let _servers = self.servers().await?;
        if self.until_finished {
            worker.run_until_finished().await
        } else {
            worker.run_until(shutdown).await
        }
    }

    /// Starts a server for each port that the options set, as pydocket's
    /// `healthcheck_server` and `metrics_server` do, for an application that
    /// runs its worker without [`run`](Self::run).  The servers stop when
    /// the returned [`Servers`] drops.
    pub async fn servers(&self) -> Result<Servers> {
        let mut servers = Servers {
            tasks: JoinSet::new(),
            healthcheck_port: None,
            metrics_port: None,
        };
        if let Some(port) = self.healthcheck_port {
            let (listener, port) = listen(port, "the healthcheck").await?;
            servers.healthcheck_port = Some(port);
            servers
                .tasks
                .spawn(crate::serving::serve(listener, "text/plain", || {
                    "OK".to_owned()
                }));
        }
        if let Some(port) = self.metrics_port {
            let (listener, port) = listen(port, "the metrics").await?;
            servers.metrics_port = Some(port);
            // For a docket that connected without `docket()`, this installs
            // the exporter now.  That docket's instruments stay bound to the
            // provider it found, so only instruments made later show here.
            servers.tasks.spawn(exporter().serve(listener));
        }
        Ok(servers)
    }
}

/// The healthcheck and metrics servers that [`WorkerArgs::servers`]
/// started.  They stop when this drops.
#[must_use = "the servers stop when this drops"]
pub struct Servers {
    tasks: JoinSet<std::io::Result<()>>,
    /// The port the healthcheck listens on, which the system picks when
    /// `--healthcheck-port` is 0.
    healthcheck_port: Option<u16>,
    /// The port the metrics listen on, which the system picks when
    /// `--metrics-port` is 0.
    metrics_port: Option<u16>,
}

impl Drop for Servers {
    fn drop(&mut self) {
        self.tasks.abort_all();
    }
}

/// Listens on `port` on every address, as pydocket's servers do, and returns
/// the port it listens on, which the system picks when `port` is 0.
async fn listen(port: u16, server: &str) -> Result<(TcpListener, u16)> {
    let listener = TcpListener::bind(("0.0.0.0", port))
        .await
        .map_err(|error| {
            Error::Invalid(format!("cannot serve {server} on port {port}: {error}"))
        })?;
    let port = listener.local_addr().map_or(port, |address| address.port());
    Ok((listener, port))
}

/// Completes on SIGTERM or SIGINT, the signals that stop a deployed worker.
///
/// # Panics
///
/// When the process cannot listen for the signals, which happens only
/// without a Tokio runtime that has signal handling enabled.
pub async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate =
            signal(SignalKind::terminate()).expect("the process can listen for SIGTERM");
        tokio::select! {
            _ = terminate.recv() => {}
            result = tokio::signal::ctrl_c() => result.expect("the process can listen for SIGINT"),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .expect("the process can listen for Ctrl-C");
}

/// Reads a duration the way pydocket's CLI does: a number of seconds, or a
/// number with `ms`, `s`, `m`, or `h`, or `mm:ss`, or `hh:mm:ss`.
pub fn parse_duration(text: &str) -> std::result::Result<Duration, String> {
    let invalid = || format!("{text} is not a duration, such as 30, 250ms, 5s, 2m, 1h, or 01:30");
    let number = |digits: &str| digits.parse::<u64>().map_err(|_| invalid());
    if text.contains(':') {
        let parts = text
            .split(':')
            .map(number)
            .collect::<std::result::Result<Vec<u64>, _>>()?;
        return match parts[..] {
            [minutes, seconds] => Ok(Duration::from_secs(minutes * 60 + seconds)),
            [hours, minutes, seconds] => {
                Ok(Duration::from_secs(hours * 3600 + minutes * 60 + seconds))
            }
            _ => Err(invalid()),
        };
    }
    if let Some(millis) = text.strip_suffix("ms") {
        return Ok(Duration::from_millis(number(millis)?));
    }
    let (digits, unit) = match text.char_indices().last() {
        Some((index, unit @ ('s' | 'm' | 'h'))) => (&text[..index], unit),
        _ => (text, 's'),
    };
    let amount = number(digits)?;
    Ok(match unit {
        'm' => Duration::from_secs(amount * 60),
        'h' => Duration::from_secs(amount * 3600),
        _ => Duration::from_secs(amount),
    })
}

#[cfg(test)]
mod tests;
