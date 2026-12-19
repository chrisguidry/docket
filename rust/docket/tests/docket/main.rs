//! docket-rs against a real Redis, or the in-process one.
//!
//! The tests run against `DOCKET_TEST_URL`, or `memory://` when it is not
//! set.  Each test gets a docket of its own, so they run in parallel.

mod support;

mod acl;
mod add_of_a_held_key;
mod admission;
mod argument_defaults;
mod automatic;
mod batches;
mod behavior_faults;
mod cancellation;
mod claim_replies;
#[cfg(feature = "cli")]
mod cli;
mod cluster;
mod cluster_broken_subscriptions;
mod cluster_cancel_listener;
mod cluster_changed_owners;
mod cluster_url_options;
mod cluster_waiting;
mod concurrency;
mod connection_settings;
mod context;
mod credentials;
mod credentials_in_errors;
mod cron;
mod debounce;
mod direct_calls;
mod ended_runs;
mod events;
mod faults;
mod logs;
mod metrics;
mod own_keys;
mod parked_depth;
mod perpetual;
mod repeated_admission;
mod replace_parked;
mod results;
mod retries;
mod scheduling;
mod shutdown;
mod shutdown_faults;
mod snapshots;
mod strikes;
mod sweeping;
mod testing_helpers;
mod timeouts;
mod traces;
mod undecodable;
mod unreachable;
#[cfg(feature = "memory")]
mod virtual_time;
mod worker_behaviors;
mod worker_faults;
mod workers;
