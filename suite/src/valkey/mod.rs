//! Symmetric 8-core Valkey 9 comparison and 100M container invariants.
//!
//! `anydbd` on 6379, the official `valkey-server` on 16379 and `kvrocks` on
//! 16666 share one TiKV 9 / PD cluster and one deterministic workload plan.
//! [`plan`] proves the three endpoints receive identical parameters,
//! [`memtier`] and the shared go-ycsb measurement parser read their HDR
//! histograms, [`invariant`] exercises the versioned container layout, [`rss`]
//! checks the 112-byte idle-connection budget, and [`report`] renders the JSON
//! and Markdown baseline. [`run`] owns every container and child process.

pub mod client;
pub mod invariant;
pub mod invocation;
pub mod memtier;
pub mod perf;
pub mod plan;
mod process;
pub mod report;
pub mod rss;
pub mod run;
pub mod target;
