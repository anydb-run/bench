//! `hio`-native benchmark and ablation harness for the nine Issue 33
//! dimensions.
//!
//! Every dimension runs in-process against the deterministic mock cluster,
//! mock driver and paged slab, records nanoseconds in HDR histograms, and folds
//! its numbers into one [`BenchReport`] that renders both Markdown and JSON.
//! `ANYDB_BENCH_LIVE=1` selects the live endpoint path in the binary; the
//! mock path stays the reproducible default.
//!
//! [`ycsb`], [`tpcc`] and [`sysbench`] add head-to-head comparisons against
//! `tidb-server`: `go-ycsb`, `go-tpc` TPC-C and sysbench. Their plans,
//! measurement parsers and reports are deterministic; the live `ycsb` and
//! `tpcc_sysbench` binaries drive them through `hio` process primitives.
//!
//! [`tpch`] drives `go-tpc tpch` with exact cold and warm execution counts.
//! [`clickbench`] ships the 43 official queries and its own PostgreSQL/MySQL
//! text-protocol clients, seeds one deterministic `hits` table on both
//! endpoints, and compares order-independent result checksums. The `analytic`
//! binary runs both sections.
//!
//! ```text
//! oltp  batch  htap  org  cdc  isolation  idle  billing  gzip
//!          \      \     |      /      |        /      /
//!           +------ BenchReport (Markdown + JSON) --+
//! ```

use std::{
  env,
  io::{self, Write},
};

pub mod alloc;
pub mod batch;
pub mod billing;
pub mod cdc;
pub mod clickbench;
pub mod datatype;
pub mod env_check;
pub mod error;
pub mod gzip;
pub mod hist;
pub mod htap;
pub mod idle;
pub mod idle_pool;
pub mod idle_remote;
pub mod isolation;
pub mod live;
pub mod mail_smtp;
pub mod oltp;
pub mod org;
pub mod persistence;
pub mod proc_util;
pub mod report;
pub mod s3;
pub mod scale;
pub mod sysbench;
pub mod target;
pub mod tpcc;
pub mod tpch;
pub mod work_dir;
pub mod ycsb;

pub use error::{Error, Result};
pub use report::{AblationRow, AblationSpec, BenchReport, BenchRow, CheckRow};
pub use scale::Scale;

/// Writes a dimension marker when `ANYDB_BENCH_TRACE` is set.
fn trace(name: &str) {
  if env::var_os("ANYDB_BENCH_TRACE").is_some() {
    let mut out = io::stderr().lock();
    let _ = writeln!(out, "[bench] {name}");
  }
}

/// Runs every dimension and returns the folded report.
///
/// The report already contains every assertion; the caller decides whether a
/// failed assertion is a process failure.
///
/// # Errors
///
/// Returns the first dimension failure; dimensions after it do not run.
pub async fn run_all(scale: Scale, is_smoke: bool) -> Result<BenchReport> {
  let mode = if is_smoke { "smoke" } else { "full" };
  let mut report = BenchReport::new("anydb benchmark suite", mode, false);
  trace("oltp");
  let _ = oltp::run(&mut report, scale).await?;
  trace("batch");
  let _ = batch::run(&mut report, scale).await?;
  trace("htap");
  let _ = htap::run(&mut report, scale).await?;
  trace("org");
  let _ = org::run(&mut report, scale)?;
  trace("cdc");
  let _ = cdc::run(&mut report, scale).await?;
  trace("isolation");
  let _ = isolation::run(&mut report, scale).await?;
  trace("idle");
  let _ = idle::run(&mut report, scale)?;
  trace("billing");
  let _ = billing::run(&mut report, scale)?;
  trace("gzip");
  let _ = gzip::run(&mut report, scale)?;
  trace("datatype");
  let _ = datatype::run(&mut report, scale)?;
  trace("done");
  let dim_li = [
    oltp::DIM,
    batch::DIM,
    htap::DIM,
    org::DIM,
    cdc::DIM,
    isolation::DIM,
    idle::DIM,
    billing::DIM,
    gzip::DIM,
    datatype::DIM,
  ];
  let missing_li: Vec<&str> = dim_li
    .iter()
    .copied()
    .filter(|dim| !report.row_li.iter().any(|row| row.dimension == *dim))
    .collect();
  report.check(
    "all_dimensions_present",
    missing_li.is_empty() && report.row_li.len() >= Scale::DIM_CNT * 4,
    format!(
      "{} metric rows, missing {:?}",
      report.row_li.len(),
      missing_li
    ),
  );
  Ok(report)
}
