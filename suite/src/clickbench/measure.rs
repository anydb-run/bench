//! Cold and warm latency collection for one `ClickBench` query.

use std::time::Instant;

use crate::{
  clickbench::{checksum::Checksum, client::Client, diagnose::ResultDiag, query::ClickBenchQuery},
  error::Result,
  hist::{Hist, LatSummary},
  target::Target,
};

/// Warm latency percentiles persisted and consumed by `ClickBench` reports.
#[derive(Debug, Clone, Copy, Default)]
pub struct WarmSummary {
  /// Recorded warm sample count.
  pub count: u64,
  /// Median in microseconds.
  pub p50_us: f64,
  /// 95th percentile in microseconds.
  pub p95_us: f64,
  /// 99th percentile in microseconds.
  pub p99_us: f64,
}

impl From<LatSummary> for WarmSummary {
  fn from(summary: LatSummary) -> Self {
    Self {
      count: summary.count,
      p50_us: summary.p50_us,
      p95_us: summary.p95_us,
      p99_us: summary.p99_us,
    }
  }
}

/// One measured query on one target.
#[derive(Debug, Clone)]
pub struct ClickBenchSample {
  /// Measured endpoint.
  pub target: Target,
  /// One-based query number.
  pub query_index: u8,
  /// Whether the query is a highlighted heavy scan.
  pub highlight: bool,
  /// First execution after seeding, in microseconds.
  pub cold_us: f64,
  /// Warm repetition percentile summary in microseconds.
  pub warm: WarmSummary,
  /// Rows returned by the first execution.
  pub row_cnt: u64,
  /// Order-independent checksum of the first execution.
  pub checksum: Checksum,
  /// Bounded raw-cell and column-type snapshot of the first execution.
  pub result: ResultDiag,
}

/// Runs one query once cold and `warm_cnt` times warm.
///
/// # Errors
///
/// Returns a query, histogram or checksum failure.
pub fn measure_query(
  client: &mut Client,
  target: Target,
  query: ClickBenchQuery,
  warm_cnt: u32,
) -> Result<ClickBenchSample> {
  let begin = Instant::now();
  let out = client.query(query.sql)?;
  let cold_us = begin.elapsed().as_secs_f64() * 1_000_000.0;
  let mut checksum = Checksum::default();
  for row in &out.row_li {
    checksum.push_row(row);
  }
  let row_cnt = out.row_li.len() as u64;
  let result = ResultDiag::from_query(&out);

  let mut hist = Hist::new()?;
  for _ in 0..warm_cnt {
    let begin = Instant::now();
    let _ = client.query(query.sql)?;
    hist.record_duration(begin.elapsed())?;
  }

  Ok(ClickBenchSample {
    target,
    query_index: query.index,
    highlight: query.highlight,
    cold_us,
    warm: WarmSummary::from(hist.summary()),
    row_cnt,
    checksum,
    result,
  })
}
