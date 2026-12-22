//! Optional live endpoint path selected by `ANYDB_BENCH_LIVE=1`.
//!
//! The deterministic mock cluster is the default because it isolates client
//! CPU from storage noise. When an operator points the harness at a live peer
//! endpoint, this module exercises the full embedded SQL path instead.

use std::time::Instant;

use anydb_base::SqlDiag;
use anydb_pg_engine::AnyDbInstance;
use anydb_runtime::AnyDbConfig;

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
  report::BenchReport,
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "live_oltp";

/// Live point-get and range-scan results.
#[derive(Debug, Clone)]
pub struct LiveOut {
  /// Autocommit point get.
  pub point_get: LatSummary,
  /// Point gets per second.
  pub point_get_tps: f64,
  /// Range scan.
  pub range_scan: LatSummary,
  /// Rows seeded.
  pub row_cnt: usize,
}

/// Maps one SPI diagnostic into a benchmark failure.
fn diag(error: Box<SqlDiag>) -> Error {
  Error::Input(format!("{} ({})", error.message, error.sqlstate))
}

/// Runs the live SQL path against a configured peer endpoint.
///
/// # Errors
///
/// Returns a connection, catalog, planning, execution or histogram failure.
pub async fn run(report: &mut BenchReport, scale: Scale, peer_endpoint: &str) -> Result<LiveOut> {
  let cfg = AnyDbConfig {
    peer_endpoint_li: if peer_endpoint.is_empty() {
      Vec::new()
    } else {
      vec![peer_endpoint.to_owned()]
    },
    ..AnyDbConfig::default()
  };
  let instance = AnyDbInstance::new(cfg).await?;
  let mut session = instance.session()?;

  session
    .execute("CREATE TABLE IF NOT EXISTS live_bench (id int8 PRIMARY KEY, v text)")
    .await
    .map_err(diag)?;
  session
    .execute("DELETE FROM live_bench")
    .await
    .map_err(diag)?;
  let row_cnt = scale.oltp_key_cnt.min(4_096);
  for index in 0..row_cnt {
    let sql = format!("INSERT INTO live_bench (id, v) VALUES ({index}, 'payload')");
    session.execute(&sql).await.map_err(diag)?;
  }

  for index in 0..16 {
    let key = index % row_cnt.max(1);
    let sql = format!("SELECT v FROM live_bench WHERE id = {key}");
    session.execute(&sql).await.map_err(diag)?;
  }

  let mut point_hist = Hist::new()?;
  let started = Instant::now();
  for index in 0..scale.oltp_op_cnt {
    let key = index % row_cnt.max(1);
    let sql = format!("SELECT v FROM live_bench WHERE id = {key}");
    let begin = Instant::now();
    let out = session.execute(&sql).await.map_err(diag)?;
    point_hist.record_duration(begin.elapsed())?;
    if out.row_li.is_empty() {
      return Err(Error::Input(String::from("live point get missed a row")));
    }
  }
  let elapsed = started.elapsed().as_secs_f64();
  let point_get_tps = if elapsed <= f64::EPSILON {
    0.0
  } else {
    scale.oltp_op_cnt as f64 / elapsed
  };

  let mut scan_hist = Hist::new()?;
  let expected_row_cnt = row_cnt.min(32);
  for _ in 0..16 {
    let begin = Instant::now();
    let out = session
      .execute("SELECT id FROM live_bench WHERE id < 32")
      .await
      .map_err(diag)?;
    scan_hist.record_duration(begin.elapsed())?;
    if out.row_li.len() < expected_row_cnt {
      return Err(Error::Input(String::from("live range scan lost rows")));
    }
  }

  drop(session);
  instance.shutdown().await?;

  let point_get = point_hist.summary();
  let range_scan = scan_hist.summary();
  report.live = true;
  report.push(
    DIM,
    "point_get_p50",
    point_get.p50_us,
    "us",
    "live TiKV endpoint",
  );
  report.push(DIM, "point_get_p99", point_get.p99_us, "us", String::new());
  report.push(DIM, "point_get_tps", point_get_tps, "op/s", String::new());
  report.push(
    DIM,
    "range_scan_p50",
    range_scan.p50_us,
    "us",
    String::new(),
  );
  report.push(DIM, "row_cnt", row_cnt as f64, "row", String::new());
  report.check(
    "live_samples",
    point_get.count == scale.oltp_op_cnt as u64,
    format!("{} samples", point_get.count),
  );
  Ok(LiveOut {
    point_get,
    point_get_tps,
    range_scan,
    row_cnt,
  })
}
