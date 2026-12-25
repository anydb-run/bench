//! Offline TiDB baseline loader for single-target `ClickBench` runs.

use std::{fs, path::Path};

use ihash::HashMap;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::{
  clickbench::{
    checksum::Checksum,
    diagnose::ResultDiag,
    measure::{ClickBenchSample, WarmSummary},
    query::query,
  },
  error::{Error, Result},
  report::{req_f64, req_u8, req_u32, req_u64},
  target::Target,
};

const BASELINE_LABEL: &str = "clickbench baseline";

/// Reference TiDB measurements loaded from a prior paired `ClickBench` JSON report.
#[derive(Debug, Clone)]
pub struct ClickBenchTiDbBaseline {
  /// Seed row count recorded by the baseline report.
  pub row_cnt: u64,
  /// Warm repetitions recorded by the baseline report.
  pub warm_cnt: u32,
  /// TiDB samples indexed by one-based query number (`1..=43`).
  pub sample_map: HashMap<u8, ClickBenchSample>,
}

/// Reads TiDB latencies and checksums from a paired `ClickBench` JSON report.
///
/// # Errors
///
/// Returns an input error when the file cannot be read or lacks required fields.
pub fn load_tidb_baseline(path: &Path) -> Result<ClickBenchTiDbBaseline> {
  let text = fs::read_to_string(path).map_err(|err| {
    Error::Input(format!(
      "read clickbench baseline {}: {err}",
      path.display()
    ))
  })?;
  let root: Value = from_str(&text).map_err(|err| {
    Error::Input(format!(
      "parse clickbench baseline {}: {err}",
      path.display()
    ))
  })?;
  let row_cnt = req_u64(&root, "row_cnt", BASELINE_LABEL, path)?;
  let warm_cnt = req_u32(&root, "warm_cnt", BASELINE_LABEL, path)?;
  let row_li = root
    .get("row_li")
    .and_then(JsonContainerTrait::as_array)
    .ok_or_else(|| {
      Error::Input(format!(
        "clickbench baseline {} lacks row_li",
        path.display()
      ))
    })?;
  let mut sample_map = HashMap::default();
  for row in row_li {
    let highlight = row
      .get("highlight")
      .and_then(JsonValueTrait::as_bool)
      .unwrap_or(false);
    let tidb = row.get("tidb").ok_or_else(|| {
      Error::Input(format!(
        "clickbench baseline {} row lacks tidb object",
        path.display()
      ))
    })?;
    let idx = req_u8(tidb, "query_index", BASELINE_LABEL, path)?;
    query(Target::TiDb, idx)?;
    let cold_us = req_f64(tidb, "cold_us", BASELINE_LABEL, path)?;
    let warm_count = req_u64(tidb, "warm_count", BASELINE_LABEL, path)?;
    let p50_us = req_f64(tidb, "warm_p50_us", BASELINE_LABEL, path)?;
    let p95_us = req_f64(tidb, "warm_p95_us", BASELINE_LABEL, path)?;
    let p99_us = req_f64(tidb, "warm_p99_us", BASELINE_LABEL, path)?;
    let res_rows = req_u64(tidb, "row_cnt", BASELINE_LABEL, path)?;
    let checksum_hex = tidb
      .get("checksum")
      .and_then(JsonValueTrait::as_str)
      .ok_or_else(|| {
        Error::Input(format!(
          "clickbench baseline {} q{idx} lacks checksum",
          path.display()
        ))
      })?;
    let checksum = Checksum::from_hex(checksum_hex)?;
    sample_map.insert(
      idx,
      ClickBenchSample {
        target: Target::TiDb,
        query_index: idx,
        highlight,
        cold_us,
        warm: WarmSummary {
          count: warm_count,
          p50_us,
          p95_us,
          p99_us,
        },
        row_cnt: res_rows,
        checksum,
        result: ResultDiag::default(),
      },
    );
  }
  if sample_map.is_empty() {
    return Err(Error::Input(format!(
      "clickbench baseline {} has no query rows",
      path.display()
    )));
  }
  Ok(ClickBenchTiDbBaseline {
    row_cnt,
    warm_cnt,
    sample_map,
  })
}
