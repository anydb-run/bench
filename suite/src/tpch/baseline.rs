//! Offline TiDB baseline loader for single-target TPC-H runs.

use std::{fs, path::Path};

use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::{
  error::{Error, Result},
  report::{req_f64, req_u8, req_u32},
  tpch::measure::{TpchMeasurement, TpchOp},
};

const BASELINE_LABEL: &str = "tpch baseline";

/// Reference TiDB measurements loaded from a prior paired TPC-H JSON report.
#[derive(Debug, Clone)]
pub struct TpchTiDbBaseline {
  /// Scale factor recorded by the baseline report.
  pub scale_factor: u32,
  /// Warm repetitions recorded by the baseline report.
  pub warm_repeat_cnt: u32,
  /// Per-query TiDB cold latencies in seconds.
  pub cold: TpchMeasurement,
  /// Per-query TiDB warm latencies in seconds.
  pub warm: TpchMeasurement,
}

/// Reads TiDB cold and warm latencies from a paired TPC-H JSON report.
///
/// # Errors
///
/// Returns an input error when the file cannot be read or lacks required fields.
pub fn load_tidb_baseline(path: &Path) -> Result<TpchTiDbBaseline> {
  let text = fs::read_to_string(path)
    .map_err(|err| Error::Input(format!("read tpch baseline {}: {err}", path.display())))?;
  let root: Value = from_str(&text)
    .map_err(|err| Error::Input(format!("parse tpch baseline {}: {err}", path.display())))?;
  let scale_factor = req_u32(&root, "scale_factor", BASELINE_LABEL, path)?;
  let warm_repeat_cnt = req_u32(&root, "warm_repeat_cnt", BASELINE_LABEL, path)?;
  let row_li = root
    .get("row_li")
    .and_then(JsonContainerTrait::as_array)
    .ok_or_else(|| Error::Input(format!("tpch baseline {} lacks row_li", path.display())))?;
  let mut cold = TpchMeasurement::default();
  let mut warm = TpchMeasurement::default();
  for row in row_li {
    let idx = req_u8(row, "query_index", BASELINE_LABEL, path)?;
    let cold_ms = req_f64(row, "tidb_cold_ms", BASELINE_LABEL, path)?;
    let warm_ms = req_f64(row, "tidb_warm_ms", BASELINE_LABEL, path)?;
    cold.insert_op(TpchOp {
      query_index: idx,
      avg_s: cold_ms / 1_000.0,
    })?;
    warm.insert_op(TpchOp {
      query_index: idx,
      avg_s: warm_ms / 1_000.0,
    })?;
  }
  if cold.op_li.is_empty() {
    return Err(Error::Input(format!(
      "tpch baseline {} has no query rows",
      path.display()
    )));
  }
  Ok(TpchTiDbBaseline {
    scale_factor,
    warm_repeat_cnt,
    cold,
    warm,
  })
}
