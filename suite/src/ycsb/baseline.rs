//! Offline TiDB baseline loader for single-target `go-ycsb` runs.

use std::{fs, path::Path};

use ihash::HashMap;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::{
  error::{Error, Result},
  report::{req_f64, req_str, req_u32, req_u64},
  target::Target,
  ycsb::{
    Workload,
    measurement::{Measurement, OpLatency},
    report::{RunParam, Sample},
  },
};

const BASELINE_LABEL: &str = "ycsb baseline";

/// Reference TiDB measurements loaded from a prior paired YCSB JSON report.
#[derive(Debug, Clone)]
pub struct YcsbTiDbBaseline {
  /// Rows loaded per workload in the baseline report.
  pub record_cnt: u64,
  /// Measured operations per invocation in the baseline report.
  pub op_cnt: u64,
  /// Warm-up seconds recorded by the baseline report.
  pub warmup_s: u64,
  /// TiDB samples keyed by `(workload, thread_cnt)`.
  pub sample_map: HashMap<(Workload, u32), Sample>,
}

/// Reads TiDB samples from a paired YCSB JSON report.
///
/// # Errors
///
/// Returns an input error when the file cannot be read or lacks required fields.
pub fn load_tidb_baseline(path: &Path) -> Result<YcsbTiDbBaseline> {
  let text = fs::read_to_string(path)
    .map_err(|err| Error::Input(format!("read ycsb baseline {}: {err}", path.display())))?;
  let root: Value = from_str(&text)
    .map_err(|err| Error::Input(format!("parse ycsb baseline {}: {err}", path.display())))?;
  let record_cnt = req_u64(&root, "record_cnt", BASELINE_LABEL, path)?;
  let op_cnt = req_u64(&root, "op_cnt", BASELINE_LABEL, path)?;
  let warmup_s = req_u64(&root, "warmup_s", BASELINE_LABEL, path)?;
  let param = RunParam {
    record_cnt,
    op_cnt,
    warmup_s,
  };
  let row_li = root
    .get("row_li")
    .and_then(JsonContainerTrait::as_array)
    .ok_or_else(|| Error::Input(format!("ycsb baseline {} lacks row_li", path.display())))?;
  let mut sample_map = HashMap::default();
  for row in row_li {
    let tidb = row.get("tidb").ok_or_else(|| {
      Error::Input(format!(
        "ycsb baseline {} row lacks tidb object",
        path.display()
      ))
    })?;
    let workload_raw = req_str(tidb, "workload", BASELINE_LABEL, path)?;
    let workload = Workload::parse(workload_raw).ok_or_else(|| {
      Error::Input(format!(
        "ycsb baseline {} unknown workload `{workload_raw}`",
        path.display()
      ))
    })?;
    let thread_cnt = req_u32(tidb, "thread_cnt", BASELINE_LABEL, path)?;
    let output_path = tidb
      .get("output_path")
      .and_then(JsonValueTrait::as_str)
      .unwrap_or("")
      .to_owned();
    let op_arr = tidb
      .get("op_li")
      .and_then(JsonContainerTrait::as_array)
      .ok_or_else(|| {
        Error::Input(format!(
          "ycsb baseline {} {} {}T lacks op_li",
          path.display(),
          workload.name(),
          thread_cnt
        ))
      })?;
    let mut op_li = Vec::with_capacity(op_arr.len());
    for op in op_arr {
      op_li.push(parse_op(op, path)?);
    }
    let sample = Sample::from_measurement(
      Target::TiDb,
      workload,
      thread_cnt,
      output_path,
      Measurement { op_li },
    )?
    .with_run_param(param);
    sample_map.insert((workload, thread_cnt), sample);
  }
  if sample_map.is_empty() {
    return Err(Error::Input(format!(
      "ycsb baseline {} has no TiDB rows",
      path.display()
    )));
  }
  Ok(YcsbTiDbBaseline {
    record_cnt,
    op_cnt,
    warmup_s,
    sample_map,
  })
}

fn parse_op(obj: &Value, path: &Path) -> Result<OpLatency> {
  Ok(OpLatency {
    op: req_str(obj, "op", BASELINE_LABEL, path)?.to_owned(),
    takes_s: req_f64(obj, "takes_s", BASELINE_LABEL, path)?,
    count: req_u64(obj, "count", BASELINE_LABEL, path)?,
    ops: req_f64(obj, "ops", BASELINE_LABEL, path)?,
    avg_us: req_f64(obj, "avg_us", BASELINE_LABEL, path)?,
    min_us: req_f64(obj, "min_us", BASELINE_LABEL, path)?,
    max_us: req_f64(obj, "max_us", BASELINE_LABEL, path)?,
    p50_us: req_f64(obj, "p50_us", BASELINE_LABEL, path)?,
    p90_us: req_f64(obj, "p90_us", BASELINE_LABEL, path)?,
    p95_us: req_f64(obj, "p95_us", BASELINE_LABEL, path)?,
    p99_us: req_f64(obj, "p99_us", BASELINE_LABEL, path)?,
    p999_us: req_f64(obj, "p999_us", BASELINE_LABEL, path)?,
    p9999_us: req_f64(obj, "p9999_us", BASELINE_LABEL, path)?,
  })
}
