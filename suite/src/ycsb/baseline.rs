//! Offline TiDB baseline loader for single-target `go-ycsb` runs.

use std::{fs, path::Path};

use ihash::HashMap;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::{
  error::{Error, Result},
  target::Target,
  ycsb::{
    Workload,
    measurement::{Measurement, OpLatency},
    report::{RunParam, Sample},
  },
};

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
  let record_cnt = req_u64(&root, "record_cnt", path)?;
  let op_cnt = req_u64(&root, "op_cnt", path)?;
  let warmup_s = req_u64(&root, "warmup_s", path)?;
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
    let workload_raw = req_str(tidb, "workload", path)?;
    let workload = Workload::parse(workload_raw).ok_or_else(|| {
      Error::Input(format!(
        "ycsb baseline {} unknown workload `{workload_raw}`",
        path.display()
      ))
    })?;
    let thread_cnt = req_u32(tidb, "thread_cnt", path)?;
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
    op: req_str(obj, "op", path)?.to_owned(),
    takes_s: req_f64(obj, "takes_s", path)?,
    count: req_u64(obj, "count", path)?,
    ops: req_f64(obj, "ops", path)?,
    avg_us: req_f64(obj, "avg_us", path)?,
    min_us: req_f64(obj, "min_us", path)?,
    max_us: req_f64(obj, "max_us", path)?,
    p50_us: req_f64(obj, "p50_us", path)?,
    p90_us: req_f64(obj, "p90_us", path)?,
    p95_us: req_f64(obj, "p95_us", path)?,
    p99_us: req_f64(obj, "p99_us", path)?,
    p999_us: req_f64(obj, "p999_us", path)?,
    p9999_us: req_f64(obj, "p9999_us", path)?,
  })
}

fn req_str<'a>(obj: &'a Value, key: &str, path: &Path) -> Result<&'a str> {
  obj
    .get(key)
    .and_then(JsonValueTrait::as_str)
    .ok_or_else(|| Error::Input(format!("ycsb baseline {} lacks {key}", path.display())))
}

fn req_u64(obj: &Value, key: &str, path: &Path) -> Result<u64> {
  obj
    .get(key)
    .and_then(JsonValueTrait::as_u64)
    .ok_or_else(|| Error::Input(format!("ycsb baseline {} lacks {key}", path.display())))
}

fn req_u32(obj: &Value, key: &str, path: &Path) -> Result<u32> {
  let raw = req_u64(obj, key, path)?;
  u32::try_from(raw)
    .map_err(|err| Error::Input(format!("ycsb baseline {} {key}: {err}", path.display())))
}

fn req_f64(obj: &Value, key: &str, path: &Path) -> Result<f64> {
  let val = obj
    .get(key)
    .and_then(JsonValueTrait::as_f64)
    .ok_or_else(|| Error::Input(format!("ycsb baseline {} lacks {key}", path.display())))?;
  if !val.is_finite() || val < 0.0 {
    return Err(Error::Input(format!(
      "ycsb baseline {} invalid {key}: {val}",
      path.display()
    )));
  }
  Ok(val)
}
