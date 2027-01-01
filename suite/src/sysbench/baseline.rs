//! Offline TiDB baseline loader for single-target `sysbench` runs.

use std::{fs, path::Path};

use ihash::HashMap;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::{
  error::{Error, Result},
  report::{req_f64, req_str, req_u32, req_u64},
  sysbench::{SysParam, SysPlan, SysSample, SysStat, SysWorkload},
  target::Target,
};

const BASELINE_LABEL: &str = "sysbench baseline";

/// Reference TiDB measurements loaded from a prior paired sysbench JSON report.
#[derive(Debug, Clone)]
pub struct SysTiDbBaseline {
  /// `sbtest` table count in the baseline report.
  pub table_cnt: u32,
  /// Rows per table in the baseline report.
  pub table_size: u64,
  /// Warm-up seconds recorded by the baseline report.
  pub warmup_s: u64,
  /// Measured seconds recorded by the baseline report.
  pub run_s: u64,
  /// TiDB samples keyed by `(workload, thread_cnt)`.
  pub sample_map: HashMap<(SysWorkload, u32), SysSample>,
}

impl SysTiDbBaseline {
  /// Validates baseline scaling keys and sample coverage against `plan`.
  ///
  /// # Errors
  ///
  /// Returns an input error when `table_cnt`, `table_size`, `warmup_s`, or
  /// `run_s` differ from `plan`, or when any required `(workload, thread_cnt)` sample is missing.
  pub fn verify_plan(&self, plan: &SysPlan) -> Result<()> {
    let config = plan.config();
    if self.table_cnt != config.table_cnt
      || self.table_size != config.table_size
      || self.warmup_s != config.warmup_s
      || self.run_s != config.run_s
    {
      return Err(Error::Input(format!(
        "{BASELINE_LABEL} sizing ({}/{}/{}s/{}s) does not match run ({}/{}/{}s/{}s)",
        self.table_cnt,
        self.table_size,
        self.warmup_s,
        self.run_s,
        config.table_cnt,
        config.table_size,
        config.warmup_s,
        config.run_s
      )));
    }
    for &workload in plan.workload_li() {
      for &thread_cnt in &config.thread_li {
        if !self.sample_map.contains_key(&(workload, thread_cnt)) {
          return Err(Error::Input(format!(
            "{BASELINE_LABEL} lacks TiDB sample for {} {thread_cnt}T",
            workload.name()
          )));
        }
      }
    }
    Ok(())
  }
}

/// Reads TiDB samples from a paired sysbench JSON report.
///
/// # Errors
///
/// Returns an input error when the file cannot be read, lacks required
/// scaling or sample fields, or contains duplicate rows.
pub fn load_tidb_baseline(path: &Path) -> Result<SysTiDbBaseline> {
  let text = fs::read_to_string(path)
    .map_err(|err| Error::Input(format!("read {BASELINE_LABEL} {}: {err}", path.display())))?;
  let root: Value = from_str(&text)
    .map_err(|err| Error::Input(format!("parse {BASELINE_LABEL} {}: {err}", path.display())))?;
  let table_cnt = req_u32(&root, "table_cnt", BASELINE_LABEL, path)?;
  let table_size = req_u64(&root, "table_size", BASELINE_LABEL, path)?;
  let warmup_s = req_u64(&root, "warmup_s", BASELINE_LABEL, path)?;
  let run_s = req_u64(&root, "run_s", BASELINE_LABEL, path)?;
  let param = SysParam {
    table_cnt,
    table_size,
    warmup_s,
    run_s,
  };
  let row_li = root
    .get("row_li")
    .and_then(JsonContainerTrait::as_array)
    .ok_or_else(|| Error::Input(format!("{BASELINE_LABEL} {} lacks row_li", path.display())))?;

  let mut sample_map = HashMap::default();
  for row in row_li {
    let tidb = row.get("tidb").ok_or_else(|| {
      Error::Input(format!(
        "{BASELINE_LABEL} {} row lacks tidb object",
        path.display()
      ))
    })?;
    let target = req_str(tidb, "target", BASELINE_LABEL, path)?;
    if target != Target::TiDb.name() {
      return Err(Error::Input(format!(
        "{BASELINE_LABEL} {} unexpected tidb target `{target}`",
        path.display()
      )));
    }
    let workload_raw = req_str(tidb, "workload", BASELINE_LABEL, path)?;
    let workload = SysWorkload::parse(workload_raw).ok_or_else(|| {
      Error::Input(format!(
        "{BASELINE_LABEL} {} unknown workload `{workload_raw}`",
        path.display()
      ))
    })?;
    let thread_cnt = req_u32(tidb, "thread_cnt", BASELINE_LABEL, path)?;
    let output_path = tidb
      .get("output_path")
      .and_then(JsonValueTrait::as_str)
      .unwrap_or("")
      .to_owned();
    let stat = parse_stat(tidb, path)?;
    let sample =
      SysSample::new(Target::TiDb, workload, thread_cnt, output_path, stat).with_param(param);
    if sample_map.insert((workload, thread_cnt), sample).is_some() {
      return Err(Error::Input(format!(
        "{BASELINE_LABEL} {} duplicate TiDB row for {} {thread_cnt}T",
        path.display(),
        workload.name()
      )));
    }
  }
  if sample_map.is_empty() {
    return Err(Error::Input(format!(
      "{BASELINE_LABEL} {} has no TiDB rows",
      path.display()
    )));
  }
  Ok(SysTiDbBaseline {
    table_cnt,
    table_size,
    warmup_s,
    run_s,
    sample_map,
  })
}

fn parse_stat(tidb: &Value, path: &Path) -> Result<SysStat> {
  Ok(SysStat {
    total_time_s: req_f64(tidb, "total_time_s", BASELINE_LABEL, path)?,
    event_cnt: req_u64(tidb, "event_cnt", BASELINE_LABEL, path)?,
    txn_per_s: req_f64(tidb, "txn_per_s", BASELINE_LABEL, path)?,
    query_cnt: req_u64(tidb, "query_cnt", BASELINE_LABEL, path)?,
    query_per_s: req_f64(tidb, "query_per_s", BASELINE_LABEL, path)?,
    ignored_error_cnt: req_u64(tidb, "ignored_error_cnt", BASELINE_LABEL, path)?,
    reconnect_cnt: req_u64(tidb, "reconnect_cnt", BASELINE_LABEL, path)?,
    min_ms: req_f64(tidb, "min_ms", BASELINE_LABEL, path)?,
    avg_ms: req_f64(tidb, "avg_ms", BASELINE_LABEL, path)?,
    max_ms: req_f64(tidb, "max_ms", BASELINE_LABEL, path)?,
    p99_ms: req_f64(tidb, "p99_ms", BASELINE_LABEL, path)?,
    p50_ms: opt_req_f64(tidb, "p50_ms", path)?,
    p95_ms: opt_req_f64(tidb, "p95_ms", path)?,
  })
}

fn opt_req_f64(obj: &Value, key: &str, path: &Path) -> Result<Option<f64>> {
  let val = obj
    .get(key)
    .ok_or_else(|| Error::Input(format!("{BASELINE_LABEL} {} lacks {key}", path.display())))?;
  if val.is_null() {
    Ok(None)
  } else {
    Ok(Some(req_f64(obj, key, BASELINE_LABEL, path)?))
  }
}
