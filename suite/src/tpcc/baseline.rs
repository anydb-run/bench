//! Offline TiDB baseline loader for single-target `go-tpc` TPC-C runs.

use std::{fs, path::Path};

use ihash::HashMap;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::{
  error::{Error, Result},
  report::{req_f64, req_str, req_u32, req_u64},
  target::Target,
  tpcc::{TpccMeasurement, TpccOp, TpccParam, TpccPlan, TpccSample, Tpmc},
};

const BASELINE_LABEL: &str = "tpcc baseline";

/// Reference TiDB measurements loaded from a prior paired TPC-C JSON report.
#[derive(Debug, Clone)]
pub struct TpccTiDbBaseline {
  /// Compared warehouse counts in the baseline report.
  pub warehouse_li: Vec<u32>,
  /// Warm-up seconds recorded by the baseline report.
  pub warmup_s: u64,
  /// Measured seconds recorded by the baseline report.
  pub run_s: u64,
  /// TiDB samples keyed by `(warehouse_cnt, thread_cnt)`.
  pub sample_map: HashMap<(u32, u32), TpccSample>,
}

impl TpccTiDbBaseline {
  /// Validates baseline scaling keys and sample coverage against `plan`.
  ///
  /// # Errors
  ///
  /// Returns an input error when `warehouse_li`, `warmup_s`, or `run_s` differ
  /// from `plan`, or when any required `(warehouse_cnt, thread_cnt)` sample is missing.
  pub fn verify_plan(&self, plan: &TpccPlan) -> Result<()> {
    let config = plan.config();
    if self.warehouse_li != config.warehouse_li
      || self.warmup_s != config.warmup_s
      || self.run_s != config.run_s
    {
      return Err(Error::Input(format!(
        "{BASELINE_LABEL} sizing ({:?}/{}s/{}s) does not match run ({:?}/{}s/{}s)",
        self.warehouse_li,
        self.warmup_s,
        self.run_s,
        config.warehouse_li,
        config.warmup_s,
        config.run_s
      )));
    }
    for &warehouse_cnt in &config.warehouse_li {
      for &thread_cnt in &config.thread_li {
        if !self.sample_map.contains_key(&(warehouse_cnt, thread_cnt)) {
          return Err(Error::Input(format!(
            "{BASELINE_LABEL} lacks TiDB sample for {warehouse_cnt}W {thread_cnt}T"
          )));
        }
      }
    }
    Ok(())
  }
}

/// Reads TiDB samples from a paired TPC-C JSON report.
///
/// # Errors
///
/// Returns an input error when the file cannot be read, lacks required
/// scaling or sample fields, or contains duplicate rows.
pub fn load_tidb_baseline(path: &Path) -> Result<TpccTiDbBaseline> {
  let text = fs::read_to_string(path)
    .map_err(|err| Error::Input(format!("read {BASELINE_LABEL} {}: {err}", path.display())))?;
  let root: Value = from_str(&text)
    .map_err(|err| Error::Input(format!("parse {BASELINE_LABEL} {}: {err}", path.display())))?;
  let warehouse_arr = root
    .get("warehouse_li")
    .and_then(JsonContainerTrait::as_array)
    .ok_or_else(|| {
      Error::Input(format!(
        "{BASELINE_LABEL} {} lacks warehouse_li",
        path.display()
      ))
    })?;
  let mut warehouse_li = Vec::with_capacity(warehouse_arr.len());
  for item in warehouse_arr {
    let raw = item.as_u64().ok_or_else(|| {
      Error::Input(format!(
        "{BASELINE_LABEL} {} non-integer warehouse count",
        path.display()
      ))
    })?;
    let warehouse_cnt = u32::try_from(raw).map_err(|err| {
      Error::Input(format!(
        "{BASELINE_LABEL} {} warehouse_cnt: {err}",
        path.display()
      ))
    })?;
    warehouse_li.push(warehouse_cnt);
  }
  if warehouse_li.is_empty() {
    return Err(Error::Input(format!(
      "{BASELINE_LABEL} {} has empty warehouse_li",
      path.display()
    )));
  }
  let warmup_s = req_u64(&root, "warmup_s", BASELINE_LABEL, path)?;
  let run_s = req_u64(&root, "run_s", BASELINE_LABEL, path)?;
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
    let warehouse_cnt = req_u32(tidb, "warehouse_cnt", BASELINE_LABEL, path)?;
    let thread_cnt = req_u32(tidb, "thread_cnt", BASELINE_LABEL, path)?;
    let output_path = tidb
      .get("output_path")
      .and_then(JsonValueTrait::as_str)
      .unwrap_or("")
      .to_owned();
    let tpmc = parse_tpmc(tidb, path)?;
    let op_arr = tidb
      .get("op_li")
      .and_then(JsonContainerTrait::as_array)
      .ok_or_else(|| {
        Error::Input(format!(
          "{BASELINE_LABEL} {} {warehouse_cnt}W {thread_cnt}T lacks op_li",
          path.display()
        ))
      })?;
    if op_arr.is_empty() {
      return Err(Error::Input(format!(
        "{BASELINE_LABEL} {} {warehouse_cnt}W {thread_cnt}T has empty op_li",
        path.display()
      )));
    }
    let mut op_li = Vec::with_capacity(op_arr.len());
    for op in op_arr {
      op_li.push(parse_op(op, path)?);
    }
    let sample = TpccSample::new(
      Target::TiDb,
      warehouse_cnt,
      thread_cnt,
      output_path,
      TpccMeasurement { op_li, tpmc },
    )
    .with_param(TpccParam {
      warehouse_cnt,
      thread_cnt,
      warmup_s,
      run_s,
    });
    if sample_map
      .insert((warehouse_cnt, thread_cnt), sample)
      .is_some()
    {
      return Err(Error::Input(format!(
        "{BASELINE_LABEL} {} duplicate TiDB row for {warehouse_cnt}W {thread_cnt}T",
        path.display()
      )));
    }
  }
  if sample_map.is_empty() {
    return Err(Error::Input(format!(
      "{BASELINE_LABEL} {} has no TiDB rows",
      path.display()
    )));
  }
  Ok(TpccTiDbBaseline {
    warehouse_li,
    warmup_s,
    run_s,
    sample_map,
  })
}

fn parse_tpmc(tidb: &Value, path: &Path) -> Result<Option<Tpmc>> {
  let obj = tidb.get("tpmc").ok_or_else(|| {
    Error::Input(format!(
      "{BASELINE_LABEL} {} lacks tpmc field",
      path.display()
    ))
  })?;
  if obj.is_null() {
    return Ok(None);
  }
  Ok(Some(Tpmc {
    tpm_c: req_f64(obj, "tpm_c", BASELINE_LABEL, path)?,
    tpm_total: req_f64(obj, "tpm_total", BASELINE_LABEL, path)?,
    efficiency_pct: req_f64(obj, "efficiency_pct", BASELINE_LABEL, path)?,
  }))
}

fn parse_op(obj: &Value, path: &Path) -> Result<TpccOp> {
  Ok(TpccOp {
    op: req_str(obj, "op", BASELINE_LABEL, path)?.to_owned(),
    takes_s: req_f64(obj, "takes_s", BASELINE_LABEL, path)?,
    count: req_u64(obj, "count", BASELINE_LABEL, path)?,
    tpm: req_f64(obj, "tpm", BASELINE_LABEL, path)?,
    avg_ms: req_f64(obj, "avg_ms", BASELINE_LABEL, path)?,
    p50_ms: req_f64(obj, "p50_ms", BASELINE_LABEL, path)?,
    p90_ms: req_f64(obj, "p90_ms", BASELINE_LABEL, path)?,
    p95_ms: req_f64(obj, "p95_ms", BASELINE_LABEL, path)?,
    p99_ms: req_f64(obj, "p99_ms", BASELINE_LABEL, path)?,
    p999_ms: req_f64(obj, "p999_ms", BASELINE_LABEL, path)?,
    max_ms: req_f64(obj, "max_ms", BASELINE_LABEL, path)?,
  })
}
