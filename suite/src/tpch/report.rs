//! Paired TPC-H comparison report with JSON and Markdown projections.
//!
//! Cold latency is the mean of the one cold execution of each query; warm
//! latency is the mean of the repeated warm executions. The report marks the
//! eleven multi-way join queries so their ratios can be read separately.

use std::{
  fmt::Write,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, Object, Value, to_string_pretty};
use zmij::Buffer as FloatBuffer;

use crate::{
  env_check::EnvInfo,
  error::{Error, Result},
  report::{CheckRow, check_value_li, float_value, write_check_li},
  target::Target,
  tpch::{
    measure::TpchMeasurement,
    query::{QUERY_CNT, QUERY_LI},
  },
};

/// Workload parameters attached to the report.
#[derive(Debug, Clone, Copy)]
pub struct TpchParam {
  /// TPC-H scale factor.
  pub scale_factor: u32,
  /// Warm repetitions per query.
  pub warm_repeat_cnt: u32,
  /// Cold executions in total.
  pub cold_count: u64,
  /// Warm executions in total.
  pub warm_count: u64,
}

/// One target's cold and warm measurements.
#[derive(Debug, Clone, Copy)]
pub struct TpchRun<'a> {
  /// Measured endpoint.
  pub target: Target,
  /// Cold measurement.
  pub cold: &'a TpchMeasurement,
  /// Warm measurement.
  pub warm: &'a TpchMeasurement,
}

/// One query compared across both targets.
#[derive(Debug, Clone)]
pub struct TpchPairRow {
  /// One-based query number.
  pub query_index: u8,
  /// `go-tpc` query name.
  pub name: &'static str,
  /// Whether the query joins three or more tables.
  pub multi_way_join: bool,
  /// AnyDB cold mean in milliseconds.
  pub anydb_cold_ms: f64,
  /// TiDB cold mean in milliseconds.
  pub tidb_cold_ms: f64,
  /// `anydbd / tidb-server` cold ratio.
  pub cold_ratio: f64,
  /// AnyDB warm mean in milliseconds.
  pub anydb_warm_ms: f64,
  /// TiDB warm mean in milliseconds.
  pub tidb_warm_ms: f64,
  /// `anydbd / tidb-server` warm ratio.
  pub warm_ratio: f64,
}

/// Complete TPC-H comparison report.
#[derive(Debug, Clone)]
pub struct TpchReport {
  /// Report title.
  pub title: String,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
  /// Workload parameters.
  pub param: TpchParam,
  /// Paired comparison rows.
  pub row_li: Vec<TpchPairRow>,
  /// Assertions executed by the run.
  pub check_li: Vec<CheckRow>,
  /// Optional preflight environment metadata.
  pub env: Option<EnvInfo>,
  /// Expected TPC-H query indices in execution order.
  expected_query_li: Vec<u8>,
}

impl TpchReport {
  /// Builds an empty report from `param`.
  #[must_use]
  pub fn new(param: TpchParam) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      title: String::from("go-tpc tpch 22 queries anydbd vs tidb-server"),
      generated_unix_s,
      param,
      row_li: Vec::with_capacity(QUERY_CNT),
      check_li: Vec::new(),
      env: None,
      expected_query_li: QUERY_LI.iter().map(|q| q.index).collect(),
    }
  }

  /// Attaches preflight environment metadata to the report.
  #[must_use]
  pub fn with_env(mut self, env: EnvInfo) -> Self {
    self.env = Some(env);
    self
  }

  /// Overrides the expected query subset reported and asserted by `finish`.
  #[must_use]
  pub fn with_query_li(mut self, query_li: Vec<u8>) -> Self {
    if !query_li.is_empty() {
      self.expected_query_li = query_li;
    }
    self
  }

  /// Appends one target pair and its assertions.
  ///
  /// # Errors
  ///
  /// Returns an input error for a reversed target order.
  pub fn push_pair(&mut self, anydb: TpchRun<'_>, tidb: TpchRun<'_>) -> Result<()> {
    if !anydb.target.is_anydb() || tidb.target != Target::TiDb {
      return Err(Error::Input(String::from(
        "pair must hold the anydbd run first and the tidb-server run second",
      )));
    }
    let expected = self.expected_query_li.clone();
    for idx in expected {
      let Some(query) = QUERY_LI.iter().copied().find(|q| q.index == idx) else {
        continue;
      };
      let cold_anydb = anydb.cold.op(query.index);
      let cold_tidb = tidb.cold.op(query.index);
      let warm_anydb = anydb.warm.op(query.index);
      let warm_tidb = tidb.warm.op(query.index);
      let (Some(cold_anydb), Some(cold_tidb), Some(warm_anydb), Some(warm_tidb)) =
        (cold_anydb, cold_tidb, warm_anydb, warm_tidb)
      else {
        self.check(
          "query_coverage",
          false,
          format!("{} is absent from a TPC-H summary", query.name),
        );
        continue;
      };
      let anydb_cold_ms = cold_anydb.avg_s * 1_000.0;
      let tidb_cold_ms = cold_tidb.avg_s * 1_000.0;
      let anydb_warm_ms = warm_anydb.avg_s * 1_000.0;
      let tidb_warm_ms = warm_tidb.avg_s * 1_000.0;
      self.check(
        "latency_finite",
        anydb_cold_ms.is_finite()
          && tidb_cold_ms.is_finite()
          && anydb_warm_ms.is_finite()
          && tidb_warm_ms.is_finite()
          && anydb_cold_ms >= 0.0
          && tidb_cold_ms >= 0.0
          && anydb_warm_ms >= 0.0
          && tidb_warm_ms >= 0.0,
        format!(
          "{}: cold {anydb_cold_ms}/{tidb_cold_ms} ms, warm {anydb_warm_ms}/{tidb_warm_ms} ms",
          query.name
        ),
      );
      self.row_li.push(TpchPairRow {
        query_index: query.index,
        name: query.name,
        multi_way_join: query.multi_way_join,
        anydb_cold_ms,
        tidb_cold_ms,
        cold_ratio: ratio(anydb_cold_ms, tidb_cold_ms),
        anydb_warm_ms,
        tidb_warm_ms,
        warm_ratio: ratio(anydb_warm_ms, tidb_warm_ms),
      });
    }
    Ok(())
  }

  /// Appends one named assertion.
  pub fn check(&mut self, name: &'static str, passed: bool, detail: impl Into<String>) {
    self.check_li.push(CheckRow {
      name,
      passed,
      detail: detail.into(),
    });
  }

  /// Records the result of the SF1 output check.
  pub fn check_output(&mut self, passed: bool, detail: impl Into<String>) {
    self.check("tpch_output_check", passed, detail);
  }

  /// Appends the run-wide coverage assertion.
  pub fn finish(&mut self) {
    let expected_cnt = self.expected_query_li.len();
    self.check(
      "query_coverage",
      self.row_li.len() == expected_cnt,
      format!("{} of {expected_cnt} queries", self.row_li.len()),
    );
    self.check(
      "warm_latency_measured",
      self
        .row_li
        .iter()
        .any(|row| row.anydb_warm_ms > 0.0 || row.tidb_warm_ms > 0.0),
      String::from("go-tpc reports two decimal places of seconds"),
    );
  }

  /// Whether every assertion passed.
  #[must_use]
  pub fn passed(&self) -> bool {
    self.check_li.iter().all(|check| check.passed)
  }

  /// Renders the report as Markdown.
  #[must_use]
  pub fn to_markdown(&self) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# {}", self.title);
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "- scale factor: `{}`\n- warm repetitions: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.param.scale_factor,
      self.param.warm_repeat_cnt,
      self.generated_unix_s,
      self.check_li.iter().filter(|check| check.passed).count(),
      self.check_li.len()
    );
    let _ = writeln!(out);
    if let Some(env) = &self.env {
      env.write_markdown(&mut out);
    }
    let _ = writeln!(
      out,
      "| query | multi-way join | anydbd cold ms | tidb cold ms | ratio | anydbd warm ms | tidb warm ms | ratio |"
    );
    let _ = writeln!(out, "|---|---|---:|---:|---:|---:|---:|---:|");
    let mut fmt = FloatBuffer::new();
    for row in &self.row_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {} | {} | {} |",
        row.name,
        if row.multi_way_join { "yes" } else { "" },
        fmt.format(row.anydb_cold_ms).to_owned(),
        fmt.format(row.tidb_cold_ms).to_owned(),
        fmt.format(row.cold_ratio).to_owned(),
        fmt.format(row.anydb_warm_ms).to_owned(),
        fmt.format(row.tidb_warm_ms).to_owned(),
        fmt.format(row.warm_ratio).to_owned()
      );
    }
    let _ = writeln!(out);
    write_check_li(&mut out, &self.check_li);
    out
  }

  /// Renders the report as pretty JSON.
  ///
  /// # Errors
  ///
  /// Returns a serialization failure.
  pub fn to_json(&self) -> Result<String> {
    Ok(to_string_pretty(&self.to_value())?)
  }

  /// Builds the JSON document.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("title", self.title.as_str());
    obj.insert("generated_unix_s", self.generated_unix_s);
    obj.insert("scale_factor", u64::from(self.param.scale_factor));
    obj.insert("warm_repeat_cnt", u64::from(self.param.warm_repeat_cnt));
    obj.insert("cold_count", self.param.cold_count);
    obj.insert("warm_count", self.param.warm_count);
    let mut row_li = Array::new();
    for row in &self.row_li {
      row_li.push(row.to_value());
    }
    obj.insert("row_li", row_li);
    obj.insert("check_li", check_value_li(&self.check_li));
    if let Some(env) = &self.env {
      obj.insert("env", env.to_value());
    }
    obj.into_value()
  }
}

impl TpchPairRow {
  /// Builds the JSON object of one pair.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("query_index", u64::from(self.query_index));
    obj.insert("name", self.name);
    obj.insert("multi_way_join", self.multi_way_join);
    obj.insert("anydb_cold_ms", float_value(self.anydb_cold_ms));
    obj.insert("tidb_cold_ms", float_value(self.tidb_cold_ms));
    obj.insert("cold_ratio", float_value(self.cold_ratio));
    obj.insert("anydb_warm_ms", float_value(self.anydb_warm_ms));
    obj.insert("tidb_warm_ms", float_value(self.tidb_warm_ms));
    obj.insert("warm_ratio", float_value(self.warm_ratio));
    obj.into_value()
  }
}

/// Safe latency ratio.
fn ratio(numerator: f64, denominator: f64) -> f64 {
  if denominator <= f64::EPSILON {
    0.0
  } else {
    numerator / denominator
  }
}
