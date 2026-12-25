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
  report::{
    CheckRow, check_value_li, float_value, fmt_geomean, fmt_geomean_x, geomean_positive,
    inverse_positive, opt_float_value, safe_ratio, write_check_li,
  },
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

/// Geometric-mean summary across all completed TPC-H queries.
#[derive(Debug, Clone, PartialEq)]
pub struct TpchSummary {
  /// Number of completed queries.
  pub query_cnt: usize,
  /// Geometric mean of `anydbd / tidb-server` cold latency ratio (lower is better).
  pub cold_ratio_geomean: Option<f64>,
  /// Geometric mean of `anydbd / tidb-server` warm latency ratio (lower is better).
  pub warm_ratio_geomean: Option<f64>,
  /// Geometric mean of `tidb-server / anydbd` cold speedup (higher is better).
  pub cold_speedup_geomean: Option<f64>,
  /// Geometric mean of `tidb-server / anydbd` warm speedup (higher is better; `score_vs_tidb`).
  pub warm_speedup_geomean: Option<f64>,
  /// Geometric mean of warm latency ratio on multi-way join queries.
  pub multi_way_warm_ratio_geomean: Option<f64>,
  /// Geometric mean of warm speedup on multi-way join queries.
  pub multi_way_warm_speedup_geomean: Option<f64>,
  /// Geometric mean of `anydbd` cold latency in milliseconds.
  pub anydb_cold_geomean_ms: Option<f64>,
  /// Geometric mean of `anydbd` warm latency in milliseconds.
  pub anydb_warm_geomean_ms: Option<f64>,
  /// Geometric mean of `tidb-server` warm latency in milliseconds.
  pub tidb_warm_geomean_ms: Option<f64>,
  /// Queries where `anydbd` cold latency is faster than `tidb-server`.
  pub cold_win_cnt: usize,
  /// Queries where `anydbd` warm latency is faster than `tidb-server`.
  pub warm_win_cnt: usize,
}

impl TpchSummary {
  /// Builds the JSON object of the summary.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("query_cnt", u64::try_from(self.query_cnt).unwrap_or(0));
    obj.insert("score_vs_tidb", opt_float_value(self.warm_speedup_geomean));
    obj.insert(
      "cold_ratio_geomean",
      opt_float_value(self.cold_ratio_geomean),
    );
    obj.insert(
      "warm_ratio_geomean",
      opt_float_value(self.warm_ratio_geomean),
    );
    obj.insert(
      "cold_speedup_geomean",
      opt_float_value(self.cold_speedup_geomean),
    );
    obj.insert(
      "warm_speedup_geomean",
      opt_float_value(self.warm_speedup_geomean),
    );
    obj.insert(
      "multi_way_warm_ratio_geomean",
      opt_float_value(self.multi_way_warm_ratio_geomean),
    );
    obj.insert(
      "multi_way_warm_speedup_geomean",
      opt_float_value(self.multi_way_warm_speedup_geomean),
    );
    obj.insert(
      "anydb_cold_geomean_ms",
      opt_float_value(self.anydb_cold_geomean_ms),
    );
    obj.insert(
      "anydb_warm_geomean_ms",
      opt_float_value(self.anydb_warm_geomean_ms),
    );
    obj.insert(
      "tidb_warm_geomean_ms",
      opt_float_value(self.tidb_warm_geomean_ms),
    );
    obj.insert(
      "cold_win_cnt",
      u64::try_from(self.cold_win_cnt).unwrap_or(0),
    );
    obj.insert(
      "warm_win_cnt",
      u64::try_from(self.warm_win_cnt).unwrap_or(0),
    );
    obj.into_value()
  }

  /// Formats a concise single-line summary for CLI logs.
  #[must_use]
  pub fn one_line(&self) -> String {
    format!(
      "geomean score_vs_tidb={} (cold_ratio={}, warm_ratio={}, multi_way_warm_ratio={}, wins={}/{})",
      fmt_geomean_x(self.warm_speedup_geomean),
      fmt_geomean_x(self.cold_ratio_geomean),
      fmt_geomean_x(self.warm_ratio_geomean),
      fmt_geomean_x(self.multi_way_warm_ratio_geomean),
      self.warm_win_cnt,
      self.query_cnt
    )
  }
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
        cold_ratio: safe_ratio(anydb_cold_ms, tidb_cold_ms),
        anydb_warm_ms,
        tidb_warm_ms,
        warm_ratio: safe_ratio(anydb_warm_ms, tidb_warm_ms),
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

  /// Computes the geometric-mean summary across all completed queries.
  #[must_use]
  pub fn summary(&self) -> TpchSummary {
    let cold_ratio_geomean = geomean_positive(self.row_li.iter().map(|row| row.cold_ratio));
    let warm_ratio_geomean = geomean_positive(self.row_li.iter().map(|row| row.warm_ratio));
    let cold_speedup_geomean = geomean_positive(
      self
        .row_li
        .iter()
        .filter_map(|row| inverse_positive(row.cold_ratio)),
    );
    let warm_speedup_geomean = geomean_positive(
      self
        .row_li
        .iter()
        .filter_map(|row| inverse_positive(row.warm_ratio)),
    );
    let multi_way_warm_ratio_geomean = geomean_positive(
      self
        .row_li
        .iter()
        .filter(|row| row.multi_way_join)
        .map(|row| row.warm_ratio),
    );
    let multi_way_warm_speedup_geomean = geomean_positive(
      self
        .row_li
        .iter()
        .filter(|row| row.multi_way_join)
        .filter_map(|row| inverse_positive(row.warm_ratio)),
    );
    let anydb_cold_geomean_ms = geomean_positive(self.row_li.iter().map(|row| row.anydb_cold_ms));
    let anydb_warm_geomean_ms = geomean_positive(self.row_li.iter().map(|row| row.anydb_warm_ms));
    let tidb_warm_geomean_ms = geomean_positive(self.row_li.iter().map(|row| row.tidb_warm_ms));
    let cold_win_cnt = self
      .row_li
      .iter()
      .filter(|row| row.anydb_cold_ms < row.tidb_cold_ms)
      .count();
    let warm_win_cnt = self
      .row_li
      .iter()
      .filter(|row| row.anydb_warm_ms < row.tidb_warm_ms)
      .count();
    TpchSummary {
      query_cnt: self.row_li.len(),
      cold_ratio_geomean,
      warm_ratio_geomean,
      cold_speedup_geomean,
      warm_speedup_geomean,
      multi_way_warm_ratio_geomean,
      multi_way_warm_speedup_geomean,
      anydb_cold_geomean_ms,
      anydb_warm_geomean_ms,
      tidb_warm_geomean_ms,
      cold_win_cnt,
      warm_win_cnt,
    }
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
    let summary = self.summary();
    let _ = writeln!(out, "## Summary (Geometric Mean)");
    let _ = writeln!(out);
    let _ = writeln!(out, "| metric | value | direction |");
    let _ = writeln!(out, "|---|---:|---|");
    let _ = writeln!(
      out,
      "| score_vs_tidb (warm speedup geomean) | {} | higher is better (> 1.0x beats TiDB) |",
      fmt_geomean_x(summary.warm_speedup_geomean)
    );
    let _ = writeln!(
      out,
      "| cold ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.cold_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| warm ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.warm_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| multi-way join warm ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.multi_way_warm_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| anydbd cold geomean ms | {} | lower is better |",
      fmt_geomean(summary.anydb_cold_geomean_ms)
    );
    let _ = writeln!(
      out,
      "| anydbd warm geomean ms | {} | lower is better |",
      fmt_geomean(summary.anydb_warm_geomean_ms)
    );
    let _ = writeln!(
      out,
      "| tidb warm geomean ms | {} | baseline |",
      fmt_geomean(summary.tidb_warm_geomean_ms)
    );
    let _ = writeln!(
      out,
      "| wins (cold / warm) | {}/{} / {}/{} | higher is better |",
      summary.cold_win_cnt, summary.query_cnt, summary.warm_win_cnt, summary.query_cnt
    );
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| query | multi-way join | anydbd cold ms | tidb cold ms | ratio | anydbd warm ms | tidb warm ms | ratio |"
    );
    let _ = writeln!(out, "|---|---|---:|---:|---:|---:|---:|---:|");
    let mut fmt_a = FloatBuffer::new();
    let mut fmt_b = FloatBuffer::new();
    let mut fmt_r = FloatBuffer::new();
    for row in &self.row_li {
      let _ = write!(
        out,
        "| {} | {} | {} | {} | {} |",
        row.name,
        if row.multi_way_join { "yes" } else { "" },
        fmt_a.format(row.anydb_cold_ms),
        fmt_b.format(row.tidb_cold_ms),
        fmt_r.format(row.cold_ratio),
      );
      let _ = writeln!(
        out,
        " {} | {} | {} |",
        fmt_a.format(row.anydb_warm_ms),
        fmt_b.format(row.tidb_warm_ms),
        fmt_r.format(row.warm_ratio),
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
    obj.insert("summary", self.summary().to_value());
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
