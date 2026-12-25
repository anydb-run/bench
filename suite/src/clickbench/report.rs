//! Paired `ClickBench` comparison report with JSON and Markdown projections.

use std::{
  fmt::Write,
  fs::{create_dir_all, write},
  io,
  path::Path,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, Object, Value, to_string_pretty};
use zmij::Buffer as FloatBuffer;

use crate::{
  clickbench::{
    config::ClickBenchConfig,
    diagnose::{QueryDiag, TargetDiag},
    measure::ClickBenchSample,
    query::{HIGHLIGHT_LI, QUERY_CNT},
  },
  env_check::EnvInfo,
  error::{Error, Result},
  report::{
    CheckRow, check_value_li, float_value, fmt_geomean, fmt_geomean_x, geomean_positive,
    inverse_positive, opt_float_value, safe_ratio, write_check_li,
  },
  target::Target,
};

/// Queries whose result multiset is engine-dependent.
///
/// Q18 returns an engine-chosen subset because its `LIMIT` has no
/// `ORDER BY`; Q19 groups tied counts by minute; Q26 orders by a phrase value
/// shared by several rows; Q41 and Q42 select sparse hash matches with an
/// `OFFSET`. The comparator checks their row counts but does not require
/// identical rows.
pub const UNSTABLE_QUERY_LI: [u8; 5] = [18, 19, 26, 41, 42];

/// Workload parameters attached to the report.
#[derive(Debug, Clone, Copy)]
pub struct ClickBenchParam {
  /// Seed rows per target.
  pub row_cnt: u64,
  /// Rows per multi-row `INSERT`.
  pub chunk_row_cnt: u64,
  /// Warm repetitions per query.
  pub warm_cnt: u32,
}

/// One query compared across both targets.
#[derive(Debug, Clone)]
pub struct ClickBenchPairRow {
  /// One-based query number.
  pub query_index: u8,
  /// Whether the query is a highlighted heavy scan.
  pub highlight: bool,
  /// AnyDB sample.
  pub anydb: ClickBenchSample,
  /// TiDB sample.
  pub tidb: ClickBenchSample,
  /// Whether both targets returned the same row multiset.
  pub checksum_match: bool,
  /// Whether both targets returned the same number of rows.
  pub row_cnt_match: bool,
  /// `anydbd / tidb-server` cold latency ratio.
  pub cold_ratio: f64,
  /// `anydbd / tidb-server` warm p50 ratio.
  pub warm_p50_ratio: f64,
  /// `anydbd / tidb-server` warm p99 ratio.
  pub warm_p99_ratio: f64,
}

/// Geometric-mean summary across all completed ClickBench queries.
#[derive(Debug, Clone, PartialEq)]
pub struct ClickBenchSummary {
  /// Number of completed queries.
  pub query_cnt: usize,
  /// Geometric mean of `anydbd / tidb-server` cold latency ratio (lower is better).
  pub cold_ratio_geomean: Option<f64>,
  /// Geometric mean of `anydbd / tidb-server` warm p50 ratio (lower is better).
  pub warm_p50_ratio_geomean: Option<f64>,
  /// Geometric mean of `anydbd / tidb-server` warm p99 ratio (lower is better).
  pub warm_p99_ratio_geomean: Option<f64>,
  /// Geometric mean of `tidb-server / anydbd` cold speedup (higher is better).
  pub cold_speedup_geomean: Option<f64>,
  /// Geometric mean of `tidb-server / anydbd` warm p50 speedup (higher is better; `score_vs_tidb`).
  pub warm_p50_speedup_geomean: Option<f64>,
  /// Geometric mean of `tidb-server / anydbd` warm p99 speedup (higher is better).
  pub warm_p99_speedup_geomean: Option<f64>,
  /// Geometric mean of `anydbd` cold latency in microseconds.
  pub anydb_cold_geomean_us: Option<f64>,
  /// Geometric mean of `anydbd` warm p50 latency in microseconds.
  pub anydb_warm_p50_geomean_us: Option<f64>,
  /// Geometric mean of `anydbd` warm p99 latency in microseconds.
  pub anydb_warm_p99_geomean_us: Option<f64>,
  /// Geometric mean of `tidb-server` warm p50 latency in microseconds.
  pub tidb_warm_p50_geomean_us: Option<f64>,
  /// Queries where `anydbd` cold latency is faster than `tidb-server`.
  pub cold_win_cnt: usize,
  /// Queries where `anydbd` warm p50 latency is faster than `tidb-server`.
  pub warm_p50_win_cnt: usize,
  /// Queries where `anydbd` warm p99 latency is faster than `tidb-server`.
  pub warm_p99_win_cnt: usize,
}

impl ClickBenchSummary {
  /// Builds the JSON object of the summary.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("query_cnt", u64::try_from(self.query_cnt).unwrap_or(0));
    obj.insert(
      "score_vs_tidb",
      opt_float_value(self.warm_p50_speedup_geomean),
    );
    obj.insert(
      "cold_ratio_geomean",
      opt_float_value(self.cold_ratio_geomean),
    );
    obj.insert(
      "warm_p50_ratio_geomean",
      opt_float_value(self.warm_p50_ratio_geomean),
    );
    obj.insert(
      "warm_p99_ratio_geomean",
      opt_float_value(self.warm_p99_ratio_geomean),
    );
    obj.insert(
      "cold_speedup_geomean",
      opt_float_value(self.cold_speedup_geomean),
    );
    obj.insert(
      "warm_p50_speedup_geomean",
      opt_float_value(self.warm_p50_speedup_geomean),
    );
    obj.insert(
      "warm_p99_speedup_geomean",
      opt_float_value(self.warm_p99_speedup_geomean),
    );
    obj.insert(
      "anydb_cold_geomean_us",
      opt_float_value(self.anydb_cold_geomean_us),
    );
    obj.insert(
      "anydb_warm_p50_geomean_us",
      opt_float_value(self.anydb_warm_p50_geomean_us),
    );
    obj.insert(
      "anydb_warm_p99_geomean_us",
      opt_float_value(self.anydb_warm_p99_geomean_us),
    );
    obj.insert(
      "tidb_warm_p50_geomean_us",
      opt_float_value(self.tidb_warm_p50_geomean_us),
    );
    obj.insert(
      "cold_win_cnt",
      u64::try_from(self.cold_win_cnt).unwrap_or(0),
    );
    obj.insert(
      "warm_p50_win_cnt",
      u64::try_from(self.warm_p50_win_cnt).unwrap_or(0),
    );
    obj.insert(
      "warm_p99_win_cnt",
      u64::try_from(self.warm_p99_win_cnt).unwrap_or(0),
    );
    obj.into_value()
  }

  /// Formats a concise single-line summary for CLI logs.
  #[must_use]
  pub fn one_line(&self) -> String {
    format!(
      "geomean score_vs_tidb={} (cold_speedup={}, p50_ratio={}, p99_ratio={}, p50_wins={}/{})",
      fmt_geomean_x(self.warm_p50_speedup_geomean),
      fmt_geomean_x(self.cold_speedup_geomean),
      fmt_geomean_x(self.warm_p50_ratio_geomean),
      fmt_geomean_x(self.warm_p99_ratio_geomean),
      self.warm_p50_win_cnt,
      self.query_cnt
    )
  }
}

/// Complete `ClickBench` comparison report.
#[derive(Debug, Clone)]
pub struct ClickBenchReport {
  /// Report title.
  pub title: String,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
  /// Workload parameters.
  pub param: ClickBenchParam,
  /// Paired comparison rows.
  pub row_li: Vec<ClickBenchPairRow>,
  /// Raw-cell and column-type diagnostics of failed queries.
  pub diag_li: Vec<QueryDiag>,
  /// Assertions executed by the run.
  pub check_li: Vec<CheckRow>,
  /// Optional preflight environment metadata.
  pub env: Option<EnvInfo>,
  /// Expected query indices in execution order.
  expected_query_li: Vec<u8>,
  /// Whether TiDB samples were loaded from an offline baseline JSON report.
  offline_tidb: bool,
}

impl ClickBenchReport {
  /// Builds an empty report from `config`.
  #[must_use]
  pub fn new(config: &ClickBenchConfig) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      title: String::from("ClickBench 43 queries anydbd vs tidb-server"),
      generated_unix_s,
      param: ClickBenchParam {
        row_cnt: config.row_cnt,
        chunk_row_cnt: config.chunk_row_cnt,
        warm_cnt: config.warm_cnt,
      },
      row_li: Vec::with_capacity(QUERY_CNT),
      diag_li: Vec::new(),
      check_li: Vec::new(),
      env: None,
      expected_query_li: config.selected_query_li(),
      offline_tidb: config.tidb_baseline.is_some(),
    }
  }

  /// Attaches preflight environment metadata to the report.
  #[must_use]
  pub fn with_env(mut self, env: EnvInfo) -> Self {
    self.env = Some(env);
    self
  }

  /// Appends one named assertion.
  pub fn check(&mut self, name: &'static str, passed: bool, detail: impl Into<String>) {
    self.check_li.push(CheckRow {
      name,
      passed,
      detail: detail.into(),
    });
  }

  /// Appends one completed pair and its assertions.
  ///
  /// # Errors
  ///
  /// Returns an input error for a reversed target order or mismatched query
  /// numbers.
  pub fn push_pair(&mut self, anydb: ClickBenchSample, tidb: ClickBenchSample) -> Result<()> {
    if !anydb.target.is_anydb() || tidb.target != Target::TiDb {
      return Err(Error::Input(String::from(
        "pair must hold the anydbd sample first and the tidb-server sample second",
      )));
    }
    if anydb.query_index != tidb.query_index {
      return Err(Error::Input(String::from(
        "pair samples must share one query number",
      )));
    }
    let query_index = anydb.query_index;
    let unstable = UNSTABLE_QUERY_LI.contains(&query_index);
    let checksum_match = anydb.checksum.matches(&tidb.checksum);
    let row_cnt_match = anydb.row_cnt == tidb.row_cnt;
    let passed = if unstable {
      row_cnt_match
    } else {
      checksum_match && row_cnt_match
    };
    self.check(
      "result_checksum",
      passed,
      format!(
        "Q{query_index}{}: anydbd {} rows {}, tidb-server {} rows {}",
        if unstable { " (row count only)" } else { "" },
        anydb.row_cnt,
        anydb.checksum.hex(),
        tidb.row_cnt,
        tidb.checksum.hex()
      ),
    );
    let warm_cnt = u64::from(self.param.warm_cnt);
    let tidb_warm_ok = if self.offline_tidb {
      tidb.warm.count > 0
    } else {
      tidb.warm.count == warm_cnt
    };
    self.check(
      "warm_samples",
      anydb.warm.count == warm_cnt && tidb_warm_ok,
      format!(
        "Q{query_index}: anydbd {} and tidb-server {} of {warm_cnt}",
        anydb.warm.count, tidb.warm.count
      ),
    );
    if !passed {
      self.diag_li.push(QueryDiag {
        query_index,
        anydb: TargetDiag::new(
          anydb.target,
          anydb.row_cnt,
          anydb.checksum.hex(),
          &anydb.result,
        ),
        tidb: TargetDiag::new(tidb.target, tidb.row_cnt, tidb.checksum.hex(), &tidb.result),
      });
    }
    let cold_ratio = safe_ratio(anydb.cold_us, tidb.cold_us);
    let warm_p50_ratio = safe_ratio(anydb.warm.p50_us, tidb.warm.p50_us);
    let warm_p99_ratio = safe_ratio(anydb.warm.p99_us, tidb.warm.p99_us);
    self.row_li.push(ClickBenchPairRow {
      query_index,
      highlight: anydb.highlight,
      anydb,
      tidb,
      checksum_match,
      row_cnt_match,
      cold_ratio,
      warm_p50_ratio,
      warm_p99_ratio,
    });
    Ok(())
  }

  /// Appends the run-wide coverage assertions.
  pub fn finish(&mut self) {
    let strict_cnt = self
      .row_li
      .iter()
      .filter(|row| !UNSTABLE_QUERY_LI.contains(&row.query_index))
      .count();
    let strict_match_cnt = self
      .row_li
      .iter()
      .filter(|row| !UNSTABLE_QUERY_LI.contains(&row.query_index) && row.checksum_match)
      .count();
    let expected_cnt = self.expected_query_li.len();
    let expected_highlight_cnt = self
      .expected_query_li
      .iter()
      .filter(|idx| HIGHLIGHT_LI.contains(idx))
      .count();
    self.check(
      "query_coverage",
      self.row_li.len() == expected_cnt,
      format!("{} of {expected_cnt} queries", self.row_li.len()),
    );
    self.check(
      "checksum_coverage",
      strict_match_cnt == strict_cnt,
      format!("{strict_match_cnt} of {strict_cnt} strict checksums"),
    );
    let highlight_cnt = self.row_li.iter().filter(|row| row.highlight).count();
    self.check(
      "highlight_coverage",
      highlight_cnt == expected_highlight_cnt,
      format!("{highlight_cnt} highlighted queries"),
    );
  }

  /// Computes the geometric-mean summary across all completed queries.
  #[must_use]
  pub fn summary(&self) -> ClickBenchSummary {
    let cold_ratio_geomean = geomean_positive(self.row_li.iter().map(|row| row.cold_ratio));
    let warm_p50_ratio_geomean = geomean_positive(self.row_li.iter().map(|row| row.warm_p50_ratio));
    let warm_p99_ratio_geomean = geomean_positive(self.row_li.iter().map(|row| row.warm_p99_ratio));
    let cold_speedup_geomean = geomean_positive(
      self
        .row_li
        .iter()
        .filter_map(|row| inverse_positive(row.cold_ratio)),
    );
    let warm_p50_speedup_geomean = geomean_positive(
      self
        .row_li
        .iter()
        .filter_map(|row| inverse_positive(row.warm_p50_ratio)),
    );
    let warm_p99_speedup_geomean = geomean_positive(
      self
        .row_li
        .iter()
        .filter_map(|row| inverse_positive(row.warm_p99_ratio)),
    );
    let anydb_cold_geomean_us = geomean_positive(self.row_li.iter().map(|row| row.anydb.cold_us));
    let anydb_warm_p50_geomean_us =
      geomean_positive(self.row_li.iter().map(|row| row.anydb.warm.p50_us));
    let anydb_warm_p99_geomean_us =
      geomean_positive(self.row_li.iter().map(|row| row.anydb.warm.p99_us));
    let tidb_warm_p50_geomean_us =
      geomean_positive(self.row_li.iter().map(|row| row.tidb.warm.p50_us));
    let cold_win_cnt = self
      .row_li
      .iter()
      .filter(|row| row.anydb.cold_us < row.tidb.cold_us)
      .count();
    let warm_p50_win_cnt = self
      .row_li
      .iter()
      .filter(|row| row.anydb.warm.p50_us < row.tidb.warm.p50_us)
      .count();
    let warm_p99_win_cnt = self
      .row_li
      .iter()
      .filter(|row| row.anydb.warm.p99_us < row.tidb.warm.p99_us)
      .count();
    ClickBenchSummary {
      query_cnt: self.row_li.len(),
      cold_ratio_geomean,
      warm_p50_ratio_geomean,
      warm_p99_ratio_geomean,
      cold_speedup_geomean,
      warm_p50_speedup_geomean,
      warm_p99_speedup_geomean,
      anydb_cold_geomean_us,
      anydb_warm_p50_geomean_us,
      anydb_warm_p99_geomean_us,
      tidb_warm_p50_geomean_us,
      cold_win_cnt,
      warm_p50_win_cnt,
      warm_p99_win_cnt,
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
      "- rows: `{}`\n- warm repetitions: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.param.row_cnt,
      self.param.warm_cnt,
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
      "| score_vs_tidb (warm p50 speedup geomean) | {} | higher is better (> 1.0x beats TiDB) |",
      fmt_geomean_x(summary.warm_p50_speedup_geomean)
    );
    let _ = writeln!(
      out,
      "| cold ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.cold_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| warm p50 ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.warm_p50_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| warm p99 ratio geomean | {} | lower is better (< 1.0x beats TiDB) |",
      fmt_geomean_x(summary.warm_p99_ratio_geomean)
    );
    let _ = writeln!(
      out,
      "| anydbd warm p50 geomean us | {} | lower is better |",
      fmt_geomean(summary.anydb_warm_p50_geomean_us)
    );
    let _ = writeln!(
      out,
      "| anydbd warm p99 geomean us | {} | lower is better |",
      fmt_geomean(summary.anydb_warm_p99_geomean_us)
    );
    let _ = writeln!(
      out,
      "| tidb warm p50 geomean us | {} | baseline |",
      fmt_geomean(summary.tidb_warm_p50_geomean_us)
    );
    let _ = writeln!(
      out,
      "| wins (cold / warm p50 / warm p99) | {}/{} / {}/{} / {}/{} | higher is better |",
      summary.cold_win_cnt,
      summary.query_cnt,
      summary.warm_p50_win_cnt,
      summary.query_cnt,
      summary.warm_p99_win_cnt,
      summary.query_cnt
    );
    let _ = writeln!(out);

    let _ = writeln!(out, "## Latency");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| query | highlight | anydbd cold us | tidb cold us | ratio | anydbd p50 | tidb p50 | ratio | anydbd p99 | tidb p99 | ratio |"
    );
    let _ = writeln!(
      out,
      "|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|"
    );
    let mut fmt_a = FloatBuffer::new();
    let mut fmt_b = FloatBuffer::new();
    let mut fmt_r = FloatBuffer::new();
    for row in &self.row_li {
      let _ = write!(
        out,
        "| Q{} | {} | {} | {} | {} |",
        row.query_index,
        if row.highlight { "yes" } else { "" },
        fmt_a.format(row.anydb.cold_us),
        fmt_b.format(row.tidb.cold_us),
        fmt_r.format(row.cold_ratio),
      );
      let _ = write!(
        out,
        " {} | {} | {} |",
        fmt_a.format(row.anydb.warm.p50_us),
        fmt_b.format(row.tidb.warm.p50_us),
        fmt_r.format(row.warm_p50_ratio),
      );
      let _ = writeln!(
        out,
        " {} | {} | {} |",
        fmt_a.format(row.anydb.warm.p99_us),
        fmt_b.format(row.tidb.warm.p99_us),
        fmt_r.format(row.warm_p99_ratio),
      );
    }
    let _ = writeln!(out);

    let _ = writeln!(out, "## Result checksums");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| query | anydbd rows | tidb rows | anydbd checksum | tidb checksum | match |"
    );
    let _ = writeln!(out, "|---|---:|---:|---|---|---|");
    for row in &self.row_li {
      let _ = writeln!(
        out,
        "| Q{} | {} | {} | {} | {} | {} |",
        row.query_index,
        row.anydb.row_cnt,
        row.tidb.row_cnt,
        row.anydb.checksum.hex(),
        row.tidb.checksum.hex(),
        if row.checksum_match { "yes" } else { "no" }
      );
    }
    let _ = writeln!(out);

    if !self.diag_li.is_empty() {
      out.push_str("## Mismatch diagnostics\n\n");
      for diag in &self.diag_li {
        out.push_str(&diag.to_markdown());
      }
    }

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

  /// Renders the failed-query diagnostics as pretty JSON.
  ///
  /// # Errors
  ///
  /// Returns a serialization failure.
  pub fn to_diag_json(&self) -> Result<String> {
    Ok(to_string_pretty(&diag_value_li(&self.diag_li))?)
  }

  /// Writes the failed-query diagnostics to `path` as pretty JSON.
  ///
  /// # Errors
  ///
  /// Returns a serialization or filesystem failure.
  pub fn write_diag_file(&self, path: &Path) -> io::Result<()> {
    let json = self
      .to_diag_json()
      .map_err(|err| io::Error::other(err.to_string()))?;
    if let Some(parent) = path.parent()
      && !parent.as_os_str().is_empty()
    {
      create_dir_all(parent)?;
    }
    write(path, json)
  }

  /// Builds the JSON document.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("title", self.title.as_str());
    obj.insert("generated_unix_s", self.generated_unix_s);
    obj.insert("row_cnt", self.param.row_cnt);
    obj.insert("chunk_row_cnt", self.param.chunk_row_cnt);
    obj.insert("warm_cnt", u64::from(self.param.warm_cnt));
    obj.insert("summary", self.summary().to_value());
    let mut row_li = Array::new();
    for row in &self.row_li {
      row_li.push(row.to_value());
    }
    obj.insert("row_li", row_li);
    obj.insert("diag_li", diag_value_li(&self.diag_li));
    obj.insert("check_li", check_value_li(&self.check_li));
    if let Some(env) = &self.env {
      obj.insert("env", env.to_value());
    }
    obj.into_value()
  }
}

impl ClickBenchPairRow {
  /// Builds the JSON object of one pair.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("query_index", u64::from(self.query_index));
    obj.insert("highlight", self.highlight);
    obj.insert("anydb", self.anydb.to_value());
    obj.insert("tidb", self.tidb.to_value());
    obj.insert("checksum_match", self.checksum_match);
    obj.insert("row_cnt_match", self.row_cnt_match);
    obj.insert("cold_ratio", float_value(self.cold_ratio));
    obj.insert("warm_p50_ratio", float_value(self.warm_p50_ratio));
    obj.insert("warm_p99_ratio", float_value(self.warm_p99_ratio));
    obj.into_value()
  }
}

impl ClickBenchSample {
  /// Builds the JSON object of one target sample.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("target", self.target.name());
    obj.insert("query_index", u64::from(self.query_index));
    obj.insert("cold_us", float_value(self.cold_us));
    obj.insert("warm_p50_us", float_value(self.warm.p50_us));
    obj.insert("warm_p95_us", float_value(self.warm.p95_us));
    obj.insert("warm_p99_us", float_value(self.warm.p99_us));
    obj.insert("warm_count", self.warm.count);
    obj.insert("row_cnt", self.row_cnt);
    let checksum = self.checksum.hex();
    obj.insert("checksum", checksum.as_str());
    obj.into_value()
  }
}

/// Builds the JSON array of failed-query diagnostics.
fn diag_value_li(diag_li: &[QueryDiag]) -> Value {
  let mut out = Array::new();
  for diag in diag_li {
    out.push(diag.to_value());
  }
  out.into_value()
}
