//! Paired sysbench comparison report with JSON and Markdown projections.
//!
//! Every row compares one workload at one thread count, so the AnyDB and TiDB
//! samples share the table size, the warm-up window and the measured window.
//! Throughput ratios are `anydbd / tidb-server` and therefore higher is better;
//! latency ratios use the same direction, so lower is better.

use std::{
  fmt::Write,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, Object, Value, to_string_pretty};
use zmij::Buffer as FloatBuffer;

use crate::{
  env_check::EnvInfo,
  error::{Error, Result},
  report::{CheckRow, check_value_li, float_value, fmt_opt, safe_ratio, write_check_li},
  sysbench::{SYSBENCH_VERSION, SysStat, SysWorkload},
  target::Target,
};

/// Workload parameters attached to one measured sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SysParam {
  /// `sbtest` table count.
  pub table_cnt: u32,
  /// Rows per table.
  pub table_size: u64,
  /// Discarded warm-up seconds.
  pub warmup_s: u64,
  /// Measured seconds.
  pub run_s: u64,
}

/// One measured target sample.
#[derive(Debug, Clone)]
pub struct SysSample {
  /// Measured endpoint.
  pub target: Target,
  /// Compared workload.
  pub workload: SysWorkload,
  /// Worker count of the run.
  pub thread_cnt: u32,
  /// Parsed aggregate statistics.
  pub stat: SysStat,
  /// Transcript file of this run.
  pub output_path: String,
  /// Workload parameters recorded by the runner.
  pub param: Option<SysParam>,
}

impl SysSample {
  /// Builds a sample from parsed statistics.
  #[must_use]
  pub fn new(
    target: Target,
    workload: SysWorkload,
    thread_cnt: u32,
    output_path: String,
    stat: SysStat,
  ) -> Self {
    Self {
      target,
      workload,
      thread_cnt,
      stat,
      output_path,
      param: None,
    }
  }

  /// Attaches the workload parameters of this invocation.
  #[must_use]
  pub const fn with_param(mut self, param: SysParam) -> Self {
    self.param = Some(param);
    self
  }
}

/// One workload and thread count compared across both targets.
#[derive(Debug, Clone)]
pub struct SysPairRow {
  /// Compared workload.
  pub workload: SysWorkload,
  /// Compared thread count.
  pub thread_cnt: u32,
  /// AnyDB sample.
  pub anydb: SysSample,
  /// TiDB sample.
  pub tidb: SysSample,
  /// Transaction throughput ratio `anydbd / tidb-server`.
  pub txn_ratio: f64,
  /// Query throughput ratio `anydbd / tidb-server`.
  pub query_ratio: f64,
  /// Median latency ratio `anydbd / tidb-server`.
  pub p50_ratio: f64,
  /// 95th percentile latency ratio `anydbd / tidb-server`.
  pub p95_ratio: f64,
  /// 99th percentile latency ratio `anydbd / tidb-server`.
  pub p99_ratio: f64,
}

/// Complete sysbench comparison report.
#[derive(Debug, Clone)]
pub struct SysReport {
  /// Report title.
  pub title: String,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
  /// `sbtest` table count.
  pub table_cnt: u32,
  /// Rows per table.
  pub table_size: u64,
  /// Warm-up seconds excluded from every measured sample.
  pub warmup_s: u64,
  /// Measured seconds per invocation.
  pub run_s: u64,
  /// Paired comparison rows.
  pub row_li: Vec<SysPairRow>,
  /// Assertions executed by the run.
  pub check_li: Vec<CheckRow>,
  /// Optional preflight environment metadata.
  pub env: Option<EnvInfo>,
}

impl SysReport {
  /// Builds an empty report stamped with the current time.
  #[must_use]
  pub fn new(table_cnt: u32, table_size: u64, warmup_s: u64, run_s: u64) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      title: format!("sysbench {SYSBENCH_VERSION} anydbd vs tidb-server"),
      generated_unix_s,
      table_cnt,
      table_size,
      warmup_s,
      run_s,
      row_li: Vec::new(),
      check_li: Vec::new(),
      env: None,
    }
  }

  /// Attaches preflight environment metadata to the report.
  #[must_use]
  pub fn with_env(mut self, env: EnvInfo) -> Self {
    self.env = Some(env);
    self
  }

  /// Appends one completed pair and its assertions.
  ///
  /// # Errors
  ///
  /// Returns an input error when the samples come from different workloads or
  /// thread counts, or when the target order is reversed.
  pub fn push_pair(&mut self, anydb: SysSample, tidb: SysSample) -> Result<()> {
    if !anydb.target.is_anydb() || tidb.target != Target::TiDb {
      return Err(Error::Input(String::from(
        "pair must hold the anydbd sample first and the tidb-server sample second",
      )));
    }
    if anydb.workload != tidb.workload || anydb.thread_cnt != tidb.thread_cnt {
      return Err(Error::Input(String::from(
        "pair samples must share workload and thread count",
      )));
    }
    let workload = anydb.workload;
    let thread_cnt = anydb.thread_cnt;
    self.check(
      "measured_event_count",
      anydb.stat.event_cnt > 0 && tidb.stat.event_cnt > 0,
      format!(
        "{} {thread_cnt}T: anydbd {}, tidb-server {}",
        workload.name(),
        anydb.stat.event_cnt,
        tidb.stat.event_cnt
      ),
    );
    self.check(
      "no_ignored_error",
      anydb.stat.ignored_error_cnt == 0 && tidb.stat.ignored_error_cnt == 0,
      format!(
        "{} {thread_cnt}T: anydbd {}, tidb-server {}",
        workload.name(),
        anydb.stat.ignored_error_cnt,
        tidb.stat.ignored_error_cnt
      ),
    );
    self.check(
      "no_reconnect",
      anydb.stat.reconnect_cnt == 0 && tidb.stat.reconnect_cnt == 0,
      format!(
        "{} {thread_cnt}T: anydbd {}, tidb-server {}",
        workload.name(),
        anydb.stat.reconnect_cnt,
        tidb.stat.reconnect_cnt
      ),
    );
    self.check(
      "p50_available",
      anydb.stat.p50_ms.is_some() && tidb.stat.p50_ms.is_some(),
      format!(
        "{} {thread_cnt}T: both latency histograms parsed",
        workload.name()
      ),
    );
    self.check(
      "p95_available",
      anydb.stat.p95_ms.is_some() && tidb.stat.p95_ms.is_some(),
      format!(
        "{} {thread_cnt}T: both latency histograms parsed",
        workload.name()
      ),
    );
    let expected_param = SysParam {
      table_cnt: self.table_cnt,
      table_size: self.table_size,
      warmup_s: self.warmup_s,
      run_s: self.run_s,
    };
    let config_ok = match (anydb.param, tidb.param) {
      (Some(left), Some(right)) => left == right && left == expected_param,
      (None, None) => true,
      _ => false,
    };
    self.check(
      "identical_workload_config",
      config_ok,
      format!(
        "{} {thread_cnt}T: table_cnt={}, table_size={}, warmup_s={}, run_s={}",
        workload.name(),
        self.table_cnt,
        self.table_size,
        self.warmup_s,
        self.run_s
      ),
    );
    self.row_li.push(SysPairRow {
      workload,
      thread_cnt,
      txn_ratio: safe_ratio(anydb.stat.txn_per_s, tidb.stat.txn_per_s),
      query_ratio: safe_ratio(anydb.stat.query_per_s, tidb.stat.query_per_s),
      p50_ratio: safe_ratio(
        anydb.stat.p50_ms.unwrap_or_default(),
        tidb.stat.p50_ms.unwrap_or_default(),
      ),
      p95_ratio: safe_ratio(
        anydb.stat.p95_ms.unwrap_or_default(),
        tidb.stat.p95_ms.unwrap_or_default(),
      ),
      p99_ratio: safe_ratio(anydb.stat.p99_ms, tidb.stat.p99_ms),
      anydb,
      tidb,
    });
    Ok(())
  }

  /// Appends one assertion.
  pub fn check(&mut self, name: &'static str, passed: bool, detail: impl Into<String>) {
    self.check_li.push(CheckRow {
      name,
      passed,
      detail: detail.into(),
    });
  }

  /// Number of completed comparison rows.
  #[must_use]
  pub fn pair_cnt(&self) -> usize {
    self.row_li.len()
  }

  /// Whether every assertion passed.
  #[must_use]
  pub fn passed(&self) -> bool {
    self.check_li.iter().all(|check| check.passed)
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
    obj.insert("table_cnt", self.table_cnt);
    obj.insert("table_size", self.table_size);
    obj.insert("warmup_s", self.warmup_s);
    obj.insert("run_s", self.run_s);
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

  /// Renders the report as a Markdown document.
  #[must_use]
  pub fn to_markdown(&self) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# {}", self.title);
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "- table_cnt: `{}`\n- table_size: `{}`\n- warmup_s: `{}`\n- run_s: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.table_cnt,
      self.table_size,
      self.warmup_s,
      self.run_s,
      self.generated_unix_s,
      self.check_li.iter().filter(|check| check.passed).count(),
      self.check_li.len()
    );
    let _ = writeln!(out);
    if let Some(env) = &self.env {
      env.write_markdown(&mut out);
    }
    self.write_throughput(&mut out);
    self.write_latency(&mut out);
    self.write_ratio(&mut out);
    write_check_li(&mut out, &self.check_li);
    out
  }

  /// Renders the throughput table.
  fn write_throughput(&self, out: &mut String) {
    let mut fmt_atxn = FloatBuffer::new();
    let mut fmt_aq = FloatBuffer::new();
    let mut fmt_ttxn = FloatBuffer::new();
    let mut fmt_tq = FloatBuffer::new();
    let mut fmt_ratio = FloatBuffer::new();
    let _ = writeln!(out, "## Throughput");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; higher is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | anydbd txn/s | anydbd query/s | tidb-server txn/s | tidb-server query/s | txn ratio |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
    for row in &self.row_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {} | {} |",
        row.workload.name(),
        row.thread_cnt,
        fmt_atxn.format(row.anydb.stat.txn_per_s),
        fmt_aq.format(row.anydb.stat.query_per_s),
        fmt_ttxn.format(row.tidb.stat.txn_per_s),
        fmt_tq.format(row.tidb.stat.query_per_s),
        fmt_ratio.format(row.txn_ratio),
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the latency table.
  fn write_latency(&self, out: &mut String) {
    let mut fmt_avg = FloatBuffer::new();
    let mut fmt_p50 = FloatBuffer::new();
    let mut fmt_p95 = FloatBuffer::new();
    let mut fmt_p99 = FloatBuffer::new();
    let _ = writeln!(out, "## Latency (milliseconds)");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | anydbd avg | anydbd p50 | anydbd p95 | anydbd p99 | tidb-server avg | tidb-server p50 | tidb-server p95 | tidb-server p99 |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
    for row in &self.row_li {
      let _ = write!(
        out,
        "| {} | {} | {} | {} | {} | {} |",
        row.workload.name(),
        row.thread_cnt,
        fmt_avg.format(row.anydb.stat.avg_ms),
        fmt_opt(&mut fmt_p50, row.anydb.stat.p50_ms),
        fmt_opt(&mut fmt_p95, row.anydb.stat.p95_ms),
        fmt_p99.format(row.anydb.stat.p99_ms),
      );
      let _ = writeln!(
        out,
        " {} | {} | {} | {} |",
        fmt_avg.format(row.tidb.stat.avg_ms),
        fmt_opt(&mut fmt_p50, row.tidb.stat.p50_ms),
        fmt_opt(&mut fmt_p95, row.tidb.stat.p95_ms),
        fmt_p99.format(row.tidb.stat.p99_ms),
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the pairwise latency-ratio table.
  fn write_ratio(&self, out: &mut String) {
    let mut fmt_p50 = FloatBuffer::new();
    let mut fmt_p95 = FloatBuffer::new();
    let mut fmt_p99 = FloatBuffer::new();
    let mut fmt_query = FloatBuffer::new();
    let _ = writeln!(out, "## Latency ratios");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; lower is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | p50 ratio | p95 ratio | p99 ratio | query ratio |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|");
    for row in &self.row_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {} |",
        row.workload.name(),
        row.thread_cnt,
        fmt_p50.format(row.p50_ratio),
        fmt_p95.format(row.p95_ratio),
        fmt_p99.format(row.p99_ratio),
        fmt_query.format(row.query_ratio),
      );
    }
    let _ = writeln!(out);
  }
}

impl SysSample {
  /// Builds the JSON object of one sample.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("target", self.target.name());
    obj.insert("workload", self.workload.name());
    obj.insert("thread_cnt", self.thread_cnt);
    obj.insert("output_path", self.output_path.as_str());
    obj.insert("total_time_s", float_value(self.stat.total_time_s));
    obj.insert("event_cnt", self.stat.event_cnt);
    obj.insert("txn_per_s", float_value(self.stat.txn_per_s));
    obj.insert("query_cnt", self.stat.query_cnt);
    obj.insert("query_per_s", float_value(self.stat.query_per_s));
    obj.insert("ignored_error_cnt", self.stat.ignored_error_cnt);
    obj.insert("reconnect_cnt", self.stat.reconnect_cnt);
    obj.insert("min_ms", float_value(self.stat.min_ms));
    obj.insert("avg_ms", float_value(self.stat.avg_ms));
    obj.insert("max_ms", float_value(self.stat.max_ms));
    obj.insert(
      "p50_ms",
      self.stat.p50_ms.map_or_else(Value::new_null, float_value),
    );
    obj.insert(
      "p95_ms",
      self.stat.p95_ms.map_or_else(Value::new_null, float_value),
    );
    obj.insert("p99_ms", float_value(self.stat.p99_ms));
    obj.into_value()
  }
}

impl SysPairRow {
  /// Builds the JSON object of one comparison row.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("workload", self.workload.name());
    obj.insert("thread_cnt", self.thread_cnt);
    obj.insert("anydb", self.anydb.to_value());
    obj.insert("tidb", self.tidb.to_value());
    obj.insert("txn_ratio", float_value(self.txn_ratio));
    obj.insert("query_ratio", float_value(self.query_ratio));
    obj.insert("p50_ratio", float_value(self.p50_ratio));
    obj.insert("p95_ratio", float_value(self.p95_ratio));
    obj.insert("p99_ratio", float_value(self.p99_ratio));
    obj.into_value()
  }
}
