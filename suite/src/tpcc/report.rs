//! Paired TPC-C comparison report with JSON and Markdown projections.
//!
//! Every row compares one warehouse count at one thread count, so the AnyDB
//! and TiDB samples share the warm-up window and the measured window.
//! Throughput ratios are `anydbd / tidb-server` and therefore higher is
//! better; latency ratios use the same direction, so lower is better. The
//! report keeps the full per-transaction p50/p95/p99 distribution of
//! `NEW_ORDER` and `PAYMENT` instead of collapsing it into one aggregate row.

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
  target::Target,
  tpcc::{GO_TPC_VERSION, OP_NEW_ORDER, OP_PAYMENT, TpccMeasurement, TpccOp, Tpmc},
};

/// Workload parameters attached to one measured sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TpccParam {
  /// Warehouse count of the loaded dataset.
  pub warehouse_cnt: u32,
  /// Worker count of the run.
  pub thread_cnt: u32,
  /// Discarded warm-up seconds.
  pub warmup_s: u64,
  /// Measured seconds.
  pub run_s: u64,
}

/// One measured target sample.
#[derive(Debug, Clone)]
pub struct TpccSample {
  /// Measured endpoint.
  pub target: Target,
  /// Warehouse count of the loaded dataset.
  pub warehouse_cnt: u32,
  /// Worker count of the run.
  pub thread_cnt: u32,
  /// Parsed histograms and tpmC summary.
  pub measurement: TpccMeasurement,
  /// Transcript file of this run.
  pub output_path: String,
  /// Workload parameters recorded by the runner.
  pub param: Option<TpccParam>,
}

impl TpccSample {
  /// Builds a sample from a parsed measurement block.
  #[must_use]
  pub fn new(
    target: Target,
    warehouse_cnt: u32,
    thread_cnt: u32,
    output_path: String,
    measurement: TpccMeasurement,
  ) -> Self {
    Self {
      target,
      warehouse_cnt,
      thread_cnt,
      measurement,
      output_path,
      param: None,
    }
  }

  /// Attaches the workload parameters of this invocation.
  #[must_use]
  pub const fn with_param(mut self, param: TpccParam) -> Self {
    self.param = Some(param);
    self
  }

  /// Row of `name`, when the transaction executed.
  #[must_use]
  pub fn op(&self, name: &str) -> Option<&TpccOp> {
    self.measurement.op(name)
  }
}

/// One warehouse and thread count compared across both targets.
#[derive(Debug, Clone)]
pub struct TpccPairRow {
  /// Compared warehouse count.
  pub warehouse_cnt: u32,
  /// Compared thread count.
  pub thread_cnt: u32,
  /// AnyDB sample.
  pub anydb: TpccSample,
  /// TiDB sample.
  pub tidb: TpccSample,
  /// tpmC ratio `anydbd / tidb-server`.
  pub tpmc_ratio: f64,
  /// `NEW_ORDER` median latency ratio.
  pub new_order_p50_ratio: f64,
  /// `NEW_ORDER` 95th percentile latency ratio.
  pub new_order_p95_ratio: f64,
  /// `NEW_ORDER` 99th percentile latency ratio.
  pub new_order_p99_ratio: f64,
  /// `PAYMENT` median latency ratio.
  pub payment_p50_ratio: f64,
  /// `PAYMENT` 95th percentile latency ratio.
  pub payment_p95_ratio: f64,
  /// `PAYMENT` 99th percentile latency ratio.
  pub payment_p99_ratio: f64,
}

/// Complete TPC-C comparison report.
#[derive(Debug, Clone)]
pub struct TpccReport {
  /// Report title.
  pub title: String,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
  /// Compared warehouse counts.
  pub warehouse_li: Vec<u32>,
  /// Warm-up seconds excluded from every measured histogram.
  pub warmup_s: u64,
  /// Measured seconds per invocation.
  pub run_s: u64,
  /// Paired comparison rows.
  pub row_li: Vec<TpccPairRow>,
  /// Assertions executed by the run.
  pub check_li: Vec<CheckRow>,
  /// Optional preflight environment metadata.
  pub env: Option<EnvInfo>,
}

impl TpccReport {
  /// Builds an empty report stamped with the current time.
  #[must_use]
  pub fn new(warehouse_li: Vec<u32>, warmup_s: u64, run_s: u64) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      title: format!("go-tpc {GO_TPC_VERSION} TPC-C anydbd vs tidb-server"),
      generated_unix_s,
      warehouse_li,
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
  /// Returns an input error when the samples come from different warehouse
  /// counts or thread counts, or when the target order is reversed.
  pub fn push_pair(&mut self, anydb: TpccSample, tidb: TpccSample) -> Result<()> {
    if !anydb.target.is_anydb() || tidb.target != Target::TiDb {
      return Err(Error::Input(String::from(
        "pair must hold the anydbd sample first and the tidb-server sample second",
      )));
    }
    if anydb.warehouse_cnt != tidb.warehouse_cnt || anydb.thread_cnt != tidb.thread_cnt {
      return Err(Error::Input(String::from(
        "pair samples must share warehouse and thread count",
      )));
    }
    let warehouse_cnt = anydb.warehouse_cnt;
    let thread_cnt = anydb.thread_cnt;
    let anydb_new_order = anydb.op(OP_NEW_ORDER);
    let tidb_new_order = tidb.op(OP_NEW_ORDER);
    let anydb_payment = anydb.op(OP_PAYMENT);
    let tidb_payment = tidb.op(OP_PAYMENT);
    let op_ok = anydb_new_order.is_some_and(|op| op.count > 0)
      && tidb_new_order.is_some_and(|op| op.count > 0)
      && anydb_payment.is_some_and(|op| op.count > 0)
      && tidb_payment.is_some_and(|op| op.count > 0);
    self.check(
      "measured_operation_count",
      op_ok,
      format!(
        "{warehouse_cnt}W {thread_cnt}T: anydbd {}/{}, tidb-server {}/{}",
        anydb_new_order.map_or(0, |op| op.count),
        anydb_payment.map_or(0, |op| op.count),
        tidb_new_order.map_or(0, |op| op.count),
        tidb_payment.map_or(0, |op| op.count)
      ),
    );
    let mut error_row_cnt = 0_usize;
    let mut error_op_cnt = 0_u64;
    for row in anydb
      .measurement
      .op_li
      .iter()
      .chain(tidb.measurement.op_li.iter())
    {
      if row.is_error() {
        error_row_cnt += 1;
        error_op_cnt += row.count;
      }
    }
    self.check(
      "no_operation_error",
      error_row_cnt == 0 && error_op_cnt == 0,
      format!("{warehouse_cnt}W {thread_cnt}T: {error_row_cnt} error rows, {error_op_cnt} failed transactions"),
    );
    let expected_param = TpccParam {
      warehouse_cnt,
      thread_cnt,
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
        "{warehouse_cnt}W {thread_cnt}T: warmup_s={}, run_s={}",
        self.warmup_s, self.run_s
      ),
    );
    let tpmc_ok = anydb.measurement.tpmc.is_some() && tidb.measurement.tpmc.is_some();
    self.check(
      "tpmc_available",
      tpmc_ok,
      format!("{warehouse_cnt}W {thread_cnt}T: both targets reported tpmC"),
    );
    self.row_li.push(TpccPairRow {
      warehouse_cnt,
      thread_cnt,
      tpmc_ratio: safe_ratio(tpmc(&anydb), tpmc(&tidb)),
      new_order_p50_ratio: safe_ratio(op_p50(anydb_new_order), op_p50(tidb_new_order)),
      new_order_p95_ratio: safe_ratio(op_p95(anydb_new_order), op_p95(tidb_new_order)),
      new_order_p99_ratio: safe_ratio(op_p99(anydb_new_order), op_p99(tidb_new_order)),
      payment_p50_ratio: safe_ratio(op_p50(anydb_payment), op_p50(tidb_payment)),
      payment_p95_ratio: safe_ratio(op_p95(anydb_payment), op_p95(tidb_payment)),
      payment_p99_ratio: safe_ratio(op_p99(anydb_payment), op_p99(tidb_payment)),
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
    let mut warehouse_li = Array::new();
    for &warehouse_cnt in &self.warehouse_li {
      warehouse_li.push(warehouse_cnt);
    }
    obj.insert("warehouse_li", warehouse_li);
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
      "- warehouse_li: `{:?}`\n- warmup_s: `{}`\n- run_s: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.warehouse_li,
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
    self.write_transaction_latency(&mut out);
    self.write_ratio(&mut out);
    write_check_li(&mut out, &self.check_li);
    out
  }

  /// Renders the tpmC table.
  fn write_throughput(&self, out: &mut String) {
    let mut fmt_anydb = FloatBuffer::new();
    let mut fmt_tidb = FloatBuffer::new();
    let mut fmt_ratio = FloatBuffer::new();
    let _ = writeln!(out, "## Throughput (tpmC)");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; higher is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| warehouses | threads | anydbd tpmC | tidb-server tpmC | ratio |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|");
    for row in &self.row_li {
      let anydb_tpmc = fmt_opt(
        &mut fmt_anydb,
        row.anydb.measurement.tpmc.map(|value| value.tpm_c),
      );
      let tidb_tpmc = fmt_opt(
        &mut fmt_tidb,
        row.tidb.measurement.tpmc.map(|value| value.tpm_c),
      );
      let _ = writeln!(
        out,
        "| {} | {} | {anydb_tpmc} | {tidb_tpmc} | {} |",
        row.warehouse_cnt,
        row.thread_cnt,
        fmt_ratio.format(row.tpmc_ratio),
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the per-transaction tail-latency table.
  fn write_transaction_latency(&self, out: &mut String) {
    let mut fmt_a50 = FloatBuffer::new();
    let mut fmt_a95 = FloatBuffer::new();
    let mut fmt_a99 = FloatBuffer::new();
    let mut fmt_t50 = FloatBuffer::new();
    let mut fmt_t95 = FloatBuffer::new();
    let mut fmt_t99 = FloatBuffer::new();
    let _ = writeln!(out, "## Transaction latency (milliseconds)");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| warehouses | threads | transaction | anydbd p50 | anydbd p95 | anydbd p99 | tidb-server p50 | tidb-server p95 | tidb-server p99 |"
    );
    let _ = writeln!(out, "|---|---:|---|---:|---:|---:|---:|---:|---:|");
    for row in &self.row_li {
      for name in [OP_NEW_ORDER, OP_PAYMENT] {
        let anydb_op = row.anydb.op(name);
        let tidb_op = row.tidb.op(name);
        let anydb_p50 = fmt_opt(&mut fmt_a50, anydb_op.map(|op| op.p50_ms));
        let anydb_p95 = fmt_opt(&mut fmt_a95, anydb_op.map(|op| op.p95_ms));
        let anydb_p99 = fmt_opt(&mut fmt_a99, anydb_op.map(|op| op.p99_ms));
        let tidb_p50 = fmt_opt(&mut fmt_t50, tidb_op.map(|op| op.p50_ms));
        let tidb_p95 = fmt_opt(&mut fmt_t95, tidb_op.map(|op| op.p95_ms));
        let tidb_p99 = fmt_opt(&mut fmt_t99, tidb_op.map(|op| op.p99_ms));
        let _ = writeln!(
          out,
          "| {} | {} | {name} | {anydb_p50} | {anydb_p95} | {anydb_p99} | {tidb_p50} | {tidb_p95} | {tidb_p99} |",
          row.warehouse_cnt, row.thread_cnt
        );
      }
    }
    let _ = writeln!(out);
  }

  /// Renders the pairwise latency-ratio table.
  fn write_ratio(&self, out: &mut String) {
    let mut fmt_n50 = FloatBuffer::new();
    let mut fmt_n95 = FloatBuffer::new();
    let mut fmt_n99 = FloatBuffer::new();
    let mut fmt_p50 = FloatBuffer::new();
    let mut fmt_p95 = FloatBuffer::new();
    let mut fmt_p99 = FloatBuffer::new();
    let _ = writeln!(out, "## Latency ratios");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; lower is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| warehouses | threads | NEW_ORDER p50 | NEW_ORDER p95 | NEW_ORDER p99 | PAYMENT p50 | PAYMENT p95 | PAYMENT p99 |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|");
    for row in &self.row_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {} | {} | {} |",
        row.warehouse_cnt,
        row.thread_cnt,
        fmt_n50.format(row.new_order_p50_ratio),
        fmt_n95.format(row.new_order_p95_ratio),
        fmt_n99.format(row.new_order_p99_ratio),
        fmt_p50.format(row.payment_p50_ratio),
        fmt_p95.format(row.payment_p95_ratio),
        fmt_p99.format(row.payment_p99_ratio),
      );
    }
    let _ = writeln!(out);
  }
}

impl TpccSample {
  /// Builds the JSON object of one sample.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("target", self.target.name());
    obj.insert("warehouse_cnt", self.warehouse_cnt);
    obj.insert("thread_cnt", self.thread_cnt);
    obj.insert("output_path", self.output_path.as_str());
    obj.insert(
      "tpmc",
      self
        .measurement
        .tpmc
        .map_or_else(Value::new_null, |tpmc| tpmc.to_value()),
    );
    let mut op_li = Array::new();
    for row in &self.measurement.op_li {
      op_li.push(row.to_value());
    }
    obj.insert("op_li", op_li);
    obj.into_value()
  }
}

impl TpccOp {
  /// Builds the JSON object of one operation row.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("op", self.op.as_str());
    obj.insert("takes_s", float_value(self.takes_s));
    obj.insert("count", self.count);
    obj.insert("tpm", float_value(self.tpm));
    obj.insert("avg_ms", float_value(self.avg_ms));
    obj.insert("p50_ms", float_value(self.p50_ms));
    obj.insert("p90_ms", float_value(self.p90_ms));
    obj.insert("p95_ms", float_value(self.p95_ms));
    obj.insert("p99_ms", float_value(self.p99_ms));
    obj.insert("p999_ms", float_value(self.p999_ms));
    obj.insert("max_ms", float_value(self.max_ms));
    obj.into_value()
  }
}

impl Tpmc {
  /// Builds the JSON object of the throughput summary.
  fn to_value(self) -> Value {
    let mut obj = Object::new();
    obj.insert("tpm_c", float_value(self.tpm_c));
    obj.insert("tpm_total", float_value(self.tpm_total));
    obj.insert("efficiency_pct", float_value(self.efficiency_pct));
    obj.into_value()
  }
}

impl TpccPairRow {
  /// Builds the JSON object of one comparison row.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("warehouse_cnt", self.warehouse_cnt);
    obj.insert("thread_cnt", self.thread_cnt);
    obj.insert("anydb", self.anydb.to_value());
    obj.insert("tidb", self.tidb.to_value());
    obj.insert("tpmc_ratio", float_value(self.tpmc_ratio));
    obj.insert("new_order_p50_ratio", float_value(self.new_order_p50_ratio));
    obj.insert("new_order_p95_ratio", float_value(self.new_order_p95_ratio));
    obj.insert("new_order_p99_ratio", float_value(self.new_order_p99_ratio));
    obj.insert("payment_p50_ratio", float_value(self.payment_p50_ratio));
    obj.insert("payment_p95_ratio", float_value(self.payment_p95_ratio));
    obj.insert("payment_p99_ratio", float_value(self.payment_p99_ratio));
    obj.into_value()
  }
}

/// tpmC of `sample`, or zero when absent.
fn tpmc(sample: &TpccSample) -> f64 {
  sample.measurement.tpmc.map_or(0.0, |value| value.tpm_c)
}

/// Median latency of `op`, or zero when absent.
fn op_p50(op: Option<&TpccOp>) -> f64 {
  op.map_or(0.0, |row| row.p50_ms)
}

/// 95th percentile latency of `op`, or zero when absent.
fn op_p95(op: Option<&TpccOp>) -> f64 {
  op.map_or(0.0, |row| row.p95_ms)
}

/// 99th percentile latency of `op`, or zero when absent.
fn op_p99(op: Option<&TpccOp>) -> f64 {
  op.map_or(0.0, |row| row.p99_ms)
}
