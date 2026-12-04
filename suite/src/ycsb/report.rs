//! Paired comparison report with JSON and Markdown projections.
//!
//! Every row compares one workload at one thread count, so the AnyDB and TiDB
//! sample share the record count, the operation count and the warm-up window.
//! Throughput ratios are `anydbd / tidb-server` and therefore higher is better;
//! latency ratios use the same direction, so lower is better.

use std::{
  fmt::Write,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, Object, Value, to_string_pretty};
use zmij::Buffer as FloatBuffer;

use crate::{
  error::{Error, Result},
  report::CheckRow,
  ycsb::{GO_YCSB_VERSION, Measurement, OpLatency, Target, Workload},
};

/// Shared workload sizing parameters attached to a measured sample.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RunParam {
  /// Rows loaded before measurement.
  pub record_cnt: u64,
  /// Target operations per measured run.
  pub op_cnt: u64,
  /// Warm-up window in seconds.
  pub warmup_s: u64,
}

/// One measured target sample.
#[derive(Debug, Clone)]
pub struct Sample {
  /// Measured endpoint.
  pub target: Target,
  /// Compared workload.
  pub workload: Workload,
  /// Worker count of the run.
  pub thread_cnt: u32,
  /// Aggregate `TOTAL` row used for the headline metrics.
  pub total: OpLatency,
  /// Every operation row, including `TOTAL`.
  pub op_li: Vec<OpLatency>,
  /// Measurement file of this run.
  pub output_path: String,
  /// Shared workload sizing parameters recorded by the runner.
  pub param: Option<RunParam>,
}

impl Sample {
  /// Builds a sample from a parsed measurement block.
  ///
  /// # Errors
  ///
  /// Returns an input error when the block has no `TOTAL` row.
  pub fn from_measurement(
    target: Target,
    workload: Workload,
    thread_cnt: u32,
    output_path: String,
    measurement: Measurement,
  ) -> Result<Self> {
    let total = measurement.required_total()?.clone();
    Ok(Self {
      target,
      workload,
      thread_cnt,
      total,
      op_li: measurement.op_li,
      output_path,
      param: None,
    })
  }

  /// Attaches the shared workload sizing parameters of this invocation.
  #[must_use]
  pub const fn with_run_param(mut self, param: RunParam) -> Self {
    self.param = Some(param);
    self
  }
}

/// One workload and thread count compared across both targets.
#[derive(Debug, Clone)]
pub struct PairRow {
  /// Compared workload.
  pub workload: Workload,
  /// Compared thread count.
  pub thread_cnt: u32,
  /// AnyDB sample.
  pub anydb: Sample,
  /// TiDB sample.
  pub tidb: Sample,
  /// Throughput ratio `anydbd / tidb-server`.
  pub ops_ratio: f64,
  /// Median latency ratio `anydbd / tidb-server`.
  pub p50_ratio: f64,
  /// 95th percentile ratio `anydbd / tidb-server`.
  pub p95_ratio: f64,
  /// 99th percentile ratio `anydbd / tidb-server`.
  pub p99_ratio: f64,
}

/// Complete comparison report.
#[derive(Debug, Clone)]
pub struct YcsbReport {
  /// Report title.
  pub title: String,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
  /// Rows loaded before measurement on both targets.
  pub record_cnt: u64,
  /// Measured operations per run invocation on both targets.
  pub op_cnt: u64,
  /// Warm-up seconds excluded from both histograms.
  pub warmup_s: u64,
  /// Paired comparison rows.
  pub row_li: Vec<PairRow>,
  /// Assertions executed by the run.
  pub check_li: Vec<CheckRow>,
  /// Recorded `perf.data` files, one per profiled run.
  pub flamegraph_li: Vec<String>,
}

impl YcsbReport {
  /// Builds an empty report stamped with the current time.
  #[must_use]
  pub fn new(record_cnt: u64, op_cnt: u64, warmup_s: u64) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      title: format!("go-ycsb {GO_YCSB_VERSION} anydbd vs tidb-server"),
      generated_unix_s,
      record_cnt,
      op_cnt,
      warmup_s,
      row_li: Vec::new(),
      check_li: Vec::new(),
      flamegraph_li: Vec::new(),
    }
  }

  /// Appends one completed pair and its assertions.
  ///
  /// # Errors
  ///
  /// Returns an input error when the samples come from different workloads or
  /// thread counts, or when the target order is reversed.
  pub fn push_pair(&mut self, anydb: Sample, tidb: Sample) -> Result<()> {
    if anydb.target != Target::AnyDb || tidb.target != Target::TiDb {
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
    // Upstream go-ycsb discards warm-up operations from TOTAL.Count and
    // records multiple DB calls per RMW transaction, so TOTAL.Count does not
    // equal operationcount; require both targets to emit positive samples.
    let sample_ok = anydb.total.count > 0 && tidb.total.count > 0;
    self.check(
      "measured_operation_count",
      sample_ok,
      format!(
        "{} {}T: anydbd {}, tidb-server {}",
        workload.name(),
        thread_cnt,
        anydb.total.count,
        tidb.total.count
      ),
    );
    let mut error_row_cnt = 0_usize;
    let mut error_op_cnt = 0_u64;
    for row in anydb.op_li.iter().chain(tidb.op_li.iter()) {
      if row.is_error() {
        error_row_cnt += 1;
        error_op_cnt += row.count;
      }
    }
    self.check(
      "no_operation_error",
      error_row_cnt == 0 && error_op_cnt == 0,
      format!(
        "{} {}T: {error_row_cnt} error rows, {error_op_cnt} failed ops",
        workload.name(),
        thread_cnt
      ),
    );
    let expected_param = RunParam {
      record_cnt: self.record_cnt,
      op_cnt: self.op_cnt,
      warmup_s: self.warmup_s,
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
        "{} {}T: record_cnt={}, op_cnt={}, warmup_s={}",
        workload.name(),
        thread_cnt,
        self.record_cnt,
        self.op_cnt,
        self.warmup_s
      ),
    );
    self.row_li.push(PairRow {
      workload,
      thread_cnt,
      ops_ratio: ratio(anydb.total.ops, tidb.total.ops),
      p50_ratio: ratio(anydb.total.p50_us, tidb.total.p50_us),
      p95_ratio: ratio(anydb.total.p95_us, tidb.total.p95_us),
      p99_ratio: ratio(anydb.total.p99_us, tidb.total.p99_us),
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

  /// Records one generated `perf.data` file.
  pub fn push_flamegraph(&mut self, path: String) {
    self.flamegraph_li.push(path);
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
    obj.insert("record_cnt", self.record_cnt);
    obj.insert("op_cnt", self.op_cnt);
    obj.insert("warmup_s", self.warmup_s);
    let mut row_li = Array::new();
    for row in &self.row_li {
      row_li.push(row.to_value());
    }
    obj.insert("row_li", row_li);
    let mut check_li = Array::new();
    for check in &self.check_li {
      let mut check_obj = Object::new();
      check_obj.insert("name", check.name);
      check_obj.insert("passed", check.passed);
      check_obj.insert("detail", check.detail.as_str());
      check_li.push(check_obj.into_value());
    }
    obj.insert("check_li", check_li);
    let mut flamegraph_li = Array::new();
    for path in &self.flamegraph_li {
      flamegraph_li.push(path.as_str());
    }
    obj.insert("flamegraph_li", flamegraph_li);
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
      "- record_cnt: `{}`\n- op_cnt: `{}`\n- warmup_s: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.record_cnt,
      self.op_cnt,
      self.warmup_s,
      self.generated_unix_s,
      self.check_li.iter().filter(|check| check.passed).count(),
      self.check_li.len()
    );
    let _ = writeln!(out);
    self.write_throughput(&mut out);
    self.write_latency(&mut out);
    self.write_ratio(&mut out);
    self.write_assertions(&mut out);
    self.write_flamegraph(&mut out);
    out
  }

  /// Renders the throughput table.
  fn write_throughput(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## Throughput");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; higher is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | anydbd OPS | tidb-server OPS | ratio |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|");
    for row in &self.row_li {
      let anydb_ops = fmt.format(row.anydb.total.ops).to_owned();
      let tidb_ops = fmt.format(row.tidb.total.ops).to_owned();
      let ops_ratio = fmt.format(row.ops_ratio).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {anydb_ops} | {tidb_ops} | {ops_ratio} |",
        row.workload.name(),
        row.thread_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the tail-latency table.
  fn write_latency(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## Tail latency (microseconds)");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | anydbd p50 | anydbd p95 | anydbd p99 | tidb-server p50 | tidb-server p95 | tidb-server p99 |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|---:|");
    for row in &self.row_li {
      let anydb_p50 = fmt.format(row.anydb.total.p50_us).to_owned();
      let anydb_p95 = fmt.format(row.anydb.total.p95_us).to_owned();
      let anydb_p99 = fmt.format(row.anydb.total.p99_us).to_owned();
      let tidb_p50 = fmt.format(row.tidb.total.p50_us).to_owned();
      let tidb_p95 = fmt.format(row.tidb.total.p95_us).to_owned();
      let tidb_p99 = fmt.format(row.tidb.total.p99_us).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {anydb_p50} | {anydb_p95} | {anydb_p99} | {tidb_p50} | {tidb_p95} | {tidb_p99} |",
        row.workload.name(),
        row.thread_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the pairwise latency-ratio table.
  fn write_ratio(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## Latency ratios");
    let _ = writeln!(out);
    let _ = writeln!(out, "Ratios are `anydbd / tidb-server`; lower is better.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | threads | p50 ratio | p95 ratio | p99 ratio |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|");
    for row in &self.row_li {
      let p50_ratio = fmt.format(row.p50_ratio).to_owned();
      let p95_ratio = fmt.format(row.p95_ratio).to_owned();
      let p99_ratio = fmt.format(row.p99_ratio).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {p50_ratio} | {p95_ratio} | {p99_ratio} |",
        row.workload.name(),
        row.thread_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the assertion table.
  fn write_assertions(&self, out: &mut String) {
    let _ = writeln!(out, "## Assertions");
    let _ = writeln!(out);
    let _ = writeln!(out, "| assertion | status | detail |");
    let _ = writeln!(out, "|---|---|---|");
    for check in &self.check_li {
      let status = if check.passed { "PASS" } else { "FAIL" };
      let _ = writeln!(out, "| {} | {} | {} |", check.name, status, check.detail);
    }
    let _ = writeln!(out);
  }

  /// Renders the flamegraph list, when profiling was requested.
  fn write_flamegraph(&self, out: &mut String) {
    if self.flamegraph_li.is_empty() {
      return;
    }
    let _ = writeln!(out, "## Flamegraphs");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "Recorded with `perf record -F 99 -g -p <server pid>`. Render one profile with:"
    );
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "```bash\nperf script -i <data> | stackcollapse-perf.pl | flamegraph.pl > flamegraph.svg\n```"
    );
    let _ = writeln!(out);
    for path in &self.flamegraph_li {
      let _ = writeln!(out, "- `{path}`");
    }
    let _ = writeln!(out);
  }
}

impl Sample {
  /// Builds the JSON object of one sample.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("target", self.target.name());
    obj.insert("workload", self.workload.name());
    obj.insert("thread_cnt", self.thread_cnt);
    obj.insert("count", self.total.count);
    obj.insert("ops", float_value(self.total.ops));
    obj.insert("p50_us", float_value(self.total.p50_us));
    obj.insert("p95_us", float_value(self.total.p95_us));
    obj.insert("p99_us", float_value(self.total.p99_us));
    obj.insert("output_path", self.output_path.as_str());
    let mut op_li = Array::new();
    for row in &self.op_li {
      op_li.push(row.to_value());
    }
    obj.insert("op_li", op_li);
    obj.into_value()
  }
}

impl OpLatency {
  /// Builds the JSON object of one operation row.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("op", self.op.as_str());
    obj.insert("takes_s", float_value(self.takes_s));
    obj.insert("count", self.count);
    obj.insert("ops", float_value(self.ops));
    obj.insert("avg_us", float_value(self.avg_us));
    obj.insert("min_us", float_value(self.min_us));
    obj.insert("max_us", float_value(self.max_us));
    obj.insert("p50_us", float_value(self.p50_us));
    obj.insert("p90_us", float_value(self.p90_us));
    obj.insert("p95_us", float_value(self.p95_us));
    obj.insert("p99_us", float_value(self.p99_us));
    obj.insert("p999_us", float_value(self.p999_us));
    obj.insert("p9999_us", float_value(self.p9999_us));
    obj.into_value()
  }
}

impl PairRow {
  /// Builds the JSON object of one comparison row.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("workload", self.workload.name());
    obj.insert("thread_cnt", self.thread_cnt);
    obj.insert("anydb", self.anydb.to_value());
    obj.insert("tidb", self.tidb.to_value());
    obj.insert("ops_ratio", float_value(self.ops_ratio));
    obj.insert("p50_ratio", float_value(self.p50_ratio));
    obj.insert("p95_ratio", float_value(self.p95_ratio));
    obj.insert("p99_ratio", float_value(self.p99_ratio));
    obj.into_value()
  }
}

/// Encodes one finite float, keeping the document valid for a non-finite input.
fn float_value(value: f64) -> Value {
  Value::new_f64(value).unwrap_or_else(Value::new_null)
}

/// Ratio with a defined value when the denominator is zero.
fn ratio(numerator: f64, denominator: f64) -> f64 {
  if denominator > 0.0 {
    numerator / denominator
  } else {
    0.0
  }
}
