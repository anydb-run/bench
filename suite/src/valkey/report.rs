//! Paired Valkey comparison report with JSON and Markdown projections.
//!
//! Memtier rows compare one workload shape at one connection count across the
//! three endpoints; go-ycsb rows do the same per datatype and worker count. The
//! container invariants, the idle-connection RSS sample and the CPU profiles are
//! recorded beside those rows so one document proves both throughput and the
//! architectural claims the baseline is meant to track.

use std::{
  fmt::Write,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, Object, Value, to_string_pretty};
use zmij::Buffer as FloatBuffer;

use crate::{
  error::Result,
  report::CheckRow,
  valkey::{
    invariant::InvariantCase,
    invocation::{DataKind, MemtierCase},
    memtier::MemtierStat,
    plan::{BuildRecord, GO_YCSB_VERSION, ImageRecord, MEMTIER_VERSION, PerfRecord},
    rss::{ACTIVE_SESSION_BYTE, IDLE_SLOT_BUDGET_BYTE, IDLE_SLOT_BYTE, IdleRssOutcome},
    target::ValkeyTarget,
  },
  ycsb::{Hotspot, OpLatency, Workload},
};

/// Dataset and invariant sizing recorded beside every sample.
#[derive(Debug, Clone)]
pub struct ReportParam {
  /// Whether the run used the smoke sizing.
  pub is_smoke: bool,
  /// Whether the output belongs to the published baseline directory.
  pub is_baseline: bool,
  /// Operator note; always empty in a baseline report.
  pub note: String,
  /// Binary facts.
  pub build: BuildRecord,
  /// Image facts.
  pub image: ImageRecord,
  /// Inline value ceiling read from the daemon configuration.
  pub inline_max_byte: u64,
  /// Full comparison fingerprint.
  pub config_fingerprint: String,
  /// Planned memtier connection counts.
  pub parallel_li: Vec<u32>,
  /// Planned go-ycsb worker counts.
  pub ycsb_thread_li: Vec<u32>,
  /// Logical element count of the invariant container.
  pub container_key_cnt: u64,
  /// Materialized keys of the invariant container.
  pub sample_key_cnt: u64,
  /// One in-flight write batch.
  pub batch_size: usize,
  /// Measured operations of one invariant.
  pub op_cnt: u64,
  /// Simultaneously parked idle connections.
  pub idle_conn_cnt: u32,
  /// go-ycsb field count of one record.
  pub field_cnt: u64,
  /// go-ycsb field width in bytes.
  pub field_len: u64,
}

/// One memtier sample.
#[derive(Debug, Clone)]
pub struct MemtierRow {
  /// Measured endpoint.
  pub target: ValkeyTarget,
  /// Workload shape.
  pub case: MemtierCase,
  /// Concurrent connections.
  pub parallel_cnt: u32,
  /// Parsed aggregate.
  pub stat: MemtierStat,
  /// Measurement file of this run.
  pub output_path: String,
}

/// One go-ycsb sample.
#[derive(Debug, Clone)]
pub struct YcsbRow {
  /// Measured endpoint.
  pub target: ValkeyTarget,
  /// Compared workload.
  pub workload: Workload,
  /// Value datatype actually used.
  pub data_kind: DataKind,
  /// Worker count of the run.
  pub thread_cnt: u32,
  /// Aggregate `TOTAL` row.
  pub total: OpLatency,
  /// Measurement file of this run.
  pub output_path: String,
}

/// One container invariant result.
#[derive(Debug, Clone)]
pub struct InvariantRow {
  /// Invariant name.
  pub case: InvariantCase,
  /// Whether every assertion of the invariant held.
  pub passed: bool,
  /// Median latency of the dominant operation.
  pub p50_us: f64,
  /// 99th percentile latency of the dominant operation.
  pub p99_us: f64,
  /// Measured evidence, including the logical and materialized sizes.
  pub detail: String,
}

/// The two-batch idle-connection RSS sample.
#[derive(Debug, Clone, Copy)]
pub struct IdleRssRow {
  /// Raw measurement.
  pub outcome: IdleRssOutcome,
}

/// One recorded CPU profile.
#[derive(Debug, Clone)]
pub struct ValkeyProfileRow {
  /// Profile label such as `memtier-get-set-1-10-p16`.
  pub label: String,
  /// Rendered top hotspot text path.
  pub hotspot_path: String,
  /// Ranked self-time hotspots.
  pub hotspot_li: Vec<Hotspot>,
}

/// Complete comparison report.
#[derive(Debug, Clone)]
pub struct ValkeyReport {
  /// Report title.
  pub title: String,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
  /// Upstream memtier release.
  pub memtier_version: &'static str,
  /// Upstream go-ycsb release.
  pub go_ycsb_version: &'static str,
  /// Recorded sizing parameters.
  pub param: ReportParam,
  /// Memtier samples.
  pub memtier_li: Vec<MemtierRow>,
  /// go-ycsb samples.
  pub ycsb_li: Vec<YcsbRow>,
  /// Container invariant results.
  pub invariant_li: Vec<InvariantRow>,
  /// Idle-connection RSS sample.
  pub idle: Option<IdleRssRow>,
  /// Recorded CPU profiles.
  pub profile_li: Vec<ValkeyProfileRow>,
  /// Evidence of every recorded CPU profile.
  pub perf_li: Vec<PerfRecord>,
  /// Assertions executed by the run.
  pub check_li: Vec<CheckRow>,
  /// Containers still running after the cleanup pass.
  pub residual_container_cnt: Option<usize>,
}

impl ValkeyReport {
  /// Builds an empty report stamped with the current time.
  #[must_use]
  pub fn new(param: ReportParam) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      title: format!(
        "Valkey 9.2.1 memtier {MEMTIER_VERSION} / go-ycsb {GO_YCSB_VERSION} anydbd vs valkey-server vs kvrocks"
      ),
      generated_unix_s,
      memtier_version: MEMTIER_VERSION,
      go_ycsb_version: GO_YCSB_VERSION,
      param,
      memtier_li: Vec::new(),
      ycsb_li: Vec::new(),
      invariant_li: Vec::new(),
      idle: None,
      profile_li: Vec::new(),
      perf_li: Vec::new(),
      check_li: Vec::new(),
      residual_container_cnt: None,
    }
  }

  /// Appends one memtier sample.
  pub fn push_memtier(&mut self, row: MemtierRow) {
    self.memtier_li.push(row);
  }

  /// Appends one go-ycsb sample.
  pub fn push_ycsb(&mut self, row: YcsbRow) {
    self.ycsb_li.push(row);
  }

  /// Appends one invariant result and its pass assertion.
  pub fn push_invariant(&mut self, row: InvariantRow) {
    self.check(row.case.check_name(), row.passed, row.detail.clone());
    self.invariant_li.push(row);
  }

  /// Records the idle-connection sample.
  pub fn set_idle(&mut self, outcome: IdleRssOutcome) {
    self.idle = Some(IdleRssRow { outcome });
  }

  /// Records one completed CPU profile.
  pub fn push_profile(&mut self, profile: ValkeyProfileRow) {
    self.profile_li.push(profile);
  }

  /// Records the evidence of one completed CPU profile.
  pub fn push_perf(&mut self, record: PerfRecord) {
    self.perf_li.push(record);
  }

  /// Appends one assertion.
  pub fn check(&mut self, name: &'static str, passed: bool, detail: impl Into<String>) {
    self.check_li.push(CheckRow {
      name,
      passed,
      detail: detail.into(),
    });
  }

  /// Whether every assertion passed.
  #[must_use]
  pub fn passed(&self) -> bool {
    self.check_li.iter().all(|check| check.passed)
  }

  /// Number of memtier samples.
  #[must_use]
  pub fn memtier_cnt(&self) -> usize {
    self.memtier_li.len()
  }

  /// Number of go-ycsb samples.
  #[must_use]
  pub fn ycsb_cnt(&self) -> usize {
    self.ycsb_li.len()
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
    obj.insert("memtier_version", self.memtier_version);
    obj.insert("go_ycsb_version", self.go_ycsb_version);
    obj.insert("is_smoke", self.param.is_smoke);
    obj.insert("is_baseline", self.param.is_baseline);
    if !self.param.is_baseline {
      obj.insert("note", self.param.note.as_str());
    }
    obj.insert("build_profile", self.param.build.build_profile.as_str());
    obj.insert("binary_path", self.param.build.binary_path.as_str());
    obj.insert("binary_sha256", self.param.build.binary_sha256.as_str());
    obj.insert("binary_byte", self.param.build.binary_byte);
    obj.insert("git_head", self.param.build.git_head.as_str());
    obj.insert("git_status_clean", self.param.build.git_status_clean);
    obj.insert(
      "anydbd_pid",
      match self.param.build.anydbd_pid {
        Some(pid) => Value::new_u64(u64::from(pid)),
        None => Value::new_null(),
      },
    );
    obj.insert("cpu_cnt", u64::from(self.param.image.cpu_cnt));
    obj.insert("pd_tag", self.param.image.pd_tag.as_str());
    obj.insert("tikv_tag", self.param.image.tikv_tag.as_str());
    obj.insert("valkey_image", self.param.image.valkey_image.as_str());
    obj.insert("kvrocks_image", self.param.image.kvrocks_image.as_str());
    obj.insert("valkey_digest", self.param.image.valkey_digest.as_str());
    obj.insert("kvrocks_digest", self.param.image.kvrocks_digest.as_str());
    obj.insert("inline_max_byte", self.param.inline_max_byte);
    obj.insert("config_fingerprint", self.param.config_fingerprint.as_str());
    let mut parallel_li = Array::new();
    for value in &self.param.parallel_li {
      parallel_li.push(u64::from(*value));
    }
    obj.insert("parallel_li", parallel_li);
    let mut thread_li = Array::new();
    for value in &self.param.ycsb_thread_li {
      thread_li.push(u64::from(*value));
    }
    obj.insert("ycsb_thread_li", thread_li);
    obj.insert("container_key_cnt", self.param.container_key_cnt);
    obj.insert("sample_key_cnt", self.param.sample_key_cnt);
    obj.insert("batch_size", self.param.batch_size as u64);
    obj.insert("op_cnt", self.param.op_cnt);
    obj.insert("idle_conn_cnt", u64::from(self.param.idle_conn_cnt));
    obj.insert("field_cnt", self.param.field_cnt);
    obj.insert("field_len", self.param.field_len);
    let mut data_li = Array::new();
    for data_kind in DataKind::LIST {
      data_li.push(data_kind.wire_name());
    }
    obj.insert("data_kind_li", data_li);
    let mut memtier_li = Array::new();
    for row in &self.memtier_li {
      memtier_li.push(row.to_value());
    }
    obj.insert("memtier_li", memtier_li);
    let mut ycsb_li = Array::new();
    for row in &self.ycsb_li {
      ycsb_li.push(row.to_value());
    }
    obj.insert("ycsb_li", ycsb_li);
    let mut invariant_li = Array::new();
    for row in &self.invariant_li {
      invariant_li.push(row.to_value());
    }
    obj.insert("invariant_li", invariant_li);
    obj.insert(
      "idle",
      match &self.idle {
        Some(row) => (*row).to_value(),
        None => Value::new_null(),
      },
    );
    let mut profile_li = Array::new();
    for profile in &self.profile_li {
      profile_li.push(profile.to_value());
    }
    obj.insert("profile_li", profile_li);
    let mut perf_li = Array::new();
    for record in &self.perf_li {
      perf_li.push(record.to_value());
    }
    obj.insert("perf_li", perf_li);
    let mut check_li = Array::new();
    for check in &self.check_li {
      let mut check_obj = Object::new();
      check_obj.insert("name", check.name);
      check_obj.insert("passed", check.passed);
      check_obj.insert("detail", check.detail.as_str());
      check_li.push(check_obj.into_value());
    }
    obj.insert("check_li", check_li);
    obj.insert(
      "residual_container_cnt",
      match self.residual_container_cnt {
        Some(count) => Value::new_u64(count as u64),
        None => Value::new_null(),
      },
    );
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
      "- baseline: `{}`\n- smoke: `{}`\n- build_profile: `{}`\n- binary_path: `{}`\n- binary_sha256: `{}`\n- binary_byte: `{}`\n- git_head: `{}`\n- git_status_clean: `{}`\n- anydbd_pid: `{}`\n- cpu_cnt: `{}`\n- pd_tag: `{}`\n- tikv_tag: `{}`\n- valkey_image: `{}`\n- valkey_digest: `{}`\n- kvrocks_image: `{}`\n- kvrocks_digest: `{}`\n- inline_max_byte: `{}`\n- parallel_li: `{:?}`\n- ycsb_thread_li: `{:?}`\n- config_fingerprint: `{}`\n- container_key_cnt: `{}`\n- sample_key_cnt: `{}`\n- batch_size: `{}`\n- op_cnt: `{}`\n- idle_conn_cnt: `{}`\n- field_cnt: `{}`\n- field_len: `{}`\n- generated_unix_s: `{}`\n- assertions: `{}/{}`",
      self.param.is_baseline,
      self.param.is_smoke,
      self.param.build.build_profile,
      self.param.build.binary_path,
      self.param.build.binary_sha256,
      self.param.build.binary_byte,
      self.param.build.git_head,
      self.param.build.git_status_clean,
      self
        .param
        .build
        .anydbd_pid
        .map_or_else(|| String::from("none"), |pid| pid.to_string()),
      self.param.image.cpu_cnt,
      self.param.image.pd_tag,
      self.param.image.tikv_tag,
      self.param.image.valkey_image,
      self.param.image.valkey_digest,
      self.param.image.kvrocks_image,
      self.param.image.kvrocks_digest,
      self.param.inline_max_byte,
      self.param.parallel_li,
      self.param.ycsb_thread_li,
      self.param.config_fingerprint,
      self.param.container_key_cnt,
      self.param.sample_key_cnt,
      self.param.batch_size,
      self.param.op_cnt,
      self.param.idle_conn_cnt,
      self.param.field_cnt,
      self.param.field_len,
      self.generated_unix_s,
      self.check_li.iter().filter(|check| check.passed).count(),
      self.check_li.len()
    );
    if !self.param.note.is_empty() {
      let _ = writeln!(out, "- note: `{}`", self.param.note);
    }
    let _ = writeln!(out);
    self.write_memtier(&mut out);
    self.write_memtier_ratio(&mut out);
    self.write_ycsb(&mut out);
    self.write_invariant(&mut out);
    self.write_idle(&mut out);
    self.write_profile(&mut out);
    self.write_check(&mut out);
    out
  }

  /// Renders the memtier throughput table.
  fn write_memtier(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## memtier throughput");
    let _ = writeln!(out);
    let _ = writeln!(out, "Connection count is one client per memtier thread.");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| method | connections | server | ops/sec | p50 ms | p95 ms | p99 ms | errors |"
    );
    let _ = writeln!(out, "|---|---:|---|---:|---:|---:|---:|---:|");
    for row in &self.memtier_li {
      let ops = fmt.format(row.stat.ops_sec).to_owned();
      let p50 = fmt.format(row.stat.p50_ms).to_owned();
      let p95 = fmt.format(row.stat.p95_ms).to_owned();
      let p99 = fmt.format(row.stat.p99_ms).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {} | {ops} | {p50} | {p95} | {p99} | {} |",
        row.case.name(),
        row.parallel_cnt,
        row.target.name(),
        row.stat.error_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the AnyDB-relative memtier ratios.
  fn write_memtier_ratio(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## memtier AnyDB ratios");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "Ratios are `anydbd / competitor`; throughput above one and p99 below one favour AnyDB."
    );
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| method | connections | ops vs valkey-server | p99 vs valkey-server | ops vs kvrocks | p99 vs kvrocks |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|");
    for row in &self.memtier_li {
      if row.target != ValkeyTarget::AnyDb {
        continue;
      }
      let valkey_ops = self.ratio_memtier(row, ValkeyTarget::Valkey, true);
      let valkey_p99 = self.ratio_memtier(row, ValkeyTarget::Valkey, false);
      let kvrocks_ops = self.ratio_memtier(row, ValkeyTarget::Kvrocks, true);
      let kvrocks_p99 = self.ratio_memtier(row, ValkeyTarget::Kvrocks, false);
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {} |",
        row.case.name(),
        row.parallel_cnt,
        fmt_opt_ratio(&mut fmt, valkey_ops),
        fmt_opt_ratio(&mut fmt, valkey_p99),
        fmt_opt_ratio(&mut fmt, kvrocks_ops),
        fmt_opt_ratio(&mut fmt, kvrocks_p99)
      );
    }
    let _ = writeln!(out);
  }

  /// Returns the throughput or p99 ratio of one AnyDB sample against `other`.
  fn ratio_memtier(&self, anydb: &MemtierRow, other: ValkeyTarget, is_ops: bool) -> Option<f64> {
    let peer = self.memtier_li.iter().find(|row| {
      row.target == other && row.case == anydb.case && row.parallel_cnt == anydb.parallel_cnt
    })?;
    let (numerator, denominator) = if is_ops {
      (anydb.stat.ops_sec, peer.stat.ops_sec)
    } else {
      (anydb.stat.p99_ms, peer.stat.p99_ms)
    };
    Some(ratio(numerator, denominator))
  }

  /// Renders the go-ycsb throughput table.
  fn write_ycsb(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## go-ycsb throughput");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "Only the `string` and `hash` datatypes run through go-ycsb; JSON coverage lives in the `$` path invariant."
    );
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| workload | datatype | workers | server | ops/sec | p50 us | p95 us | p99 us |"
    );
    let _ = writeln!(out, "|---|---|---:|---|---:|---:|---:|---:|");
    for row in &self.ycsb_li {
      let ops = fmt.format(row.total.ops).to_owned();
      let p50 = fmt.format(row.total.p50_us).to_owned();
      let p95 = fmt.format(row.total.p95_us).to_owned();
      let p99 = fmt.format(row.total.p99_us).to_owned();
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {ops} | {p50} | {p95} | {p99} |",
        row.workload.name(),
        row.data_kind.wire_name(),
        row.thread_cnt,
        row.target.name()
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the container invariant table.
  fn write_invariant(&self, out: &mut String) {
    let mut fmt = FloatBuffer::new();
    let _ = writeln!(out, "## Container invariants");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "The container is a sparse sample of a logical address space; both sizes are recorded so the invariant never implies a full materialization."
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "| invariant | status | p50 us | p99 us | detail |");
    let _ = writeln!(out, "|---|---|---:|---:|---|");
    for row in &self.invariant_li {
      let status = if row.passed { "PASS" } else { "FAIL" };
      let p50 = fmt.format(row.p50_us).to_owned();
      let p99 = fmt.format(row.p99_us).to_owned();
      let _ = writeln!(
        out,
        "| {} | {status} | {p50} | {p99} | {} |",
        row.case.name(),
        row.detail
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the idle-connection RSS result.
  fn write_idle(&self, out: &mut String) {
    let Some(row) = &self.idle else {
      return;
    };
    let mut fmt = FloatBuffer::new();
    let outcome = row.outcome;
    let _ = writeln!(out, "## Idle connection RSS");
    let _ = writeln!(out);
    let marginal = fmt.format(outcome.marginal_byte()).to_owned();
    let mean = fmt.format(outcome.mean_byte()).to_owned();
    let _ = writeln!(
      out,
      "- warm-up connections: `{}`\n- measured connections: `{}`\n- RSS before: `{}` B\n- RSS after warm-up: `{}` B\n- RSS after measured batch: `{}` B\n- marginal bytes per connection: `{marginal}`\n- mean bytes per connection: `{mean}`\n- budget: `{IDLE_SLOT_BUDGET_BYTE}` B\n- parked slot size: `{IDLE_SLOT_BYTE}` B\n- active session size: `{ACTIVE_SESSION_BYTE}` B",
      outcome.warmup_conn_cnt,
      outcome.measure_conn_cnt,
      outcome.rss_before_byte,
      outcome.rss_warm_byte,
      outcome.rss_full_byte
    );
    let _ = writeln!(out);
  }

  /// Renders the ranked CPU profiles, when profiling was requested.
  fn write_profile(&self, out: &mut String) {
    if self.profile_li.is_empty() {
      return;
    }
    let _ = writeln!(out, "## CPU profiles");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "Sampled with `perf record -F 99 -e cpu-clock:u --call-graph dwarf,16384 -p <server pid>` and ranked with `perf report --stdio --no-children -g folded`. Overhead is self time."
    );
    let _ = writeln!(out);
    for profile in &self.profile_li {
      let _ = writeln!(out, "### {}", profile.label);
      let _ = writeln!(out);
      let _ = writeln!(out, "| rank | self overhead | symbol |");
      let _ = writeln!(out, "|---:|---:|---|");
      for (rank, hotspot) in profile.hotspot_li.iter().enumerate() {
        let _ = writeln!(
          out,
          "| {} | {:.2}% | `{}` |",
          rank + 1,
          hotspot.overhead_pct,
          hotspot.symbol
        );
      }
      let _ = writeln!(out);
      let _ = writeln!(out, "- `{}`", profile.hotspot_path);
      let _ = writeln!(out);
    }
    if self.perf_li.is_empty() {
      return;
    }
    let _ = writeln!(out, "### perf evidence");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| profile | samples | lost | perf_event_paranoid | binary profile | hotspot count |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---|---:|");
    for record in &self.perf_li {
      let _ = writeln!(
        out,
        "| {} | {} | {} | {} | {} | {} |",
        record.label,
        record.sample_cnt,
        record.lost_sample_cnt,
        record.perf_event_paranoid,
        record.binary_profile,
        record.hotspot_cnt
      );
    }
    let _ = writeln!(out);
  }

  /// Renders the assertion table.
  fn write_check(&self, out: &mut String) {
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
}

impl MemtierRow {
  /// Builds the JSON object of one memtier sample.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("target", self.target.name());
    obj.insert("method", self.case.name());
    obj.insert("mix", self.case.mix());
    obj.insert("parallel_cnt", u64::from(self.parallel_cnt));
    obj.insert("count", self.stat.count);
    obj.insert("ops_sec", float_value(self.stat.ops_sec));
    obj.insert("avg_ms", float_value(self.stat.avg_ms));
    obj.insert("p50_ms", float_value(self.stat.p50_ms));
    obj.insert("p95_ms", float_value(self.stat.p95_ms));
    obj.insert("p99_ms", float_value(self.stat.p99_ms));
    obj.insert("error_cnt", self.stat.error_cnt);
    obj.insert("output_path", self.output_path.as_str());
    obj.into_value()
  }
}

impl YcsbRow {
  /// Builds the JSON object of one go-ycsb sample.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("target", self.target.name());
    obj.insert("workload", self.workload.name());
    obj.insert("datatype", self.data_kind.wire_name());
    obj.insert("thread_cnt", u64::from(self.thread_cnt));
    obj.insert("count", self.total.count);
    obj.insert("ops", float_value(self.total.ops));
    obj.insert("p50_us", float_value(self.total.p50_us));
    obj.insert("p95_us", float_value(self.total.p95_us));
    obj.insert("p99_us", float_value(self.total.p99_us));
    obj.insert("output_path", self.output_path.as_str());
    obj.into_value()
  }
}

impl InvariantRow {
  /// Builds the JSON object of one invariant result.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("case", self.case.name());
    obj.insert("passed", self.passed);
    obj.insert("p50_us", float_value(self.p50_us));
    obj.insert("p99_us", float_value(self.p99_us));
    obj.insert("detail", self.detail.as_str());
    obj.into_value()
  }
}

impl IdleRssRow {
  /// Builds the JSON object of the idle-connection sample.
  fn to_value(self) -> Value {
    let outcome = self.outcome;
    let mut obj = Object::new();
    obj.insert("warmup_conn_cnt", u64::from(outcome.warmup_conn_cnt));
    obj.insert("measure_conn_cnt", u64::from(outcome.measure_conn_cnt));
    obj.insert("rss_before_byte", outcome.rss_before_byte);
    obj.insert("rss_warm_byte", outcome.rss_warm_byte);
    obj.insert("rss_full_byte", outcome.rss_full_byte);
    obj.insert("marginal_byte", float_value(outcome.marginal_byte()));
    obj.insert("mean_byte", float_value(outcome.mean_byte()));
    obj.insert("budget_byte", IDLE_SLOT_BUDGET_BYTE);
    obj.insert("slot_byte", IDLE_SLOT_BYTE);
    obj.insert("active_session_byte", ACTIVE_SESSION_BYTE);
    obj.insert("passed", outcome.within_budget());
    obj.into_value()
  }
}

impl PerfRecord {
  /// Builds the JSON object of one profile evidence record.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("label", self.label.as_str());
    obj.insert("sample_cnt", self.sample_cnt);
    obj.insert("lost_sample_cnt", self.lost_sample_cnt);
    obj.insert("perf_event_paranoid", i64::from(self.perf_event_paranoid));
    obj.insert("binary_sha256", self.binary_sha256.as_str());
    obj.insert("binary_profile", self.binary_profile.as_str());
    obj.insert("hotspot_cnt", self.hotspot_cnt as u64);
    obj.into_value()
  }
}

impl ValkeyProfileRow {
  /// Builds the JSON object of one CPU profile.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("label", self.label.as_str());
    obj.insert("hotspot_path", self.hotspot_path.as_str());
    let mut hotspot_li = Array::new();
    for hotspot in &self.hotspot_li {
      let mut row = Object::new();
      row.insert("symbol", hotspot.symbol.as_str());
      row.insert("overhead_pct", float_value(hotspot.overhead_pct));
      hotspot_li.push(row);
    }
    obj.insert("hotspot_li", hotspot_li);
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

/// Formats an optional ratio, or `n/a` when the pair is incomplete.
fn fmt_opt_ratio(fmt: &mut FloatBuffer, value: Option<f64>) -> String {
  value.map_or_else(|| String::from("n/a"), |value| fmt.format(value).to_owned())
}
