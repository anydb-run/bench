//! Report projection of the mixed-object S3 benchmark.
//!
//! The report carries the raw group matrix, the memory-model ablation, the
//! cancel audit and the cleanup inventory, and renders it as JSON, Markdown
//! and the shared [`BenchReport`] every benchmark binary prints.

use std::{
  fmt::Write,
  time::{SystemTime, UNIX_EPOCH},
};

use sonic_rs::{Array, Object, Value, to_string_pretty};

use crate::{
  error::Result,
  report::{
    AblationSpec, BenchReport, check_value_li, float_value, opt_float_value, safe_ratio,
    write_check_li,
  },
  s3::{
    DIM,
    client::is_success,
    config::{AccessDist, RoundPhase, S3BenchConfig, WorkloadMix},
    telemetry::{BottleneckKind, ResourceDelta, SaturationCheck},
    tier_amp::{
      ServerWriteAmpDelta, TierAmpSample, insert_tier_json, push_tier_bench_metrics,
      write_tier_markdown,
    },
  },
};

/// Inserts `key => value` pairs into one JSON object.
macro_rules! insert_fields {
  ($obj:expr, $($key:literal => $value:expr),+ $(,)?) => {
    $( $obj.insert($key, $value); )+
  };
}

/// Writes one formatted line into the Markdown buffer.
macro_rules! write_line {
  ($out:expr; $fmt:literal; $($arg:expr),+ $(,)?) => {
    let _ = writeln!($out, $fmt, $($arg),+);
  };
  ($out:expr; $fmt:literal) => {
    let _ = writeln!($out, $fmt);
  };
}

/// Bytes of one mebibyte.
pub const MIB: f64 = 1_048_576.0;

/// One `(size, distribution, mix, concurrency)` group of the matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupKey {
  /// Object length in bytes.
  pub size_byte: usize,
  /// Key access distribution.
  pub dist: AccessDist,
  /// Operation mix.
  pub mix: WorkloadMix,
  /// Client concurrency.
  pub concurrency: usize,
}

impl GroupKey {
  /// Compact group label used by report rows.
  #[must_use]
  pub fn note(&self) -> String {
    format!(
      "{}b {} {} c{}",
      self.size_byte,
      self.dist.name(),
      self.mix.name(),
      self.concurrency
    )
  }
}

/// One measured round.
#[derive(Debug, Clone, PartialEq)]
pub struct RoundSample {
  /// Cold or warm phase.
  pub phase: RoundPhase,
  /// Round number inside the phase.
  pub round_idx: usize,
  /// Completed operations.
  pub op_cnt: u64,
  /// Failed or digest-mismatched operations.
  pub err_cnt: u64,
  /// Socket-level client failures.
  pub socket_error_cnt: u64,
  /// Payload bytes moved.
  pub byte_cnt: u64,
  /// Round duration in seconds.
  pub elapsed_s: f64,
  /// Request latency median in microseconds.
  pub p50_us: f64,
  /// Request latency 95th percentile in microseconds.
  pub p95_us: f64,
  /// Request latency 99th percentile in microseconds.
  pub p99_us: f64,
  /// First response byte median in microseconds.
  pub first_byte_p50_us: f64,
  /// First response byte 99th percentile in microseconds.
  pub first_byte_p99_us: f64,
  /// Aggregate throughput in bytes per second.
  pub throughput_byte_s: f64,
  /// Saturation evidence of the generating side.
  pub saturation: SaturationCheck,
  /// Bottleneck classification of this round.
  pub bottleneck: BottleneckKind,
  /// Resource counters of this round.
  pub resource: ResourceDelta,
}

/// One group of the matrix with its cold and warm phases.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupSummary {
  /// Group identity.
  pub key: GroupKey,
  /// First round after seeding.
  pub cold: RoundSample,
  /// Median of the warm rounds.
  pub warm: RoundSample,
  /// Median warm throughput in bytes per second.
  pub median_throughput_byte_s: f64,
  /// Relative warm throughput spread in percent.
  pub fluctuation_pct: f64,
  /// Cold throughput over warm throughput.
  pub cold_vs_warm_ratio: f64,
  /// Bottleneck classification of the warm median.
  pub bottleneck: BottleneckKind,
  /// Measured warm round count.
  pub warm_round_cnt: usize,
  /// Warm throughput of every measured round.
  pub warm_throughput_li: Vec<f64>,
}

/// Peak-heap comparison of the two object memory models.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct MemoryModelAblation {
  /// Concurrent client count of the model.
  pub client_cnt: usize,
  /// Object length in bytes.
  pub obj_byte: usize,
  /// Streaming window budget in bytes.
  pub window_byte: usize,
  /// Peak heap of the `O(C * N)` buffered model.
  pub buffered_peak_byte: usize,
  /// Peak heap of the `O(C * W)` streamed model.
  pub streamed_peak_byte: usize,
  /// Duration of one buffered upload in nanoseconds.
  pub buffered_time_ns: u64,
  /// Duration of one streamed upload in nanoseconds.
  pub streamed_time_ns: u64,
  /// Status of the buffered upload.
  pub buffered_status: u16,
  /// Status of the streamed upload.
  pub streamed_status: u16,
}

/// Result of the cancel-after-first-chunk audit.
#[derive(Debug, Clone, PartialEq)]
pub struct CancelAudit {
  /// Whether the audit ran.
  pub executed: bool,
  /// Key of the ranged read.
  pub key: String,
  /// Status of the aborted ranged read.
  pub range_status: u16,
  /// Whether the received prefix matched the deterministic generator.
  pub range_prefix_ok: bool,
  /// Whether no terminal chunk was observed before the early close.
  pub range_terminal_chunk_absent: bool,
  /// Decoded bytes received before the close.
  pub range_decoded_byte: u64,
  /// `Content-Range` header of the partial response.
  pub range_content_range: Option<String>,
  /// Status of the aborted upload, zero when no response was read.
  pub put_status: u16,
  /// Whether the aborted upload left no visible object.
  pub put_absent_ok: bool,
  /// Status of the consistency re-read.
  pub reread_status: u16,
  /// Whether the consistency re-read matched byte-for-byte.
  pub reread_ok: bool,
  /// Whether every audit assertion passed.
  pub passed: bool,
}

impl CancelAudit {
  /// Audit result of a run that skipped the cancel phase.
  #[must_use]
  pub fn skipped() -> Self {
    Self {
      executed: false,
      key: String::new(),
      range_status: 0,
      range_prefix_ok: false,
      range_terminal_chunk_absent: false,
      range_decoded_byte: 0,
      range_content_range: None,
      put_status: 0,
      put_absent_ok: false,
      reread_status: 0,
      reread_ok: false,
      passed: true,
    }
  }

  /// Whether the audit passed or did not run.
  #[must_use]
  pub fn is_ok(&self) -> bool {
    !self.executed || self.passed
  }

  /// Compact evidence line.
  #[must_use]
  pub fn detail(&self) -> String {
    if !self.executed {
      return String::from("cancel audit skipped by configuration");
    }
    format!(
      "range status={} prefix_ok={} terminal_chunk_absent={} decoded={}B content_range={}; aborted put status={} invisible={}; reread status={} ok={}",
      self.range_status,
      self.range_prefix_ok,
      self.range_terminal_chunk_absent,
      self.range_decoded_byte,
      self.range_content_range.as_deref().unwrap_or("-"),
      self.put_status,
      self.put_absent_ok,
      self.reread_status,
      self.reread_ok
    )
  }
}

/// Resource inventory checked before and after cleanup.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct CleanupInventory {
  /// Isolated bucket of this run.
  pub bucket: String,
  /// Objects seeded by this run.
  pub seeded_obj_cnt: usize,
  /// Objects listed before deletion.
  pub listed_obj_cnt: usize,
  /// Objects deleted by this run.
  pub deleted_obj_cnt: usize,
  /// Objects still listed after deletion.
  pub remaining_obj_cnt: usize,
  /// Whether the bucket was deleted.
  pub bucket_deleted: bool,
  /// Whether only this run's isolated bucket was released.
  pub clean: bool,
}

/// Complete report of one mixed-object benchmark run.
#[derive(Debug, Clone)]
pub struct S3BenchReport {
  /// Report label (`smoke` or `full`).
  pub mode: String,
  /// Isolated bucket of this run.
  pub bucket: String,
  /// Whether the run talked to a real endpoint.
  pub live: bool,
  /// Configured seeded object count.
  pub obj_cnt: usize,
  /// Objects actually seeded.
  pub seeded_obj_cnt: usize,
  /// Measured warm rounds per group.
  pub round_cnt: usize,
  /// Seconds of every round.
  pub round_secs: u64,
  /// Streaming window budget in bytes.
  pub stream_window_bytes: usize,
  /// Expected number of matrix groups.
  pub expected_group_cnt: usize,
  /// Whether the read-your-own-write check passed.
  pub ryow_passed: bool,
  /// Objects re-read by the read-your-own-write check.
  pub ryow_checked_cnt: usize,
  /// Evidence of the read-your-own-write check.
  pub ryow_detail: String,
  /// RSS change across seeding in bytes.
  pub seed_rss_delta_byte: Option<i64>,
  /// Seeding RSS change per seeded object in bytes.
  pub rss_byte_per_obj: Option<f64>,
  /// Measured matrix.
  pub group_li: Vec<GroupSummary>,
  /// Three-tier placement and pattern-contrast telemetry samples.
  pub tier_amp_li: Vec<TierAmpSample>,
  /// Run-wide server KV and object-pool write amplification delta.
  pub server_write_amp: Option<ServerWriteAmpDelta>,
  /// Memory model ablation.
  pub ablation: MemoryModelAblation,
  /// Cancel audit.
  pub cancel: CancelAudit,
  /// Cleanup inventory.
  pub cleanup: CleanupInventory,
  /// Unix timestamp of the run.
  pub generated_unix_s: u64,
}

impl S3BenchReport {
  /// Builds an empty report stamped with the run start time.
  #[must_use]
  pub fn new(config: &S3BenchConfig, bucket: &str, seeded_obj_cnt: usize) -> Self {
    let generated_unix_s = SystemTime::now()
      .duration_since(UNIX_EPOCH)
      .map(|dur| dur.as_secs())
      .unwrap_or_default();
    Self {
      mode: config.mode.clone(),
      bucket: bucket.to_owned(),
      live: true,
      obj_cnt: config.obj_cnt as usize,
      seeded_obj_cnt,
      round_cnt: config.round_cnt,
      round_secs: config.round_secs,
      stream_window_bytes: config.stream_window_bytes,
      expected_group_cnt: config.group_cnt(),
      ryow_passed: false,
      ryow_checked_cnt: 0,
      ryow_detail: String::new(),
      seed_rss_delta_byte: None,
      rss_byte_per_obj: None,
      group_li: Vec::new(),
      tier_amp_li: Vec::new(),
      server_write_amp: None,
      ablation: MemoryModelAblation::default(),
      cancel: CancelAudit::skipped(),
      cleanup: CleanupInventory {
        bucket: bucket.to_owned(),
        seeded_obj_cnt,
        ..CleanupInventory::default()
      },
      generated_unix_s,
    }
  }

  /// Summary of one measured group.
  #[must_use]
  pub fn group(&self, key: &GroupKey) -> Option<&GroupSummary> {
    self.group_li.iter().find(|group| group.key == *key)
  }

  /// Number of warm groups that produced a valid measurement without errors.
  #[must_use]
  pub fn valid_group_cnt(&self) -> usize {
    self
      .group_li
      .iter()
      .filter(|group| {
        group.warm.saturation.valid
          && group.cold.saturation.valid
          && group.cold.err_cnt == 0
          && group.warm.err_cnt == 0
      })
      .count()
  }

  /// Whether every assertion of the shared report passed.
  #[must_use]
  pub fn passed(&self) -> bool {
    self.to_bench_report().passed()
  }

  /// Builds the shared benchmark report of this run.
  #[must_use]
  pub fn to_bench_report(&self) -> BenchReport {
    let mut report = BenchReport::new(
      "anydb s3 mixed-object benchmark",
      self.mode.as_str(),
      self.live,
    );
    report.push(
      DIM,
      "seeded_obj_cnt",
      self.seeded_obj_cnt as f64,
      "obj",
      format!(
        "isolated bucket {} of {} configured objects",
        self.bucket, self.obj_cnt
      ),
    );
    report.push(
      DIM,
      "seed_rss_delta_byte",
      self.seed_rss_delta_byte.map_or(0.0, |delta| delta as f64),
      "byte",
      format!("rss change across seeding {} objects", self.seeded_obj_cnt),
    );
    report.push(
      DIM,
      "rss_byte_per_obj",
      self.rss_byte_per_obj.unwrap_or(0.0),
      "byte/obj",
      format!(
        "seeding rss change per object over {} objects",
        self.seeded_obj_cnt
      ),
    );
    for group in &self.group_li {
      let note = format!("{} {}", group.key.note(), group.bottleneck.name());
      for (metric, value, unit) in [
        (
          "throughput_mib_s",
          group.median_throughput_byte_s / MIB,
          "MiB/s",
        ),
        ("warm_p50_us", group.warm.p50_us, "us"),
        ("warm_p99_us", group.warm.p99_us, "us"),
        ("first_byte_p99_us", group.warm.first_byte_p99_us, "us"),
        ("fluctuation_pct", group.fluctuation_pct, "%"),
        ("cold_vs_warm_ratio", group.cold_vs_warm_ratio, "ratio"),
        ("client_cpu_util", group.warm.saturation.cpu_util, "core"),
        ("rss_byte", group.warm.resource.rss_byte as f64, "byte"),
      ] {
        report.push(DIM, metric, value, unit, note.clone());
      }
    }
    push_tier_bench_metrics(
      &mut report,
      &self.tier_amp_li,
      self.server_write_amp.as_ref(),
    );
    let buffered_peak = self.ablation.buffered_peak_byte as f64;
    report.push_ablation_baseline(AblationSpec {
      dimension: DIM,
      variant: "buffered_o_client_times_object",
      metric: "peak_heap_byte",
      value: buffered_peak,
      unit: "byte",
      baseline: buffered_peak,
      note: "one full object buffer per concurrent client",
    });
    report.push_ablation_variant(AblationSpec {
      dimension: DIM,
      variant: "streamed_o_client_times_window",
      metric: "peak_heap_byte",
      value: self.ablation.streamed_peak_byte as f64,
      unit: "byte",
      baseline: buffered_peak,
      note: "one streaming window per concurrent client",
    });
    let buffered_ns = self.ablation.buffered_time_ns as f64;
    report.push_ablation_baseline(AblationSpec {
      dimension: DIM,
      variant: "buffered_o_client_times_object",
      metric: "put_ns",
      value: buffered_ns,
      unit: "ns",
      baseline: buffered_ns,
      note: "buffered upload of the largest object",
    });
    report.push_ablation_variant(AblationSpec {
      dimension: DIM,
      variant: "streamed_o_client_times_window",
      metric: "put_ns",
      value: self.ablation.streamed_time_ns as f64,
      unit: "ns",
      baseline: buffered_ns,
      note: "streamed upload of the largest object",
    });
    report.check(
      "s3_ryow_readable",
      self.ryow_passed,
      format!(
        "{} objects checked: {}",
        self.ryow_checked_cnt, self.ryow_detail
      ),
    );
    report.check(
      "s3_group_matrix_complete",
      self.group_li.len() == self.expected_group_cnt,
      format!(
        "{} of {} groups",
        self.group_li.len(),
        self.expected_group_cnt
      ),
    );
    report.check(
      "s3_groups_valid",
      self.valid_group_cnt() == self.group_li.len() && !self.group_li.is_empty(),
      format!(
        "{}/{} groups valid",
        self.valid_group_cnt(),
        self.group_li.len()
      ),
    );
    let cold_warm_ok = self
      .group_li
      .iter()
      .all(|group| group.cold.op_cnt > 0 && group.warm.op_cnt > 0 && group.warm_round_cnt >= 1);
    report.check(
      "s3_cold_warm_recorded",
      cold_warm_ok && !self.group_li.is_empty(),
      format!("cold + {} warm rounds per group", self.round_cnt),
    );
    report.check("s3_cancel_audit", self.cancel.is_ok(), self.cancel.detail());
    let ablation_ok = self.ablation.streamed_peak_byte <= self.ablation.buffered_peak_byte
      && is_success(self.ablation.buffered_status)
      && is_success(self.ablation.streamed_status);
    report.check(
      "s3_memory_model_bounded",
      ablation_ok,
      format!(
        "streamed {}B (status {}) <= buffered {}B (status {}) for c{} n{} w{}",
        self.ablation.streamed_peak_byte,
        self.ablation.streamed_status,
        self.ablation.buffered_peak_byte,
        self.ablation.buffered_status,
        self.ablation.client_cnt,
        self.ablation.obj_byte,
        self.ablation.window_byte
      ),
    );
    report.check(
      "s3_cleanup_clean",
      self.cleanup.clean,
      format!(
        "bucket {} listed {} deleted {} remaining {} bucket_deleted {}",
        self.cleanup.bucket,
        self.cleanup.listed_obj_cnt,
        self.cleanup.deleted_obj_cnt,
        self.cleanup.remaining_obj_cnt,
        self.cleanup.bucket_deleted
      ),
    );
    report
  }

  /// Builds the JSON document.
  ///
  /// # Errors
  ///
  /// Returns a serialization failure.
  pub fn to_json(&self) -> Result<String> {
    Ok(to_string_pretty(&self.to_value())?)
  }

  /// Builds the JSON value of this report.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    insert_fields!(
      obj,
      "title" => "anydb s3 mixed-object benchmark", "mode" => self.mode.as_str(),
      "live" => self.live, "generated_unix_s" => self.generated_unix_s,
      "bucket" => self.bucket.as_str(), "obj_cnt" => self.obj_cnt as u64,
      "seeded_obj_cnt" => self.seeded_obj_cnt as u64, "round_cnt" => self.round_cnt as u64,
      "round_secs" => self.round_secs, "stream_window_bytes" => self.stream_window_bytes as u64,
      "expected_group_cnt" => self.expected_group_cnt as u64,
      "ryow_passed" => self.ryow_passed, "ryow_checked_cnt" => self.ryow_checked_cnt as u64,
      "ryow_detail" => self.ryow_detail.as_str(),
      "seed_rss_delta_byte" => self.seed_rss_delta_byte.map_or_else(Value::new_null, Value::new_i64),
      "rss_byte_per_obj" => opt_float_value(self.rss_byte_per_obj),
    );
    let mut group_li = Array::new();
    for group in &self.group_li {
      group_li.push(group.to_value());
    }
    obj.insert("group_li", group_li);
    insert_tier_json(&mut obj, &self.tier_amp_li, self.server_write_amp.as_ref());
    obj.insert("memory_ablation", self.ablation.to_value());
    obj.insert("cancel", self.cancel.to_value());
    obj.insert("cleanup", self.cleanup.to_value());
    let bench = self.to_bench_report();
    obj.insert("checks", check_value_li(&bench.check_li));
    obj.into_value()
  }

  /// Renders the report as a Markdown document.
  #[must_use]
  pub fn to_markdown(&self) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "# anydb s3 mixed-object benchmark");
    let _ = writeln!(out);
    write_line!(
      out;
      "- mode: `{}`\n- live: `{}`\n- generated_unix_s: `{}`\n- bucket: `{}`\n- seeded_obj_cnt: `{}`/`{}`\n- round_cnt: `{}`\n- round_secs: `{}`\n- stream_window_bytes: `{}`\n- seed_rss_delta_byte: `{}`\n- rss_byte_per_obj: `{}`";
      self.mode, self.live, self.generated_unix_s, self.bucket,
      self.seeded_obj_cnt, self.obj_cnt, self.round_cnt, self.round_secs,
      self.stream_window_bytes,
      self.seed_rss_delta_byte.map_or_else(|| String::from("n/a"), |delta| delta.to_string()),
      self.rss_byte_per_obj.map_or_else(|| String::from("n/a"), fmt_f64)
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "## Groups");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| size | dist | mix | conc | phase | MiB/s | p50 us | p99 us | first byte p99 us | fluctuation % | bottleneck | valid |"
    );
    write_line!(out; "|---|---|---|---:|---|---:|---:|---:|---:|---:|---|---|");
    for group in &self.group_li {
      for (phase, sample, tput, bottleneck) in [
        (
          "cold",
          &group.cold,
          group.cold.throughput_byte_s,
          group.cold.bottleneck,
        ),
        (
          "warm",
          &group.warm,
          group.median_throughput_byte_s,
          group.bottleneck,
        ),
      ] {
        write_line!(
          out;
          "| {} | {} | {} | {} | {phase} | {} | {} | {} | {} | {} | {} | {} |";
          group.key.size_byte, group.key.dist.name(), group.key.mix.name(), group.key.concurrency,
          fmt_f64(tput / MIB), fmt_f64(sample.p50_us), fmt_f64(sample.p99_us),
          fmt_f64(sample.first_byte_p99_us), fmt_f64(group.fluctuation_pct),
          bottleneck.name(), sample.saturation.valid && sample.err_cnt == 0
        );
      }
    }
    let _ = writeln!(out);
    write_tier_markdown(&mut out, &self.tier_amp_li, self.server_write_amp.as_ref());
    let _ = writeln!(out);
    let _ = writeln!(out, "## Memory model ablation");
    let _ = writeln!(out);
    let _ = writeln!(
      out,
      "| variant | clients | object byte | window byte | peak heap byte | put ns | status |"
    );
    let _ = writeln!(out, "|---|---:|---:|---:|---:|---:|---:|");
    write_line!(
      out;
      "| o_client_times_object | {} | {} | {} | {} | {} | {} |";
      self.ablation.client_cnt, self.ablation.obj_byte, self.ablation.window_byte,
      self.ablation.buffered_peak_byte, self.ablation.buffered_time_ns, self.ablation.buffered_status
    );
    write_line!(
      out;
      "| o_client_times_window | {} | {} | {} | {} | {} | {} |";
      self.ablation.client_cnt, self.ablation.obj_byte, self.ablation.window_byte,
      self.ablation.streamed_peak_byte, self.ablation.streamed_time_ns, self.ablation.streamed_status
    );
    let _ = writeln!(out);
    let _ = writeln!(out, "## Cancel audit");
    let _ = writeln!(out);
    let _ = writeln!(out, "- executed: `{}`", self.cancel.executed);
    let _ = writeln!(out, "- key: `{}`", self.cancel.key);
    let _ = writeln!(out, "- detail: {}", self.cancel.detail());
    let _ = writeln!(out);
    let _ = writeln!(out, "## Cleanup inventory");
    let _ = writeln!(out);
    write_line!(
      out;
      "- bucket: `{}`\n- seeded_obj_cnt: `{}`\n- listed_obj_cnt: `{}`\n- deleted_obj_cnt: `{}`\n- remaining_obj_cnt: `{}`\n- bucket_deleted: `{}`\n- clean: `{}`";
      self.cleanup.bucket, self.cleanup.seeded_obj_cnt, self.cleanup.listed_obj_cnt,
      self.cleanup.deleted_obj_cnt, self.cleanup.remaining_obj_cnt,
      self.cleanup.bucket_deleted, self.cleanup.clean
    );
    let _ = writeln!(out);
    let bench = self.to_bench_report();
    write_check_li(&mut out, &bench.check_li);
    out
  }
}

impl GroupSummary {
  /// Builds the JSON object of one group.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    insert_fields!(
      obj,
      "size_byte" => self.key.size_byte as u64, "dist" => self.key.dist.name(),
      "mix" => self.key.mix.name(), "concurrency" => self.key.concurrency as u64,
      "phase_cold" => self.cold.to_value(), "phase_warm" => self.warm.to_value(),
      "median_throughput_byte_s" => float_value(self.median_throughput_byte_s),
      "fluctuation_pct" => float_value(self.fluctuation_pct),
      "cold_vs_warm_ratio" => float_value(self.cold_vs_warm_ratio),
      "bottleneck" => self.bottleneck.name(), "warm_round_cnt" => self.warm_round_cnt as u64,
    );
    let mut throughput_li = Array::new();
    for value in &self.warm_throughput_li {
      throughput_li.push(float_value(*value));
    }
    obj.insert("warm_throughput_li", throughput_li);
    obj.into_value()
  }
}

impl RoundSample {
  /// Builds the JSON object of one round.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    insert_fields!(
      obj,
      "phase" => self.phase.name(), "round_idx" => self.round_idx as u64,
      "op_cnt" => self.op_cnt, "err_cnt" => self.err_cnt,
      "socket_error_cnt" => self.socket_error_cnt, "byte_cnt" => self.byte_cnt,
      "elapsed_s" => float_value(self.elapsed_s),
      "throughput_byte_s" => opt_float_value((self.op_cnt > 0).then_some(self.throughput_byte_s)),
      "p50_us" => float_value(self.p50_us), "p95_us" => float_value(self.p95_us),
      "p99_us" => float_value(self.p99_us),
      "first_byte_p50_us" => float_value(self.first_byte_p50_us),
      "first_byte_p99_us" => float_value(self.first_byte_p99_us),
      "cpu_util" => float_value(self.saturation.cpu_util),
      "saturation_error_cnt" => self.saturation.socket_error_cnt,
      "valid" => self.saturation.valid, "bottleneck" => self.bottleneck.name(),
      "net_byte" => self.resource.net_byte(), "disk_byte" => self.resource.disk_byte(),
      "rss_byte" => float_value(self.resource.rss_byte as f64),
      "heap_peak_byte" => self.resource.heap_peak_byte as u64,
    );
    obj.into_value()
  }
}

impl MemoryModelAblation {
  /// Builds the JSON object of the ablation.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    insert_fields!(
      obj,
      "client_cnt" => self.client_cnt as u64, "obj_byte" => self.obj_byte as u64,
      "window_byte" => self.window_byte as u64,
      "buffered_peak_byte" => self.buffered_peak_byte as u64,
      "streamed_peak_byte" => self.streamed_peak_byte as u64,
      "buffered_time_ns" => self.buffered_time_ns, "streamed_time_ns" => self.streamed_time_ns,
      "buffered_status" => u64::from(self.buffered_status),
      "streamed_status" => u64::from(self.streamed_status),
      "peak_ratio" => float_value(safe_ratio(
        self.streamed_peak_byte as f64,
        self.buffered_peak_byte as f64,
      )),
    );
    obj.into_value()
  }
}

impl CancelAudit {
  /// Builds the JSON object of the audit.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    insert_fields!(
      obj,
      "executed" => self.executed, "key" => self.key.as_str(),
      "range_status" => u64::from(self.range_status),
      "range_prefix_ok" => self.range_prefix_ok,
      "range_terminal_chunk_absent" => self.range_terminal_chunk_absent,
      "range_decoded_byte" => self.range_decoded_byte,
    );
    match &self.range_content_range {
      Some(range) => {
        obj.insert("range_content_range", range.as_str());
      }
      None => {
        obj.insert("range_content_range", Value::new_null());
      }
    }
    insert_fields!(
      obj,
      "put_status" => u64::from(self.put_status), "put_absent_ok" => self.put_absent_ok,
      "reread_status" => u64::from(self.reread_status), "reread_ok" => self.reread_ok,
      "passed" => self.passed,
    );
    obj.into_value()
  }
}

impl CleanupInventory {
  /// Builds the JSON object of the inventory.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    insert_fields!(
      obj,
      "bucket" => self.bucket.as_str(),
      "seeded_obj_cnt" => self.seeded_obj_cnt as u64,
      "listed_obj_cnt" => self.listed_obj_cnt as u64,
      "deleted_obj_cnt" => self.deleted_obj_cnt as u64,
      "remaining_obj_cnt" => self.remaining_obj_cnt as u64,
      "bucket_deleted" => self.bucket_deleted, "clean" => self.clean,
    );
    obj.into_value()
  }
}

/// Formats one finite float with three decimals, or `n/a` when absent.
fn fmt_f64(value: f64) -> String {
  match value.is_finite().then_some(value) {
    Some(finite) => format!("{finite:.3}"),
    None => String::from("n/a"),
  }
}
