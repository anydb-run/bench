//! JSON serialization helpers for [`super::S3BenchReport`] and its sections.

use sonic_rs::{Array, Object, Value};

use super::{
  CancelAudit, CleanupInventory, GroupSummary, MemoryModelAblation, RoundSample, S3BenchReport,
};
use crate::{
  report::{check_value_li, float_value, opt_float_value, safe_ratio},
  s3::tier_amp::insert_tier_json,
};

/// Inserts `key => value` pairs into one JSON object.
macro_rules! insert_fields {
  ($obj:expr, $($key:literal => $value:expr),+ $(,)?) => {
    $( $obj.insert($key, $value); )+
  };
}

impl S3BenchReport {
  /// Builds the JSON value of this report.
  pub(super) fn to_value(&self) -> Value {
    let mut obj = Object::new();
    if let Some(target) = self.target.as_deref() {
      obj.insert("target", target);
      if !matches!(target, "anydb" | "anydbd") {
        obj.insert("competitor_only", true);
      }
    }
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
      group_li.push(group.to_value(self.target.as_deref()));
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
}

impl GroupSummary {
  /// Builds the JSON object of one group.
  fn to_value(&self, target: Option<&str>) -> Value {
    let mut obj = Object::new();
    if let Some(t) = target {
      obj.insert("target", t);
    }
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
    match &self.cleanup_err {
      Some(err) => {
        obj.insert("cleanup_err", err.as_str());
      }
      None => {
        obj.insert("cleanup_err", Value::new_null());
      }
    }
    obj.into_value()
  }
}
