//! Every Issue 33 dimension runs against the deterministic mock stack.

use std::{error::Error, panic, thread};

use anydb_bench::{
  BenchReport, Scale, batch, billing, cdc, datatype, gzip, htap, idle, isolation, oltp, org,
};
use hio::MockRuntime;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

type TestResult = Result<(), Box<dyn Error>>;

fn report() -> BenchReport {
  BenchReport::new("dimension test", "smoke", false)
}

fn run_with_stack<F>(f: F) -> TestResult
where
  F: FnOnce() -> Result<(), String> + Send + 'static,
{
  let handle = thread::Builder::new()
    .name(String::from("bench_dimension"))
    .stack_size(8 * 1024 * 1024)
    .spawn(f)?;
  match handle.join() {
    Ok(res) => Ok(res.map_err(Into::into)?),
    Err(payload) => panic::resume_unwind(payload),
  }
}

fn assert_ablation_baselines(
  report: &BenchReport,
  expected_baselines: &[(&str, &str)],
  expected_variants: &[(&str, &str)],
) -> TestResult {
  assert_eq!(
    report.ablation_li.len(),
    expected_baselines.len() + expected_variants.len(),
    "unexpected ablation row count in {:?}",
    report.ablation_li
  );
  for &(variant, metric) in expected_baselines {
    let row = report
      .ablation_li
      .iter()
      .find(|row| row.variant == variant && row.metric == metric)
      .unwrap_or_else(|| panic!("missing baseline row ({variant}, {metric})"));
    assert!(
      row.baseline,
      "baseline row ({variant}, {metric}) must mark baseline == true"
    );
  }
  for &(variant, metric) in expected_variants {
    let row = report
      .ablation_li
      .iter()
      .find(|row| row.variant == variant && row.metric == metric)
      .unwrap_or_else(|| panic!("missing variant row ({variant}, {metric})"));
    assert!(
      !row.baseline,
      "variant row ({variant}, {metric}) must mark baseline == false"
    );
  }

  let json = report.to_json()?;
  let parsed: Value = from_str(&json)?;
  let json_rows = parsed["ablation_li"]
    .as_array()
    .expect("ablation_li JSON array");
  assert_eq!(json_rows.len(), report.ablation_li.len());
  for (row, json_row) in report.ablation_li.iter().zip(json_rows.iter()) {
    assert_eq!(
      json_row["variant"].as_str(),
      Some(row.variant),
      "JSON variant mismatch"
    );
    assert_eq!(
      json_row["metric"].as_str(),
      Some(row.metric),
      "JSON metric mismatch"
    );
    assert_eq!(
      json_row["baseline"].as_bool(),
      Some(row.baseline),
      "JSON baseline flag mismatch for ({}, {})",
      row.variant,
      row.metric
    );
  }
  Ok(())
}

#[test]
fn oltp_shape_is_measured() -> TestResult {
  run_with_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut report = report();
      let out = oltp::run(&mut report, Scale::smoke()).await?;
      let sample_cnt = Scale::smoke().oltp_op_cnt as u64;
      assert_eq!(out.point_get.count, sample_cnt);
      assert_eq!(out.one_pc.count, sample_cnt);
      assert_eq!(out.multi_key.count, sample_cnt);
      assert_eq!(out.force_lock.count, sample_cnt);
      assert!(out.point_get_tps > 0.0);
      assert!(out.one_pc_tps > 0.0);
      assert!(out.multi_key_tps > 0.0);
      assert!(out.force_lock_tps > 0.0);
      assert!(out.batch_unary_key_per_s > 0.0);
      assert!(out.batch_coalesced_key_per_s > 0.0);
      assert!(out.batch_unary.count > 0);
      assert!(out.batch_coalesced.count > 0);
      for metric in [
        "multi_key_p50",
        "multi_key_p95",
        "multi_key_p99",
        "multi_key_tps",
      ] {
        assert!(
          report.row_li.iter().any(|row| row.metric == metric),
          "missing {metric}"
        );
      }
      let multi_key_p50 = report
        .row_li
        .iter()
        .find(|row| row.metric == "multi_key_p50")
        .expect("multi_key_p50 row");
      assert_eq!(multi_key_p50.note, "single-store multi-key commit");
      assert!(
        !report
          .row_li
          .iter()
          .any(|row| row.metric.contains("two_pc") || row.note.contains("multi-shard"))
      );
      assert!(
        report
          .check_li
          .iter()
          .any(|check| check.name == "oltp_single_store_fences" && check.passed)
      );
      assert!(report.passed(), "{:?}", report.check_li);
      assert_ablation_baselines(
        &report,
        &[("unary", "key_per_s")],
        &[("coalesced", "key_per_s")],
      )?;
      Ok::<(), Box<dyn Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn oltp_single_op_boundary_succeeds() -> TestResult {
  run_with_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut report = report();
      let mut scale = Scale::smoke();
      scale.oltp_op_cnt = 1;
      scale.oltp_key_cnt = 1;
      let out = oltp::run(&mut report, scale).await?;
      assert_eq!(out.point_get.count, 1);
      assert_eq!(out.one_pc.count, 1);
      assert_eq!(out.multi_key.count, 1);
      assert_eq!(out.force_lock.count, 1);
      assert!(report.passed(), "{:?}", report.check_li);
      Ok::<(), Box<dyn Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn pipelined_batch_stays_under_the_heap_budget() -> TestResult {
  run_with_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut report = report();
      let out = batch::run(&mut report, Scale::smoke()).await?;
      assert_eq!(out.row_cnt, Scale::smoke().batch_row_cnt);
      assert!(out.pipelined_row_per_s > 0.0);
      assert!(out.buffered_row_per_s > 0.0);
      assert!(out.pipelined_peak_byte < batch::RSS_LIMIT_BYTE);
      assert!(out.buffered_peak_byte < batch::RSS_LIMIT_BYTE);
      assert!(report.passed(), "{:?}", report.check_li);
      assert_ablation_baselines(
        &report,
        &[("pipelined", "row_per_s")],
        &[("buffered_2pc", "row_per_s")],
      )?;
      Ok::<(), Box<dyn Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn htap_pushdown_and_vector_ablation() -> TestResult {
  run_with_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut report = report();
      let out = htap::run(&mut report, Scale::smoke()).await?;
      assert_eq!(out.analytic_row_cnt, Scale::smoke().htap_row_cnt);
      assert!(out.agg_on.count > 0);
      assert!(out.agg_off.count > 0);
      assert!(out.vector_on.count > 0);
      assert!(!out.vector_nearest.is_empty());
      assert!(out.pulled_row_cnt >= Scale::smoke().htap_row_cnt);
      assert!(out.cache_hit);
      assert!(out.agg_on.p50_us <= out.agg_on.p99_us);
      assert!(report.passed(), "{:?}", report.check_li);
      assert_ablation_baselines(
        &report,
        &[
          ("pushdown_on", "agg_p50_us"),
          ("vector_pushdown_on", "p50_us"),
        ],
        &[
          ("pushdown_off", "agg_p50_us"),
          ("vector_pushdown_off", "p50_us"),
        ],
      )?;
      Ok::<(), Box<dyn Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn org_directory_scales_with_a_bounded_cache() {
  let mut report = report();
  let scale = Scale::smoke();
  let out = org::run(&mut report, scale).expect("org run");
  assert_eq!(out.org_cnt, scale.org_cnt);
  assert!(out.database_cnt >= scale.org_cnt);
  assert!(out.lookup.count >= scale.lookup_cnt as u64);
  assert!(out.lookup_slope < 8.0);
  assert!(out.cache_len <= scale.cache_cap);
  assert!(out.cache_slot_cnt <= scale.cache_cap);
  assert!(report.passed(), "{:?}", report.check_li);
  assert_ablation_baselines(
    &report,
    &[("full_directory", "lookup_p99_us")],
    &[("bounded_cache", "lookup_p99_us")],
  )
  .expect("org ablation baselines");
}

#[test]
fn cdc_delivers_every_write_in_order() -> TestResult {
  run_with_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut report = report();
      let out = cdc::run(&mut report, Scale::smoke()).await?;
      assert!(out.event_cnt >= Scale::smoke().cdc_write_cnt);
      assert!(out.last_commit_ts > 0);
      assert!(out.event_per_s > 0.0);
      assert!(report.passed(), "{:?}", report.check_li);
      Ok::<(), Box<dyn Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn timeout_level_and_dual_keyspace_are_isolated() -> TestResult {
  run_with_stack(|| {
    let rt = MockRuntime::new().map_err(|err| err.to_string())?;
    rt.block_on(Box::pin(async {
      let mut report = report();
      let out = isolation::run(&mut report, Scale::smoke()).await?;
      assert_eq!(out.max_deviation_ms, 0);
      assert_ne!(out.keyspace_pair.0, out.keyspace_pair.1);
      assert_eq!(out.key_a_cnt, Scale::smoke().oltp_key_cnt);
      assert_eq!(out.key_b_cnt, Scale::smoke().oltp_key_cnt);
      assert_eq!(out.timeout_sqlstate_cnt, 5);
      assert_eq!(out.ceiling_reject_cnt, 2);
      assert_eq!(out.destroy_ok_cnt, 1);
      assert_eq!(out.destroy_reject_cnt, 1);
      assert_eq!(out.gc_safe_point_pair, (100, 50));
      assert!(out.resolve.count > 0);
      assert!(report.passed(), "{:?}", report.check_li);
      Ok::<(), Box<dyn Error>>(())
    }))
    .map_err(|err| err.to_string())
  })
}

#[test]
fn billing_view_and_role_clamp_are_read_only() {
  let mut report = report();
  let out = billing::run(&mut report, Scale::smoke()).expect("billing run");
  assert_eq!(out.clamp_pass_cnt, out.clamp_check_cnt);
  assert_eq!(out.billing_view_cnt, 5);
  assert!(out.role_col_cnt > 0);
  assert!(out.billing_col_cnt > 0);
  assert!(report.passed(), "{:?}", report.check_li);
  assert_ablation_baselines(
    &report,
    &[("database_scoped", "role_projection_p50_us")],
    &[("billing_projection", "p50_us")],
  )
  .expect("billing ablation baselines");
}

#[test]
fn compression_skips_small_frame_and_shrinks_large_one() {
  let mut report = report();
  let out = gzip::run(&mut report, Scale::smoke()).expect("gzip run");
  assert!(out.small_skipped);
  assert_eq!(out.small_wire_byte, out.small_byte);
  assert!(out.large_wire_byte < out.large_byte);
  assert!(out.large_ratio < 1.0);
  assert!(report.passed(), "{:?}", report.check_li);
  assert_ablation_baselines(
    &report,
    &[("none", "copr_wire_byte")],
    &[("gzip_level_2", "copr_wire_byte")],
  )
  .expect("gzip ablation baselines");
}

#[test]
fn datatype_codecs_and_ablations_pass_all_checks() {
  let mut report = report();
  let out = datatype::run(&mut report, Scale::smoke()).expect("datatype run");
  assert_eq!(out.covered_type_cnt, 21);
  assert_eq!(out.small_num_peak_byte, 0);
  assert_eq!(out.jsonb_lookup_peak_byte, 0);
  assert_eq!(out.array_subscript_peak_byte, 0);
  assert!(report.passed(), "{:?}", report.check_li);
  assert_ablation_baselines(
    &report,
    &[
      ("numeric_bigdecimal_baseline", "arith_and_wire_ns"),
      ("jsonb_raw_text_parse", "key_path_lookup_ns"),
      ("array_vec_owned_datum", "int4_64_wire_decode_ns"),
    ],
    &[
      ("numeric_small_inline", "arith_and_wire_ns"),
      ("jsonb_indexed_binary", "key_path_lookup_ns"),
      ("array_flat_packed", "int4_64_wire_decode_ns"),
      ("array_flat_packed", "memory_footprint_byte"),
      ("row_v2_partial_2col", "decode_ns"),
      ("gin_expr_residual_elided_simple", "ns/candidate"),
      ("gin_expr_residual_elided_auto", "ns/candidate"),
    ],
  )
  .expect("datatype ablation baselines");
}

#[test]
fn idle_metering_ablation_marks_baseline() -> TestResult {
  let mut report = report();
  let out = idle::run_no_reclaim(&mut report, Scale::smoke())?;
  assert!(out.parked_cnt > 0);
  assert_ablation_baselines(
    &report,
    &[("metering_off", "elapsed_ns")],
    &[("metering_on", "elapsed_ns")],
  )
}
