//! Every Issue 33 dimension runs against the deterministic mock stack.

use std::error::Error;

use anydb_bench::{
  BenchReport, Scale, batch, billing, cdc, datatype, gzip, htap, isolation, oltp, org,
};
use hio::MockRuntime;

type TestResult = Result<(), Box<dyn Error>>;

fn report() -> BenchReport {
  BenchReport::new("dimension test", "smoke", false)
}

#[test]
fn oltp_shape_is_measured() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn oltp_single_op_boundary_succeeds() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
  })
}

#[test]
fn pipelined_batch_stays_under_the_heap_budget() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut report = report();
    let out = batch::run(&mut report, Scale::smoke()).await?;
    assert_eq!(out.row_cnt, Scale::smoke().batch_row_cnt);
    assert!(out.pipelined_row_per_s > 0.0);
    assert!(out.buffered_row_per_s > 0.0);
    assert!(out.pipelined_peak_byte < batch::RSS_LIMIT_BYTE);
    assert!(out.buffered_peak_byte < batch::RSS_LIMIT_BYTE);
    assert!(report.passed(), "{:?}", report.check_li);
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn htap_pushdown_and_vector_ablation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
    Ok::<(), Box<dyn Error>>(())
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
}

#[test]
fn cdc_delivers_every_write_in_order() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let mut report = report();
    let out = cdc::run(&mut report, Scale::smoke()).await?;
    assert!(out.event_cnt >= Scale::smoke().cdc_write_cnt);
    assert!(out.last_commit_ts > 0);
    assert!(out.event_per_s > 0.0);
    assert!(report.passed(), "{:?}", report.check_li);
    Ok::<(), Box<dyn Error>>(())
  })
}

#[test]
fn timeout_level_and_dual_keyspace_are_isolated() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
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
}
