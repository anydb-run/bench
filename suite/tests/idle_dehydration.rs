//! High-scale idle dehydration memory and cold-to-hot wake-up SLA.

use std::time::Duration;

use anydb_bench::{BenchReport, Scale, idle};
use hio::MockRuntime;

#[test]
fn idle_smoke_runs_the_real_pool_inside_a_mock_runtime() {
  let rt = MockRuntime::new().expect("mock runtime");
  let mut report = BenchReport::new("idle smoke test", "smoke", false);
  let scale = Scale::smoke();
  let out = rt
    .block_on(async { idle::run(&mut report, scale) })
    .expect("idle smoke run");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert_eq!(out.wake.count, scale.idle_conn_cnt as u64);
  assert!(out.page_cnt > 0);
  assert!(out.reclaimed_page_cnt > 0);
  assert!(report.passed(), "{:?}", report.check_li);
}

#[test]
fn idle_dehydration_holds_twenty_thousand_connections() {
  let mut report = BenchReport::new("idle dehydration test", "idle-scale", false);
  let mut scale = Scale::smoke();
  scale.idle_conn_cnt = 20_000;
  let out = idle::run(&mut report, scale).expect("idle run");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert!(out.page_cnt > 0);
  assert_eq!(out.page_cnt, out.reclaimed_page_cnt);
  assert!(out.slot_meta_byte <= idle::SLOT_META_LIMIT_BYTE);
  assert!(out.meta_byte_per_conn <= idle::SLOT_META_LIMIT_BYTE as f64);
  assert_eq!(out.wake.count, scale.idle_conn_cnt as u64);
  assert!(
    out.wake.p99_us <= idle::WAKE_P99_LIMIT_US,
    "wake p99 {} us exceeds {} us",
    out.wake.p99_us,
    idle::WAKE_P99_LIMIT_US
  );
  assert!(out.reclaimed_page_cnt > 0);
  assert!(out.reclaim > Duration::ZERO);
  assert!(report.passed(), "{:?}", report.check_li);
}

#[test]
fn idle_1m_scale_runs_dehydration_pipeline() {
  let mut report = BenchReport::new("idle one-million dehydration test", "idle-1m", false);
  let scale = Scale::idle_1m();
  let out = idle::run(&mut report, scale).expect("idle 1m run");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert!(out.page_cnt > 0);
  assert_eq!(out.page_cnt, out.reclaimed_page_cnt);
  assert!(out.slot_meta_byte <= idle::SLOT_META_LIMIT_BYTE);
  assert!(out.meta_byte_per_conn <= idle::SLOT_META_LIMIT_BYTE as f64);
  assert_eq!(out.wake.count, scale.idle_conn_cnt as u64);
  assert!(
    out.wake.p99_us <= idle::WAKE_P99_LIMIT_US,
    "wake p99 {} us exceeds {} us",
    out.wake.p99_us,
    idle::WAKE_P99_LIMIT_US
  );
  assert!(out.reclaimed_page_cnt > 0);
  assert!(out.reclaim > Duration::ZERO);
  assert!(
    out.rss_hot_delta_byte > 0,
    "sampled Tier 1 RSS growth must be observable at one million connections"
  );
  assert!(report.passed(), "{:?}", report.check_li);
}
