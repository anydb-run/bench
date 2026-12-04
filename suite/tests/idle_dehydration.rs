//! High-scale idle dehydration memory and cold-to-hot wake-up SLA.

use std::time::Duration;

use anydb_bench::{BenchReport, Scale, idle};

#[test]
fn idle_dehydration_holds_twenty_thousand_connections() {
  let mut report = BenchReport::new("idle dehydration test", "idle-scale", false);
  let mut scale = Scale::smoke();
  scale.idle_conn_cnt = 20_000;
  let out = idle::run(&mut report, scale).expect("idle run");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert!(out.page_cnt > 0);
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
fn idle_1m_scale_targets_one_million_connections() {
  assert_eq!(Scale::idle_1m().idle_conn_cnt, 1_000_000);
  assert_eq!(Scale::idle_1m().oltp_op_cnt, Scale::smoke().oltp_op_cnt);
}
