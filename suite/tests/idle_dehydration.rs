//! High-scale idle dehydration memory and cold-to-hot wake-up SLA.
//!
//! Every scenario samples process-wide RSS, so one test runs all of them in
//! sequence; concurrent libtest threads inside this binary would perturb each
//! other's snapshots.

use std::time::Duration;

use anydb_bench::{
  BenchReport, Scale,
  idle::{self, IdleOut},
};
use hio::MockRuntime;

/// Deep RSS sample from the reviewed reclaim run, in bytes.
const RSS_DEEP_BYTE: usize = 32_894_976;
/// Post-reclaim RSS sample from the reviewed reclaim run, in bytes.
const RSS_AFTER_BYTE: usize = 28_798_976;

#[test]
fn rss_reclaim_metric_reports_shrink() {
  // The deep-to-after shrink observed during reclaim must be reported in full,
  // not collapsed to the growth in the opposite direction.
  assert_eq!(
    idle::rss_reclaim_byte(RSS_DEEP_BYTE, RSS_AFTER_BYTE),
    RSS_DEEP_BYTE - RSS_AFTER_BYTE
  );
  // A process that retained memory reports no reclaim instead of a wrapped
  // positive delta.
  assert_eq!(idle::rss_reclaim_byte(RSS_AFTER_BYTE, RSS_DEEP_BYTE), 0);
  // Missing samples must stay `None` rather than folding to `Some(0)`.
  assert_eq!(idle::rss_reclaim_delta(None, Some(RSS_AFTER_BYTE)), None);
  assert_eq!(idle::rss_reclaim_delta(Some(RSS_DEEP_BYTE), None), None);
  assert_eq!(
    idle::rss_reclaim_delta(Some(RSS_AFTER_BYTE), Some(RSS_DEEP_BYTE)),
    Some(0)
  );
  assert_eq!(
    idle::rss_reclaim_delta(Some(RSS_DEEP_BYTE), Some(RSS_AFTER_BYTE)),
    Some(RSS_DEEP_BYTE - RSS_AFTER_BYTE)
  );
  assert_eq!(idle::rss_delta(None, Some(RSS_DEEP_BYTE)), None);
  assert_eq!(
    idle::rss_delta(Some(RSS_AFTER_BYTE), Some(RSS_DEEP_BYTE)),
    Some(RSS_DEEP_BYTE - RSS_AFTER_BYTE)
  );
}

#[test]
fn idle_dehydration_sequence() {
  // Sequential by design: every scenario samples process-wide RSS.
  let smoke = idle_smoke_runs_the_real_pool_inside_a_mock_runtime();
  let scale_20k = idle_dehydration_holds_twenty_thousand_connections();
  let no_reclaim = idle_smoke_without_reclaim_keeps_reclaimed_pages_zero();
  let gate_err = idle_above_real_limit_does_not_silently_run_mock();
  assert_eq!(smoke.parked_cnt, Scale::smoke().idle_conn_cnt);
  assert_eq!(scale_20k.parked_cnt, 20_000);
  assert!(scale_20k.reclaimed_page_cnt > 0);
  assert_eq!(no_reclaim.reclaimed_page_cnt, 0);
  assert!(gate_err.contains("real_pool_limit"));
  #[cfg(feature = "idle-mock")]
  {
    let scale_1m = idle_1m_scale_runs_dehydration_pipeline();
    assert_eq!(scale_1m.parked_cnt, Scale::idle_1m().idle_conn_cnt);
    assert!(scale_1m.reclaimed_page_cnt > 0);
  }
}

fn idle_above_real_limit_does_not_silently_run_mock() -> String {
  let mut report = BenchReport::new("idle limit gate", "idle-1m", false);
  let err = idle::run(&mut report, Scale::idle_1m())
    .expect_err("exceeding real_pool_limit without explicit mock must fail");
  let msg = err.to_string();
  assert!(msg.contains("real_pool_limit"), "unexpected error: {msg}");
  msg
}

fn idle_smoke_without_reclaim_keeps_reclaimed_pages_zero() -> IdleOut {
  let rt = MockRuntime::new().expect("mock runtime");
  let mut report = BenchReport::new("idle smoke no-reclaim control", "smoke", false);
  let scale = Scale::smoke();
  let out = rt
    .block_on(Box::pin(async { idle::run_no_reclaim(&mut report, scale) }))
    .expect("idle smoke no-reclaim control");
  assert!(!out.is_mock);
  assert_eq!(out.driver_mode, "real_loopback");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert_eq!(out.reclaimed_page_cnt, 0);
  out
}

fn idle_smoke_runs_the_real_pool_inside_a_mock_runtime() -> IdleOut {
  let rt = MockRuntime::new().expect("mock runtime");
  let mut report = BenchReport::new("idle smoke test", "smoke", false);
  let scale = Scale::smoke();
  let out = rt
    .block_on(Box::pin(async { idle::run(&mut report, scale) }))
    .expect("idle smoke run");
  assert!(!out.is_mock);
  assert_eq!(out.driver_mode, "real_loopback");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert_eq!(out.wake.count, scale.idle_conn_cnt as u64);
  assert!(out.page_cnt > 0);
  assert!(out.reclaimed_page_cnt > 0);
  assert!(
    out.rss_reclaim_delta_byte.is_some_and(|byte| byte > 0),
    "sampled reclamation must release deep RSS, released {:?} B (base {:?} -> hot {:?} -> deep {:?} -> wake {:?} -> after {:?}, reclaimed_pages={})",
    out.rss_reclaim_delta_byte,
    out.rss_base_byte,
    out.rss_hot_byte,
    out.rss_deep_byte,
    out.rss_wake_byte,
    out.rss_after_byte,
    out.reclaimed_page_cnt
  );
  assert!(report.passed(), "{:?}", report.check_li);
  out
}

fn idle_dehydration_holds_twenty_thousand_connections() -> IdleOut {
  let mut report = BenchReport::new("idle dehydration test", "idle-scale", false);
  let mut scale = Scale::smoke();
  scale.idle_conn_cnt = 20_000;
  let out = idle::run(&mut report, scale).expect("idle run");
  assert!(!out.is_mock);
  assert_eq!(out.driver_mode, "real_loopback");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert!(out.page_cnt > 0);
  // The slab keeps a watermark of empty pages for the next burst, so one
  // reclaim pass only releases the excess above that headroom.
  assert!(out.reclaimed_page_cnt <= out.page_cnt);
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
    out.rss_reclaim_delta_byte.is_some_and(|byte| byte > 0),
    "sampled reclamation must release deep RSS, released {:?} B (base {:?} -> hot {:?} -> deep {:?} -> wake {:?} -> after {:?}, reclaimed_pages={})",
    out.rss_reclaim_delta_byte,
    out.rss_base_byte,
    out.rss_hot_byte,
    out.rss_deep_byte,
    out.rss_wake_byte,
    out.rss_after_byte,
    out.reclaimed_page_cnt
  );
  assert!(report.passed(), "{:?}", report.check_li);
  out
}

#[cfg(feature = "idle-mock")]
fn idle_1m_scale_runs_dehydration_pipeline() -> IdleOut {
  let mut report = BenchReport::new("idle one-million dehydration test", "idle-1m", false);
  let scale = Scale::idle_1m();
  let out = idle::run_mock_explicit(&mut report, scale).expect("idle 1m mock run");
  assert!(out.is_mock);
  assert_eq!(out.driver_mode, "mock_uds");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert!(out.page_cnt > 0);
  // The slab keeps a watermark of empty pages for the next burst, so one
  // reclaim pass only releases the excess above that headroom.
  assert!(out.reclaimed_page_cnt <= out.page_cnt);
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
    out.rss_hot_delta_byte.is_some_and(|byte| byte > 0),
    "sampled Tier 1 RSS growth must be observable at one million connections, delta {:?}",
    out.rss_hot_delta_byte
  );
  assert!(
    out.rss_reclaim_delta_byte.is_some_and(|byte| byte > 0),
    "sampled reclamation must release deep RSS, released {:?} B (base {:?} -> hot {:?} -> deep {:?} -> wake {:?} -> after {:?}, reclaimed_pages={})",
    out.rss_reclaim_delta_byte,
    out.rss_base_byte,
    out.rss_hot_byte,
    out.rss_deep_byte,
    out.rss_wake_byte,
    out.rss_after_byte,
    out.reclaimed_page_cnt
  );
  assert!(report.passed(), "{:?}", report.check_li);
  out
}
