//! Idle-memory and metering budget measured in an isolated test binary.
//!
//! The reclaim assertion samples process-wide resident memory, so it must not
//! share a process with other dimensions that allocate concurrently. Keeping
//! this test alone in its own target gives libtest and nextest one measurement
//! process per run.

use std::time::Duration;

use anydb_bench::{BenchReport, Scale, idle};

#[test]
fn idle_slot_and_metering_stay_within_budget() {
  let mut report = BenchReport::new("idle rss test", "smoke", false);
  let scale = Scale::smoke();
  let out = idle::run(&mut report, scale).expect("idle run");
  assert_eq!(out.parked_cnt, scale.idle_conn_cnt);
  assert!(out.page_cnt > 0);
  assert!(out.slot_meta_byte <= idle::SLOT_META_LIMIT_BYTE);
  assert!(out.deep_page_byte > 0);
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
  if cfg!(any(target_os = "linux", target_os = "macos")) {
    let base = out.rss_base_byte.expect("baseline RSS sample");
    let hot = out.rss_hot_byte.expect("hot RSS sample");
    let deep = out.rss_deep_byte.expect("deep RSS sample");
    let after = out.rss_after_byte.expect("post-reclaim RSS sample");
    let reclaim_delta = out.rss_reclaim_delta_byte.expect("RSS reclaim delta");
    assert!(base > 0 && hot > 0 && deep > 0 && after > 0);
    assert!(reclaim_delta <= deep);
  }
  assert!(
    out.meter_overhead < idle::METER_LIMIT,
    "metering overhead median {} (on {:?}, off {:?}), mean {} (on {:?}, off {:?})",
    out.meter_overhead,
    out.meter_on,
    out.meter_off,
    out.meter_stat.mean_overhead,
    out.meter_stat.on_mean,
    out.meter_stat.off_mean
  );
  assert!(report.passed(), "{:?}", report.check_li);
}
