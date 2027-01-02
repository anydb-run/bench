//! Unit tests for R2 S3 bounded presets (`--quick`/`--tiered`) and target metadata.

use anydb_bench::s3::{
  AccessDist, INLINE_THRESHOLD_BYTE, PACK_THRESHOLD_BYTE, S3BenchConfig, S3BenchReport,
  WorkloadMix,
  config::{FULL_OBJ_CNT, QUICK_OBJ_CNT, TIERED_OBJ_CNT},
};

#[test]
fn s3_quick_and_tiered_presets_cover_all_tiers_within_bounded_footprint() {
  let quick = S3BenchConfig::quick();
  assert_eq!(quick.mode, "quick");
  assert_eq!(quick.obj_cnt, QUICK_OBJ_CNT);
  assert!(quick.cancel);
  assert!(quick.cleanup);
  assert!(quick.validate().is_ok());
  assert!(quick.estimated_total_bytes() < 256 * 1024 * 1024);

  let tiered = S3BenchConfig::tiered();
  assert_eq!(tiered.mode, "tiered");
  assert_eq!(tiered.obj_cnt, TIERED_OBJ_CNT);
  assert!(tiered.cancel);
  assert!(tiered.cleanup);
  assert!(tiered.validate().is_ok());
  assert!(tiered.estimated_total_bytes() < 512 * 1024 * 1024);
  assert!(tiered.estimated_total_bytes() < S3BenchConfig::full().estimated_total_bytes() / 20);
  assert_eq!(tiered.dist_li, vec![AccessDist::Uniform]);
  assert_eq!(
    tiered.mix_li,
    vec![
      WorkloadMix::ReadOnly,
      WorkloadMix::ReadWrite50,
      WorkloadMix::WriteOnly,
    ]
  );

  for cfg in [&quick, &tiered] {
    assert!(cfg.size_li.iter().any(|&s| s <= INLINE_THRESHOLD_BYTE));
    assert!(
      cfg
        .size_li
        .iter()
        .any(|&s| s > INLINE_THRESHOLD_BYTE && s <= PACK_THRESHOLD_BYTE)
    );
    assert!(cfg.size_li.iter().any(|&s| s > PACK_THRESHOLD_BYTE));
  }

  let full = S3BenchConfig::full();
  assert_eq!(full.obj_cnt, FULL_OBJ_CNT);
}

#[test]
fn s3_report_target_metadata_serializes_competitor_only_for_rustfs11() {
  let cfg = S3BenchConfig::quick();
  let mut rep = S3BenchReport::new(&cfg, "rustfs-bucket", 60);
  rep.ryow_passed = true;
  rep.ryow_checked_cnt = 10;
  assert!(rep.target.is_none());
  let plain_json = rep.to_json().expect("serialize plain s3 report");
  assert!(!plain_json.contains("\"competitor_only\""));

  rep.target = Some(String::from("rustfs11"));
  let comp_json = rep.to_json().expect("serialize rustfs11 s3 report");
  assert!(comp_json.contains("\"target\": \"rustfs11\""));
  assert!(comp_json.contains("\"competitor_only\": true"));
}
