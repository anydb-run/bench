//! Deterministic coverage of the one-million-object S3 ladder.
//!
//! The tests pin the ladder constants, the `small-1m` preset, the fail-closed
//! object payload budget and the paginated listing that must never truncate a
//! large listing silently.

use std::cell::Cell;

use anydb_bench::s3::{
  AccessDist, DEFAULT_STREAM_WINDOW_BYTE, ListOutcome, OpRecord, S3BenchConfig, S3BenchReport,
  WorkloadMix,
  config::{
    DEFAULT_S3_MAX_BYTE, FULL_OBJ_CNT, FULL_SIZE_LI, S3_LADDER_STEPS, SMALL_1M_OBJ_CNT,
    SMALL_1M_SIZE_LI, parse_s3_max_bytes_raw, preflight_object_budget_with_max,
  },
  run::collect_listed_pages,
  telemetry::rss_byte_per_obj,
};
use hio::RuntimeBuilder;

const _: () = {
  assert!(FULL_OBJ_CNT == 10_000);
  assert!(SMALL_1M_OBJ_CNT == 1_000_000);
  assert!(S3_LADDER_STEPS.len() == 3);
  assert!(S3_LADDER_STEPS[0] == 1);
  assert!(S3_LADDER_STEPS[1] == FULL_OBJ_CNT);
  assert!(S3_LADDER_STEPS[2] == SMALL_1M_OBJ_CNT);
  assert!(SMALL_1M_SIZE_LI.len() == 2);
  assert!(SMALL_1M_SIZE_LI[0] == 64 && SMALL_1M_SIZE_LI[1] == 4_096);
};

/// Ladder constants and the `small-1m` preset stay consistent.
#[test]
fn p06_s3_ladder_constants_and_small_1m_preset() {
  let small = S3BenchConfig::small_1m();
  assert_eq!(small.mode, "small-1m");
  assert_eq!(small.obj_cnt, SMALL_1M_OBJ_CNT);
  assert_eq!(small.size_li, SMALL_1M_SIZE_LI);
  assert_eq!(small.concurrency_li, vec![1, 8, 32]);
  assert_eq!(
    small.dist_li,
    vec![AccessDist::Uniform, AccessDist::Hotspot90]
  );
  assert_eq!(
    small.mix_li,
    vec![
      WorkloadMix::ReadOnly,
      WorkloadMix::ReadWrite50,
      WorkloadMix::WriteOnly
    ]
  );
  assert_eq!(small.round_cnt, 3);
  assert_eq!(small.round_secs, 60);
  assert_eq!(small.stream_window_bytes, DEFAULT_STREAM_WINDOW_BYTE);
  assert!(small.cancel);
  assert!(small.cleanup);
  assert!(small.validate().is_ok());
  assert_eq!(small.estimated_total_bytes(), 2_080_000_000);

  let odd = S3BenchConfig {
    obj_cnt: 3,
    ..S3BenchConfig::small_1m()
  };
  assert_eq!(odd.estimated_total_bytes(), 4_224);
  assert_eq!(
    S3BenchConfig::small_1m().estimated_total_bytes(),
    2_080_000_000
  );
}

/// The payload budget parser and preflight fail closed on over-budget presets.
#[test]
fn p06_s3_budget_preflight_is_fail_closed() {
  assert_eq!(
    parse_s3_max_bytes_raw(None).expect("unset"),
    DEFAULT_S3_MAX_BYTE
  );
  assert_eq!(
    parse_s3_max_bytes_raw(Some("")).expect("empty"),
    DEFAULT_S3_MAX_BYTE
  );
  assert_eq!(
    parse_s3_max_bytes_raw(Some("   ")).expect("blank"),
    DEFAULT_S3_MAX_BYTE
  );
  assert_eq!(
    parse_s3_max_bytes_raw(Some(" 4096 ")).expect("value"),
    4_096
  );
  assert!(parse_s3_max_bytes_raw(Some("abc")).is_err());
  assert!(parse_s3_max_bytes_raw(Some("-1")).is_err());
  assert!(parse_s3_max_bytes_raw(Some("0")).is_err());

  let huge = S3BenchConfig {
    obj_cnt: 1_000_000,
    size_li: FULL_SIZE_LI.to_vec(),
    ..S3BenchConfig::full()
  };
  assert!(huge.estimated_total_bytes() > u128::from(DEFAULT_S3_MAX_BYTE));
  assert!(preflight_object_budget_with_max(&huge, DEFAULT_S3_MAX_BYTE).is_err());

  let small = S3BenchConfig::small_1m();
  assert_eq!(
    preflight_object_budget_with_max(&small, DEFAULT_S3_MAX_BYTE).expect("small budget"),
    2_080_000_000
  );
  assert!(preflight_object_budget_with_max(&small, 2_079_999_999).is_err());
  assert!(preflight_object_budget_with_max(&small, 2_080_000_000).is_ok());
  assert_eq!(
    preflight_object_budget_with_max(&S3BenchConfig::full(), DEFAULT_S3_MAX_BYTE)
      .expect("full budget"),
    S3BenchConfig::full().estimated_total_bytes() as u64
  );
}

/// Seeding RSS deltas convert to bytes per object and reach the report.
#[test]
fn p06_s3_seed_rss_metrics_reach_report() {
  assert_eq!(rss_byte_per_obj(None, 10), None);
  assert_eq!(rss_byte_per_obj(Some(4_096), 0), None);
  assert_eq!(rss_byte_per_obj(Some(4_096), 4), Some(1_024.0));
  assert_eq!(rss_byte_per_obj(Some(-64), 8), Some(-8.0));

  let config = S3BenchConfig::small_1m();
  let mut report = S3BenchReport::new(&config, "p06-rss-bucket", 2);
  report.seed_rss_delta_byte = Some(4_096);
  report.rss_byte_per_obj = Some(2_048.0);
  let bench = report.to_bench_report();
  assert!(bench.row_li.iter().any(|row| {
    row.metric == "seed_rss_delta_byte" && row.value == 4_096.0 && row.unit == "byte"
  }));
  assert!(bench.row_li.iter().any(|row| {
    row.metric == "rss_byte_per_obj" && row.value == 2_048.0 && row.unit == "byte/obj"
  }));
  let json = report.to_json().expect("json");
  assert!(json.contains("\"seed_rss_delta_byte\": 4096"));
  assert!(json.contains("\"rss_byte_per_obj\": 2048"));
  let markdown = report.to_markdown();
  assert!(markdown.contains("seed_rss_delta_byte: `4096`"));
  assert!(markdown.contains("rss_byte_per_obj: `2048.000`"));
}

/// Builds one listing page outcome.
fn list_page(key_li: Vec<String>, truncated: bool, next_token: Option<String>) -> ListOutcome {
  ListOutcome {
    record: OpRecord {
      req_id: 1,
      op: "list_objects_v2",
      first_byte_ns: 1,
      last_byte_ns: 2,
      bytes: 0,
      cancelled: false,
      digest_ok: true,
      status: 200,
    },
    key_li,
    truncated,
    next_token,
  }
}

/// Pagination covers more than 4096 pages and fails closed on bad tokens.
#[test]
fn p06_collect_listed_pages_never_truncates_silently() {
  let rt = RuntimeBuilder::new().build().expect("runtime");
  let ok = rt.block_on(Box::pin(async {
    let page_idx = Cell::new(0_u64);
    let listed = collect_listed_pages(4_100, move |token| {
      let idx = page_idx.get();
      page_idx.set(idx + 1);
      assert_eq!(token.is_some(), idx > 0);
      let truncated = idx + 1 < 4_100;
      let next_token = truncated.then(|| format!("tok-{idx}"));
      let key = format!("k{idx}");
      async move {
        if truncated {
          Ok(list_page(vec![key], true, next_token))
        } else {
          Ok(list_page(vec![key], false, None))
        }
      }
    })
    .await
    .expect("all pages");
    assert_eq!(listed.key_li.len(), 4_100);
    assert_eq!(listed.status, 200);
    assert_eq!(listed.key_li.first().map(String::as_str), Some("k0"));
    assert_eq!(listed.key_li.last().map(String::as_str), Some("k4099"));

    let duplicate = collect_listed_pages(1, |_token| async {
      Ok(list_page(
        vec![String::from("a")],
        true,
        Some(String::from("same")),
      ))
    })
    .await;
    assert!(duplicate.is_err());

    let missing = collect_listed_pages(1, |_token| async {
      Ok(list_page(vec![String::from("a")], true, None))
    })
    .await;
    assert!(missing.is_err());

    let page_cnt = Cell::new(0_u64);
    let exceeded = collect_listed_pages(1, move |_token| {
      let idx = page_cnt.get();
      page_cnt.set(idx + 1);
      async move {
        Ok(list_page(
          vec![String::from("a")],
          true,
          Some(format!("t{idx}")),
        ))
      }
    })
    .await;
    assert!(exceeded.is_err());
    true
  }));
  assert!(ok);
}
