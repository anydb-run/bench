//! Unit tests for geometric-mean benchmark summaries across YCSB, ClickBench, and TPC-H.

use anydb_bench::{
  clickbench::{Checksum, ClickBenchConfig, ClickBenchReport, ClickBenchSample, ResultDiag},
  hist::LatSummary,
  report::geomean_positive,
  target::Target,
  tpch::{TpchMeasurement, TpchOp, TpchParam, TpchReport, TpchRun},
  ycsb::{Measurement, RunParam, Sample, Workload, YcsbReport},
};
use sonic_rs::{JsonValueTrait, Value, from_str};

fn assert_close(actual: f64, expected: f64) {
  assert!(
    (actual - expected).abs() < 1e-9,
    "expected {expected}, got {actual}"
  );
}

fn ycsb_sample(
  target: Target,
  workload: Workload,
  thread_cnt: u32,
  ops: f64,
  p50_us: f64,
  p99_us: f64,
) -> Sample {
  let text = format!(
    r#"[{{"Operation":"TOTAL","Takes(s)":"1.0","Count":"1000","OPS":"{ops}","Min(us)":"1","Avg(us)":"{p50_us}","Max(us)":"{p99_us}","50th(us)":"{p50_us}","90th(us)":"{p99_us}","95th(us)":"{p99_us}","99th(us)":"{p99_us}","99.9th(us)":"{p99_us}","99.99th(us)":"{p99_us}"}}]"#
  );
  let measurement = Measurement::parse(&text).expect("parse ycsb measurement");
  Sample::from_measurement(
    target,
    workload,
    thread_cnt,
    String::from("test.json"),
    measurement,
  )
  .expect("build sample")
  .with_run_param(RunParam {
    record_cnt: 1000,
    op_cnt: 1000,
    warmup_s: 1,
  })
}

fn cb_sample(
  target: Target,
  query_index: u8,
  cold_us: f64,
  warm_p50_us: f64,
  warm_p99_us: f64,
) -> ClickBenchSample {
  let mut checksum = Checksum::default();
  checksum.push_row(&[Some(b"ok".to_vec())]);
  ClickBenchSample {
    target,
    query_index,
    highlight: false,
    cold_us,
    warm: LatSummary {
      count: 3,
      mean_us: warm_p50_us,
      p50_us: warm_p50_us,
      p95_us: warm_p99_us,
      p99_us: warm_p99_us,
      max_us: warm_p99_us,
    },
    row_cnt: 1,
    checksum,
    result: ResultDiag::default(),
  }
}

#[test]
fn geomean_positive_cancels_reciprocal_pairs_and_skips_non_positive() {
  let mean = geomean_positive([2.0, 0.5, 0.0, -3.0, f64::NAN, f64::INFINITY]).expect("mean");
  assert_close(mean, 1.0);
  assert!(geomean_positive([]).is_none());
  assert!(geomean_positive([0.0, -1.0, f64::NAN]).is_none());
}

#[test]
fn ycsb_summary_computes_reciprocal_neutral_geomean() {
  let mut report = YcsbReport::new(1000, 1000, 1);
  report
    .push_pair(
      ycsb_sample(Target::AnyDb, Workload::A, 8, 200.0, 50.0, 100.0),
      ycsb_sample(Target::TiDb, Workload::A, 8, 100.0, 100.0, 200.0),
    )
    .expect("pair A");
  report
    .push_pair(
      ycsb_sample(Target::AnyDb, Workload::B, 8, 50.0, 200.0, 400.0),
      ycsb_sample(Target::TiDb, Workload::B, 8, 100.0, 100.0, 200.0),
    )
    .expect("pair B");

  let summary = report.summary();
  assert_eq!(summary.pair_cnt, 2);
  assert_eq!(summary.ops_win_cnt, 1);
  assert_close(summary.ops_ratio_geomean.expect("ops ratio"), 1.0);
  assert_close(summary.p50_ratio_geomean.expect("p50 ratio"), 1.0);
  assert_close(summary.p99_ratio_geomean.expect("p99 ratio"), 1.0);

  let json: Value = from_str(&report.to_json().expect("json")).expect("parse json");
  assert_close(
    json["summary"]["score_vs_tidb"].as_f64().expect("score"),
    1.0,
  );
  let md = report.to_markdown();
  assert!(md.contains("## Summary (Geometric Mean)"));
  assert!(!md.contains("**"));
}

#[test]
fn clickbench_summary_computes_reciprocal_neutral_geomean() {
  let mut cfg = ClickBenchConfig::smoke();
  cfg.query_li = vec![1, 2];
  let mut report = ClickBenchReport::new(&cfg);
  report
    .push_pair(
      cb_sample(Target::AnyDb, 1, 50.0, 10.0, 20.0),
      cb_sample(Target::TiDb, 1, 100.0, 20.0, 40.0),
    )
    .expect("pair 1");
  report
    .push_pair(
      cb_sample(Target::AnyDb, 2, 200.0, 40.0, 80.0),
      cb_sample(Target::TiDb, 2, 100.0, 20.0, 40.0),
    )
    .expect("pair 2");

  let summary = report.summary();
  assert_eq!(summary.query_cnt, 2);
  assert_eq!(summary.warm_p50_win_cnt, 1);
  assert_close(summary.warm_p50_speedup_geomean.expect("speedup"), 1.0);
  assert_close(summary.cold_speedup_geomean.expect("cold speedup"), 1.0);
  assert_close(summary.warm_p99_ratio_geomean.expect("p99 ratio"), 1.0);

  let json: Value = from_str(&report.to_json().expect("json")).expect("parse json");
  assert_close(
    json["summary"]["score_vs_tidb"].as_f64().expect("score"),
    1.0,
  );
  let md = report.to_markdown();
  assert!(md.contains("## Summary (Geometric Mean)"));
  assert!(!md.contains("**"));
}

#[test]
fn tpch_summary_computes_reciprocal_neutral_geomean() {
  let mut report = TpchReport::new(TpchParam {
    scale_factor: 1,
    warm_repeat_cnt: 3,
    cold_count: 2,
    warm_count: 6,
  })
  .with_query_li(vec![1, 5]);

  let mut anydb_cold = TpchMeasurement::default();
  anydb_cold
    .insert_op(TpchOp {
      query_index: 1,
      avg_s: 0.5,
    })
    .expect("op");
  anydb_cold
    .insert_op(TpchOp {
      query_index: 5,
      avg_s: 2.0,
    })
    .expect("op");
  let mut anydb_warm = TpchMeasurement::default();
  anydb_warm
    .insert_op(TpchOp {
      query_index: 1,
      avg_s: 0.5,
    })
    .expect("op");
  anydb_warm
    .insert_op(TpchOp {
      query_index: 5,
      avg_s: 2.0,
    })
    .expect("op");

  let mut tidb_cold = TpchMeasurement::default();
  tidb_cold
    .insert_op(TpchOp {
      query_index: 1,
      avg_s: 1.0,
    })
    .expect("op");
  tidb_cold
    .insert_op(TpchOp {
      query_index: 5,
      avg_s: 1.0,
    })
    .expect("op");
  let mut tidb_warm = TpchMeasurement::default();
  tidb_warm
    .insert_op(TpchOp {
      query_index: 1,
      avg_s: 1.0,
    })
    .expect("op");
  tidb_warm
    .insert_op(TpchOp {
      query_index: 5,
      avg_s: 1.0,
    })
    .expect("op");

  report
    .push_pair(
      TpchRun {
        target: Target::AnyDb,
        cold: &anydb_cold,
        warm: &anydb_warm,
      },
      TpchRun {
        target: Target::TiDb,
        cold: &tidb_cold,
        warm: &tidb_warm,
      },
    )
    .expect("pair");

  let summary = report.summary();
  assert_eq!(summary.query_cnt, 2);
  assert_eq!(summary.warm_win_cnt, 1);
  assert_close(summary.warm_speedup_geomean.expect("speedup"), 1.0);
  assert_close(summary.cold_ratio_geomean.expect("cold ratio"), 1.0);
  assert_close(
    summary
      .multi_way_warm_ratio_geomean
      .expect("multi-way ratio"),
    2.0,
  );

  let json: Value = from_str(&report.to_json().expect("json")).expect("parse json");
  assert_close(
    json["summary"]["score_vs_tidb"].as_f64().expect("score"),
    1.0,
  );
  let md = report.to_markdown();
  assert!(md.contains("## Summary (Geometric Mean)"));
  assert!(!md.contains("**"));
}
