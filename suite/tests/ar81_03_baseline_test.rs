//! Regression tests for shared baseline JSON validation and narrowed `WarmSummary`.

use std::{
  env::temp_dir,
  fs::{create_dir_all, remove_dir_all, write},
  path::{Path, PathBuf},
  process::id,
};

use anydb_bench::{
  Error,
  clickbench::{
    Checksum, ClickBenchConfig, ClickBenchReport, ClickBenchSample, ResultDiag,
    load_tidb_baseline as load_clickbench_baseline, measure::WarmSummary,
  },
  hist::Hist,
  target::Target,
  tpch::load_tidb_baseline as load_tpch_baseline,
  ycsb::load_tidb_baseline as load_ycsb_baseline,
};

struct TempDir(PathBuf);

impl TempDir {
  fn new(prefix: &str) -> Self {
    let path = temp_dir().join(format!("{prefix}-{}", id()));
    create_dir_all(&path).expect("create temp dir");
    Self(path)
  }

  fn write_json(&self, name: &str, body: &str) -> PathBuf {
    let path = self.0.join(name);
    write(&path, body).expect("write test json");
    path
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

fn baseline_path(name: &str) -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .join("../baseline")
    .join(name)
}

#[test]
fn clickbench_warm_summary_round_trips_persisted_fields() {
  let repo_cb = load_clickbench_baseline(&baseline_path("analytic-pg-clickbench.json"))
    .expect("load repo clickbench baseline");
  let q1 = repo_cb.sample_map.get(&1).expect("q1");
  assert_eq!(q1.warm.count, 3);
  assert!(q1.warm.p50_us > 0.0);
  assert!(q1.warm.p50_us <= q1.warm.p95_us);
  assert!(q1.warm.p95_us <= q1.warm.p99_us);

  let mut hist = Hist::new().expect("hist");
  for us in [100_u64, 200, 300, 900] {
    hist.record_us(us).expect("record");
  }
  let warm = WarmSummary::from(hist.summary());

  let mut checksum = Checksum::default();
  checksum.push_row(&[Some(b"42".to_vec())]);
  let mut cfg = ClickBenchConfig::smoke();
  cfg.row_cnt = 100;
  cfg.warm_cnt = 4;
  cfg.query_li = vec![1];

  let anydb = ClickBenchSample {
    target: Target::AnyDb,
    query_index: 1,
    highlight: false,
    cold_us: 120.0,
    warm,
    row_cnt: 1,
    checksum,
    result: ResultDiag::default(),
  };
  let tidb = ClickBenchSample {
    target: Target::TiDb,
    query_index: 1,
    highlight: false,
    cold_us: 250.0,
    warm,
    row_cnt: 1,
    checksum,
    result: ResultDiag::default(),
  };

  let mut report = ClickBenchReport::new(&cfg);
  report.push_pair(anydb, tidb).expect("push pair");
  let json = report.to_json().expect("render json");

  let dir = TempDir::new("baseline-cb-roundtrip");
  let path = dir.write_json("cb.json", &json);
  let loaded = load_clickbench_baseline(&path).expect("reload clickbench baseline");
  let loaded_q1 = loaded.sample_map.get(&1).expect("loaded q1");
  assert_eq!(loaded_q1.warm.count, warm.count);
  assert!((loaded_q1.warm.p50_us - warm.p50_us).abs() < 1e-6);
  assert!((loaded_q1.warm.p95_us - warm.p95_us).abs() < 1e-6);
  assert!((loaded_q1.warm.p99_us - warm.p99_us).abs() < 1e-6);
}

#[test]
fn shared_baseline_validation_rejects_missing_overflow_and_negative_fields() {
  let dir = TempDir::new("baseline-validation");

  let cb_missing = dir.write_json("cb_missing.json", r#"{"warm_cnt":3,"row_li":[]}"#);
  assert!(matches!(
    load_clickbench_baseline(&cb_missing),
    Err(Error::Input(msg)) if msg.contains("clickbench baseline") && msg.contains("lacks row_cnt")
  ));

  let cb_overflow = dir.write_json(
    "cb_overflow.json",
    r#"{"row_cnt":10,"warm_cnt":1,"row_li":[{"tidb":{"query_index":256}}]}"#,
  );
  assert!(matches!(
    load_clickbench_baseline(&cb_overflow),
    Err(Error::Input(msg)) if msg.contains("clickbench baseline") && msg.contains("query_index")
  ));

  let checksum = Checksum::default().hex();
  let cb_negative = dir.write_json(
    "cb_negative.json",
    &format!(
      r#"{{"row_cnt":10,"warm_cnt":1,"row_li":[{{"tidb":{{"query_index":1,"cold_us":1.0,"warm_count":1,"warm_p50_us":-1.0,"warm_p95_us":1.0,"warm_p99_us":1.0,"row_cnt":0,"checksum":"{checksum}"}}}}]}}"#
    ),
  );
  assert!(matches!(
    load_clickbench_baseline(&cb_negative),
    Err(Error::Input(msg)) if msg.contains("clickbench baseline") && msg.contains("invalid warm_p50_us")
  ));

  let tpch_overflow = dir.write_json(
    "tpch_overflow.json",
    r#"{"scale_factor":4294967296,"warm_repeat_cnt":1,"row_li":[]}"#,
  );
  assert!(matches!(
    load_tpch_baseline(&tpch_overflow),
    Err(Error::Input(msg)) if msg.contains("tpch baseline") && msg.contains("scale_factor")
  ));

  let tpch_negative = dir.write_json(
    "tpch_negative.json",
    r#"{"scale_factor":1,"warm_repeat_cnt":1,"row_li":[{"query_index":1,"tidb_cold_ms":1.0,"tidb_warm_ms":-0.5}]}"#,
  );
  assert!(matches!(
    load_tpch_baseline(&tpch_negative),
    Err(Error::Input(msg)) if msg.contains("tpch baseline") && msg.contains("invalid tidb_warm_ms")
  ));

  let ycsb_missing = dir.write_json(
    "ycsb_missing.json",
    r#"{"record_cnt":10,"op_cnt":10,"warmup_s":1,"row_li":[{"tidb":{"thread_cnt":8,"op_li":[]}}]}"#,
  );
  assert!(matches!(
    load_ycsb_baseline(&ycsb_missing),
    Err(Error::Input(msg)) if msg.contains("ycsb baseline") && msg.contains("lacks workload")
  ));

  let ycsb_negative = dir.write_json(
    "ycsb_negative.json",
    r#"{"record_cnt":10,"op_cnt":10,"warmup_s":1,"row_li":[{"tidb":{"workload":"a","thread_cnt":8,"op_li":[{"op":"TOTAL","takes_s":1.0,"count":10,"ops":10.0,"avg_us":1.0,"min_us":1.0,"max_us":1.0,"p50_us":1.0,"p90_us":1.0,"p95_us":1.0,"p99_us":-5.0,"p999_us":1.0,"p9999_us":1.0}]}}]}"#,
  );
  assert!(matches!(
    load_ycsb_baseline(&ycsb_negative),
    Err(Error::Input(msg)) if msg.contains("ycsb baseline") && msg.contains("invalid p99_us")
  ));
}
