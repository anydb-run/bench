//! Invocation parity, HDR measurement parsing and report projection.

use std::{env, fs, path::Path};

use anydb_bench::{
  AblationSpec, BenchReport, Error,
  ycsb::{
    Measurement, Phase, Plan, RunParam, Sample, Target, WorkDir, Workload, YcsbConfig, YcsbReport,
    build_go_ycsb_arg_li,
    plan::{
      DEFAULT_ANYDB_DB, DEFAULT_ANYDB_PASSWORD, DEFAULT_ANYDB_USER, DEFAULT_GO_YCSB,
      DEFAULT_GO_YCSB_SRC, DEFAULT_TIDB_DB, DEFAULT_TIDB_USER,
    },
    render_hotspot_li, top_hotspot_li,
  },
};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

type TestResult = Result<(), Error>;

/// Smoke configuration with the full compared thread list.
fn config() -> YcsbConfig {
  let mut config = YcsbConfig::smoke();
  config.thread_li = vec![8, 16, 32];
  config
}

/// Shared run parameter matching `config()`.
fn run_param(record_cnt: u64, op_cnt: u64, warmup_s: u64) -> RunParam {
  RunParam {
    record_cnt,
    op_cnt,
    warmup_s,
  }
}

/// One measurement row with explicit aggregate values.
fn measurement_text(count: u64, ops: f64, p50: f64, p95: f64, p99: f64) -> String {
  let row = |op: &str, count: u64, ops: f64, p50: f64, p95: f64, p99: f64| {
    format!(
      r#"{{"Operation":"{op}","Takes(s)":"1.0","Count":"{count}","OPS":"{ops}","Avg(us)":"10","Min(us)":"1","Max(us)":"900","50th(us)":"{p50}","90th(us)":"20","95th(us)":"{p95}","99th(us)":"{p99}","99.9th(us)":"900","99.99th(us)":"900"}}"#
    )
  };
  format!(
    "[{},{}]",
    row("READ", count, ops, p50, p95, p99),
    row("TOTAL", count, ops, p50, p95, p99)
  )
}

/// Builds one report sample with explicit throughput and tail latency.
fn sample_with(
  target: Target,
  workload: Workload,
  thread_cnt: u32,
  count: u64,
  ops: f64,
  p99_us: f64,
) -> Sample {
  let measurement =
    Measurement::parse(&measurement_text(count, ops, 10.0, 20.0, p99_us)).expect("measurement");
  Sample::from_measurement(
    target,
    workload,
    thread_cnt,
    format!("{}-{}-{thread_cnt}t.json", target.name(), workload.name()),
    measurement,
  )
  .expect("sample")
}

/// Builds one report sample with the default throughput and tail latency.
fn sample(target: Target, workload: Workload, thread_cnt: u32, count: u64) -> Sample {
  sample_with(target, workload, thread_cnt, count, 100_000.0, 30.0)
}

#[test]
fn plan_pairs_identical_workloads_across_targets() -> TestResult {
  let plan = Plan::new(config(), Workload::LIST.to_vec())?;
  let out_dir = env::temp_dir().join("ycsb-plan-test");
  let inv_li = plan.invocation_li(&out_dir);
  let workload_cnt = Workload::LIST.len();
  let thread_cnt = plan.config().thread_li.len();
  assert_eq!(
    inv_li.len(),
    workload_cnt * Target::LIST.len() + workload_cnt * thread_cnt * Target::LIST.len()
  );

  let group = Target::LIST.len() + thread_cnt * Target::LIST.len();
  for (idx, workload) in Workload::LIST.iter().enumerate() {
    let anydb = &inv_li[idx * group];
    let tidb = &inv_li[idx * group + 1];
    assert_eq!(anydb.phase, Phase::Load);
    assert_eq!(anydb.target, Target::AnyDb);
    assert_eq!(tidb.phase, Phase::Load);
    assert_eq!(tidb.target, Target::TiDb);
    assert_eq!(anydb.workload, *workload);
    assert_eq!(anydb.workload_fingerprint(), tidb.workload_fingerprint());
    // The load phase must create the schema before any measured run.
    assert!(anydb.workload_fingerprint().contains("dropdata=true"));
  }

  let mut pair_cnt = 0;
  for idx in 0..inv_li.len() {
    let anydb = &inv_li[idx];
    if anydb.phase != Phase::Run || anydb.target != Target::AnyDb {
      continue;
    }
    let tidb = &inv_li[idx + 1];
    assert_eq!(tidb.phase, Phase::Run);
    assert_eq!(tidb.target, Target::TiDb);
    assert_eq!(anydb.workload, tidb.workload);
    assert_eq!(anydb.thread_cnt, tidb.thread_cnt);
    assert_eq!(anydb.workload_fingerprint(), tidb.workload_fingerprint());
    assert!(
      anydb
        .workload_fingerprint()
        .contains(&format!("threadcount={}", anydb.thread_cnt))
    );
    assert!(
      anydb
        .workload_fingerprint()
        .contains(&format!("operationcount={}", plan.config().op_cnt))
    );
    assert!(
      anydb
        .workload_fingerprint()
        .contains(&format!("warmuptime={}", plan.config().warmup_s))
    );
    assert!(anydb.command_line(Path::new("go-ycsb")).contains(" pg "));
    assert!(tidb.command_line(Path::new("go-ycsb")).contains(" mysql "));
    assert_ne!(anydb.file_name(), tidb.file_name());
    for inv in [anydb, tidb] {
      let output = format!(
        "measurement.output_file={}",
        out_dir.join(inv.file_name()).display()
      );
      assert!(
        inv.arg_li.contains(&output),
        "measurement path must match the runner file name"
      );
    }
    pair_cnt += 1;
  }
  assert_eq!(pair_cnt, workload_cnt * thread_cnt);
  plan.verify_pair_parity(&out_dir)?;

  let smoke = YcsbConfig::smoke();
  assert_eq!(smoke.db(Target::AnyDb), DEFAULT_ANYDB_DB);
  assert_eq!(smoke.user(Target::AnyDb), DEFAULT_ANYDB_USER);
  assert_eq!(smoke.password(Target::AnyDb), DEFAULT_ANYDB_PASSWORD);
  assert_eq!(smoke.db(Target::TiDb), DEFAULT_TIDB_DB);
  assert_eq!(smoke.user(Target::TiDb), DEFAULT_TIDB_USER);
  assert_eq!(smoke.password(Target::TiDb), "");
  assert_eq!(smoke.go_ycsb, Path::new(DEFAULT_GO_YCSB));
  assert!(smoke.op_cnt >= 10_000 * smoke.warmup_s);

  let build_arg_li =
    build_go_ycsb_arg_li(Path::new(DEFAULT_GO_YCSB_SRC), Path::new(DEFAULT_GO_YCSB));
  assert_eq!(
    build_arg_li,
    vec![
      "build",
      "-C",
      DEFAULT_GO_YCSB_SRC,
      "-o",
      DEFAULT_GO_YCSB,
      "./cmd/go-ycsb",
    ]
  );
  Ok(())
}

#[test]
fn plan_pairs_mariadb_with_tidb_over_mysql() -> TestResult {
  let mut config = config();
  config.primary = Target::AnyDbMariaDb;
  let plan = Plan::new(config, Workload::LIST.to_vec())?;
  let out_dir = env::temp_dir().join("ycsb-mariadb-plan-test");
  plan.verify_pair_parity(&out_dir)?;
  let inv_li = plan.invocation_li(&out_dir);
  let (pair_li, rem) = inv_li.as_chunks::<2>();
  assert!(rem.is_empty());
  for [anydb, tidb] in pair_li {
    assert_eq!(anydb.target, Target::AnyDbMariaDb);
    assert_eq!(tidb.target, Target::TiDb);
    assert_eq!(anydb.workload_fingerprint(), tidb.workload_fingerprint());
    let cmd = anydb.command_line(Path::new("go-ycsb"));
    assert!(cmd.contains("mysql.port=3306"));
    assert!(!cmd.contains("pg.port"));
  }
  Ok(())
}

#[test]
fn plan_rejects_invalid_thread_list() {
  for thread_li in [vec![4_u32], vec![64], vec![32, 8], vec![8, 8], Vec::new()] {
    let mut config = YcsbConfig::smoke();
    config.thread_li = thread_li;
    assert!(
      matches!(
        Plan::new(config, Workload::LIST.to_vec()),
        Err(Error::Input(_))
      ),
      "thread list must be rejected"
    );
  }
  let mut config = YcsbConfig::smoke();
  config.thread_li = vec![8];
  config.op_cnt = 4;
  assert!(
    matches!(
      Plan::new(config, Workload::LIST.to_vec()),
      Err(Error::Input(_))
    ),
    "fewer operations than workers must be rejected"
  );
}

#[test]
fn measurement_parses_hdr_percentiles_and_errors() -> TestResult {
  let text = measurement_text(20_000, 123_456.0, 11.0, 22.0, 33.0);
  let measurement = Measurement::parse(&text)?;
  let total = measurement.required_total()?;
  assert_eq!(total.count, 20_000);
  assert!((total.ops - 123_456.0).abs() <= f64::EPSILON);
  assert!((total.p50_us - 11.0).abs() <= f64::EPSILON);
  assert!((total.p95_us - 22.0).abs() <= f64::EPSILON);
  assert!((total.p99_us - 33.0).abs() <= f64::EPSILON);
  assert_eq!(measurement.error_li().count(), 0);

  let with_error = text.replace(r#""Operation":"READ","#, r#""Operation":"READ_ERROR","#);
  let measurement = Measurement::parse(&with_error)?;
  assert_eq!(measurement.error_li().count(), 1);

  assert!(matches!(
    Measurement::parse(""),
    Err(Error::Input(msg)) if msg.contains("empty go-ycsb measurement")
  ));
  assert!(matches!(
    Measurement::parse("{}"),
    Err(Error::Input(msg)) if msg.contains("not a json array")
  ));
  assert!(matches!(
    Measurement::parse("[]"),
    Err(Error::Input(msg)) if msg.contains("has no row")
  ));
  assert!(matches!(
    Measurement::parse(r#"[{"Operation":"READ"}]"#),
    Err(Error::Input(msg)) if msg.contains("lacks")
  ));
  Ok(())
}

#[test]
fn report_projects_paired_comparison_to_json_and_markdown() -> TestResult {
  let mut report = YcsbReport::new(10_000, 20_000, 1);
  let param = run_param(10_000, 20_000, 1);
  // Warm-up exclusions and RMW calls cause TOTAL.Count to differ from op_cnt.
  let anydb = sample_with(Target::AnyDb, Workload::A, 8, 15_400, 120.0, 30.0).with_run_param(param);
  let tidb = sample_with(Target::TiDb, Workload::A, 8, 16_200, 100.0, 20.0).with_run_param(param);
  report.push_pair(anydb, tidb)?;
  assert_eq!(report.pair_cnt(), 1);
  assert!(report.passed());
  let row = &report.row_li[0];
  assert!((row.ops_ratio - 1.2).abs() <= 1e-9);
  assert!((row.p99_ratio - 1.5).abs() <= 1e-9);

  let json: Value = from_str(&report.to_json()?).expect("report json");
  assert_eq!(json["row_li"].as_array().map(|array| array.len()), Some(1));
  assert_eq!(json["row_li"][0]["workload"].as_str(), Some("A"));
  assert_eq!(json["row_li"][0]["thread_cnt"].as_u64(), Some(8));
  assert_eq!(json["row_li"][0]["anydb"]["ops"].as_f64(), Some(120.0));
  assert_eq!(
    json["row_li"][0]["anydb"]["op_li"]
      .as_array()
      .map(|array| array.len()),
    Some(2)
  );
  assert_eq!(json["check_li"][0]["passed"].as_bool(), Some(true));

  let markdown = report.to_markdown();
  assert!(markdown.contains("# go-ycsb v1.0.3 anydbd vs tidb-server"));
  assert!(markdown.contains("## Throughput"));
  assert!(markdown.contains("## Tail latency (microseconds)"));
  assert!(markdown.contains("## Latency ratios"));
  assert!(markdown.contains("| A | 8 |"));
  assert!(markdown.contains("| measured_operation_count | PASS |"));
  assert!(markdown.contains("| no_operation_error | PASS |"));
  assert!(markdown.contains("| identical_workload_config | PASS |"));
  Ok(())
}

#[test]
fn report_fails_on_zero_measured_count() -> TestResult {
  let mut report = YcsbReport::new(10_000, 20_000, 1);
  report.push_pair(
    sample(Target::AnyDb, Workload::C, 16, 0),
    sample(Target::TiDb, Workload::C, 16, 18_000),
  )?;
  assert!(!report.passed());
  let check = report
    .check_li
    .iter()
    .find(|check| check.name == "measured_operation_count")
    .expect("count check");
  assert!(!check.passed);
  assert!(check.detail.contains("anydbd 0"));
  Ok(())
}

#[test]
fn report_fails_on_operation_error() -> TestResult {
  let mut report = YcsbReport::new(10_000, 20_000, 1);
  let err_json = measurement_text(18_000, 100_000.0, 10.0, 20.0, 30.0)
    .replace(r#""Operation":"READ","#, r#""Operation":"READ_ERROR","#);
  let err_measurement = Measurement::parse(&err_json)?;
  let anydb = Sample::from_measurement(
    Target::AnyDb,
    Workload::B,
    8,
    String::from("anydbd-B-8t.json"),
    err_measurement,
  )?;
  report.push_pair(anydb, sample(Target::TiDb, Workload::B, 8, 18_000))?;
  assert!(!report.passed());
  let check = report
    .check_li
    .iter()
    .find(|check| check.name == "no_operation_error")
    .expect("error check");
  assert!(!check.passed);
  assert!(check.detail.contains("1 error rows"));
  Ok(())
}

#[test]
fn report_fails_on_workload_config_mismatch() -> TestResult {
  let mut report = YcsbReport::new(10_000, 20_000, 1);
  let anydb =
    sample(Target::AnyDb, Workload::F, 8, 25_000).with_run_param(run_param(10_000, 20_000, 1));
  let tidb =
    sample(Target::TiDb, Workload::F, 8, 25_000).with_run_param(run_param(10_000, 10_000, 1));
  report.push_pair(anydb, tidb)?;
  assert!(!report.passed());
  let check = report
    .check_li
    .iter()
    .find(|check| check.name == "identical_workload_config")
    .expect("config check");
  assert!(!check.passed);
  Ok(())
}

#[test]
fn work_dir_removes_artifacts_unless_kept() -> TestResult {
  let base = env::temp_dir();
  let mut removed = WorkDir::create(&base, "anydb-ycsb-test")?;
  let removed_path = removed.path().to_path_buf();
  fs::write(removed.file("measurement.json"), b"[]").expect("write artifact");
  assert!(removed_path.exists());
  assert!(
    matches!(
      WorkDir::at(removed_path.clone()),
      Err(Error::Input(msg)) if msg.contains("work dir")
    ),
    "an existing directory must not be adopted"
  );
  removed.finish()?;
  assert!(!removed_path.exists());

  let mut kept = WorkDir::create(&base, "anydb-ycsb-test-keep")?;
  let kept_path = kept.path().to_path_buf();
  kept.keep();
  drop(kept);
  assert!(kept_path.exists());
  fs::remove_dir_all(&kept_path).expect("remove kept dir");
  Ok(())
}

#[test]
fn folded_profile_ranks_named_self_time_hotspots() {
  let folded = "\
     5.00%  anydbd  anydbd     [.] alpha
     3.00%  anydbd  anydbd     [.] beta
2.00% alpha;beta;main
     6.00%  anydbd  libc.so.6  [.] 0x00000000000a4fbe
     1.00%  anydbd  anydbd     [.] [unknown]
";
  let hotspot_li = top_hotspot_li(folded, 20);
  assert_eq!(hotspot_li.len(), 2);
  assert_eq!(hotspot_li[0].symbol, "alpha");
  assert!((hotspot_li[0].overhead_pct - 5.0).abs() < f64::EPSILON);
  assert_eq!(hotspot_li[1].symbol, "beta");
  let text = render_hotspot_li(&hotspot_li);
  assert!(text.starts_with(" 1   5.00%  alpha"), "{text}");
}

#[test]
fn ablation_explicit_baseline_and_safe_ratio() {
  let mut report = BenchReport::new("ablation", "smoke", false);
  report.push_ablation_baseline(AblationSpec {
    dimension: "oltp",
    variant: "base",
    metric: "ops",
    value: 100.0,
    unit: "ops/s",
    baseline: 100.0,
    note: "baseline",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: "oltp",
    variant: "same_value_variant",
    metric: "ops",
    value: 100.0,
    unit: "ops/s",
    baseline: 100.0,
    note: "tied variant must not be flagged baseline",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: "oltp",
    variant: "zero_baseline",
    metric: "ops",
    value: 50.0,
    unit: "ops/s",
    baseline: 0.0,
    note: "zero denominator yields zero ratio",
  });

  assert_eq!(report.ablation_li.len(), 3);
  assert!(report.ablation_li[0].baseline);
  assert!((report.ablation_li[0].ratio - 1.0).abs() <= f64::EPSILON);
  assert!(!report.ablation_li[1].baseline);
  assert!((report.ablation_li[1].ratio - 1.0).abs() <= f64::EPSILON);
  assert!(!report.ablation_li[2].baseline);
  assert_eq!(report.ablation_li[2].ratio, 0.0);
}

#[test]
fn pair_report_uses_safe_ratio_on_zero_denominator() -> TestResult {
  let mut report = YcsbReport::new(100, 100, 0);
  let anydb = sample_with(Target::AnyDb, Workload::A, 8, 100, 120_000.0, 45.0)
    .with_run_param(run_param(100, 100, 0));
  let tidb =
    sample_with(Target::TiDb, Workload::A, 8, 100, 0.0, 0.0).with_run_param(run_param(100, 100, 0));
  report.push_pair(anydb, tidb)?;
  let row = &report.row_li[0];
  assert_eq!(row.ops_ratio, 0.0);
  assert_eq!(row.p99_ratio, 0.0);
  Ok(())
}
