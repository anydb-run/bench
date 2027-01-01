//! Invocation parity, transcript parsing and report projection for the
//! `go-tpc` TPC-C and sysbench comparison harness.

use std::path::Path;

use anydb_bench::{
  Error,
  sysbench::{
    DEFAULT_SYSBENCH_LUA_DIR, Phase as SysPhase, SysConfig, SysParam, SysPlan, SysReport,
    SysSample, SysStat, SysWorkload, failure_line_li as sys_failure_line_li,
  },
  target::Target,
  tpcc::{
    DEFAULT_GO_TPC, DEFAULT_GO_TPC_SRC, OP_NEW_ORDER, OP_PAYMENT, Phase as TpccPhase, TpccCheck,
    TpccConfig, TpccMeasurement, TpccParam, TpccPlan, TpccReport, TpccSample, build_go_tpc_arg_li,
    check::failure_line_li,
  },
};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

type TestResult = Result<(), Error>;

/// TPC-C configuration with both scales and two thread counts.
fn tpcc_config() -> TpccConfig {
  let mut config = TpccConfig::smoke();
  config.warehouse_li = vec![1, 10];
  config.thread_li = vec![1, 2];
  config.load_thread_cnt = 2;
  config
}

/// Sysbench configuration with two thread counts.
fn sys_config() -> SysConfig {
  let mut config = SysConfig::smoke();
  config.thread_li = vec![1, 2];
  config
}

/// One TPC-C operation row.
fn tpcc_op_row(op: &str, count: u64, tpm: f64, p50: f64, p99: f64) -> String {
  format!(
    r#"{{"Prefix":"[Summary] ","Operation":"{op}","Takes(s)":"5.0","Count":"{count}","TPM":"{tpm}","Sum(ms)":"100.0","Avg(ms)":"2.0","50th(ms)":"{p50}","90th(ms)":"4.0","95th(ms)":"5.0","99th(ms)":"{p99}","99.9th(ms)":"20.0","Max(ms)":"30.0"}}"#
  )
}

/// Complete TPC-C transcript with a summary array and the tpmC object.
fn tpcc_text(new_order_cnt: u64, payment_cnt: u64, tpm_c: f64, p50: f64, p99: f64) -> String {
  format!(
    "[{}]\n[{},{},{}]\n[{{\"tpmC\":\"{tpm_c}\",\"tpmTotal\":\"{}\",\"efficiency\":\"7.8%\"}}]\nFinished\n",
    tpcc_op_row("DELIVERY", 1, 1.0, 99.0, 99.0),
    tpcc_op_row(OP_NEW_ORDER, new_order_cnt, 120.0, p50, p99),
    tpcc_op_row(OP_PAYMENT, payment_cnt, 80.0, p50, p99),
    tpcc_op_row("DELIVERY", 10, 20.0, p50, p99),
    tpm_c + 80.0
  )
}

/// Sizing of one synthetic TPC-C sample.
#[derive(Clone, Copy)]
struct TpccSpec {
  /// Warehouse count of the sample.
  warehouse_cnt: u32,
  /// Thread count of the sample.
  thread_cnt: u32,
  /// New-order transaction count.
  new_order_cnt: u64,
  /// tpmC of the sample.
  tpm_c: f64,
  /// Median transaction latency.
  p50: f64,
  /// 99th percentile transaction latency.
  p99: f64,
}

/// One-warehouse, one-thread sample with the default tail latency.
fn base_spec(new_order_cnt: u64) -> TpccSpec {
  TpccSpec {
    warehouse_cnt: 1,
    thread_cnt: 1,
    new_order_cnt,
    tpm_c: new_order_cnt as f64,
    p50: 1.0,
    p99: 1.0,
  }
}

/// One TPC-C sample with the shared run parameters.
fn tpcc_sample(target: Target, spec: TpccSpec) -> TpccSample {
  let text = tpcc_text(
    spec.new_order_cnt,
    spec.new_order_cnt,
    spec.tpm_c,
    spec.p50,
    spec.p99,
  );
  let measurement = TpccMeasurement::parse(&text).expect("measurement");
  TpccSample::new(
    target,
    spec.warehouse_cnt,
    spec.thread_cnt,
    format!(
      "{}-{}w-{}t.txt",
      target.name(),
      spec.warehouse_cnt,
      spec.thread_cnt
    ),
    measurement,
  )
  .with_param(TpccParam {
    warehouse_cnt: spec.warehouse_cnt,
    thread_cnt: spec.thread_cnt,
    warmup_s: 1,
    run_s: 5,
  })
}

/// Complete sysbench transcript with a cumulative latency histogram.
fn sysbench_text(event_cnt: u64, txn_per_s: f64, p99: f64) -> String {
  format!(
    "\
General statistics:
    total time:                          5.0012s
    total number of events:              {event_cnt}

Latency (ms):
         min: 0.50
         avg: 2.00
         max: 8.00
        99th percentile: {p99}
         sum: 2000.00

Latency histogram (values are in milliseconds)
       value  ------------- distribution ------------- count
       0.500 |****                                      10
       1.000 |********                                  30
       4.000 |************                              50
       8.000 |**************************************** 100

SQL statistics:
    queries performed:
        read:                            7000
        write:                           1000
        other:                           0
        total:                           8000
    transactions:                        {event_cnt}   ({txn_per_s} per sec.)
    queries:                             8000   (1599.62 per sec.)
    ignored errors:                      0      (0.00 per sec.)
    reconnects:                          0      (0.00 per sec.)
"
  )
}

/// One sysbench sample with the shared run parameters.
fn sys_sample(
  target: Target,
  workload: SysWorkload,
  thread_cnt: u32,
  event_cnt: u64,
  txn_per_s: f64,
  p99: f64,
) -> SysSample {
  let stat = SysStat::parse(&sysbench_text(event_cnt, txn_per_s, p99)).expect("stat");
  SysSample::new(
    target,
    workload,
    thread_cnt,
    format!("{}-{}-{thread_cnt}t.txt", target.name(), workload.name()),
    stat,
  )
  .with_param(SysParam {
    table_cnt: 1,
    table_size: 10_000,
    warmup_s: 1,
    run_s: 5,
  })
}

#[test]
fn tpcc_plan_parity_holds_across_targets() -> TestResult {
  let plan = TpccPlan::new(tpcc_config())?;
  let inv_li = plan.invocation_li();
  let per_warehouse = 2 + 2 + plan.config().thread_li.len() * 4 + 2;
  assert_eq!(
    inv_li.len(),
    plan.config().warehouse_li.len() * per_warehouse
  );

  let (pair_li, rem) = inv_li.as_chunks::<2>();
  assert!(rem.is_empty());
  for [anydb, tidb] in pair_li {
    assert_eq!(anydb.target, Target::AnyDb);
    assert_eq!(tidb.target, Target::TiDb);
    assert_eq!(anydb.phase, tidb.phase);
    assert_eq!(anydb.warehouse_cnt, tidb.warehouse_cnt);
    assert_eq!(anydb.thread_cnt, tidb.thread_cnt);
    assert_eq!(anydb.workload_fingerprint(), tidb.workload_fingerprint());
    assert_ne!(anydb.file_name(), tidb.file_name());
    assert!(anydb.command_line(Path::new("go-tpc")).contains(" tpcc "));
    assert!(
      anydb
        .command_line(Path::new("go-tpc"))
        .contains(" postgres ")
    );
    assert!(tidb.command_line(Path::new("go-tpc")).contains(" mysql "));
    let fingerprint = anydb.workload_fingerprint();
    assert!(fingerprint.contains(&format!("--warehouses={}", anydb.warehouse_cnt)));
    assert!(fingerprint.contains(&format!("-T={}", anydb.thread_cnt)));
    if anydb.phase == TpccPhase::Run {
      assert!(fingerprint.contains("--time=5s"));
    }
    if anydb.phase == TpccPhase::WarmUp {
      assert!(fingerprint.contains("--time=1s"));
    }
    if anydb.phase == TpccPhase::Check {
      assert!(!fingerprint.contains("--check-all"));
    }
  }
  plan.verify_pair_parity()?;

  let smoke = TpccConfig::smoke();
  assert_eq!(smoke.go_tpc, Path::new(DEFAULT_GO_TPC));
  assert_eq!(smoke.warehouse_li, vec![1]);
  assert_eq!(smoke.thread_li, vec![1]);
  assert!(smoke.run_s > 0 && smoke.warmup_s > 0);
  assert_eq!(
    build_go_tpc_arg_li(Path::new(DEFAULT_GO_TPC_SRC), Path::new(DEFAULT_GO_TPC)),
    vec![
      "build",
      "-C",
      DEFAULT_GO_TPC_SRC,
      "-o",
      DEFAULT_GO_TPC,
      "./cmd/go-tpc",
    ]
  );
  Ok(())
}

#[test]
fn tpcc_plan_rejects_invalid_scale() {
  for warehouse_li in [vec![0_u32], vec![10, 1], vec![1, 1], Vec::new()] {
    let mut config = TpccConfig::smoke();
    config.warehouse_li = warehouse_li;
    assert!(
      matches!(TpccPlan::new(config), Err(Error::Input(_))),
      "warehouse list must be rejected"
    );
  }
  for thread_li in [vec![0_u32], vec![2, 1], vec![1, 1], Vec::new()] {
    let mut config = TpccConfig::smoke();
    config.thread_li = thread_li;
    assert!(
      matches!(TpccPlan::new(config), Err(Error::Input(_))),
      "thread list must be rejected"
    );
  }
  let mut config = TpccConfig::smoke();
  config.warmup_s = 0;
  assert!(matches!(TpccPlan::new(config), Err(Error::Input(_))));
  let mut config = TpccConfig::smoke();
  config.run_s = 0;
  assert!(matches!(TpccPlan::new(config), Err(Error::Input(_))));
}

#[test]
fn tpcc_measurement_parses_transaction_histogram_and_tpmc() -> TestResult {
  let text = tpcc_text(20_000, 19_000, 123.4, 3.5, 42.0);
  let measurement = TpccMeasurement::parse(&text)?;
  let new_order = measurement.required_op(OP_NEW_ORDER)?;
  assert_eq!(new_order.count, 20_000);
  assert!((new_order.tpm - 120.0).abs() <= f64::EPSILON);
  assert!((new_order.p50_ms - 3.5).abs() <= f64::EPSILON);
  assert!((new_order.p99_ms - 42.0).abs() <= f64::EPSILON);
  assert_eq!(measurement.error_li().count(), 0);
  let tpmc = measurement.tpmc.expect("tpmc");
  assert!((tpmc.tpm_c - 123.4).abs() <= 1e-9);
  assert!((tpmc.efficiency_pct - 7.8).abs() <= 1e-9);

  let with_error = text.replace(r#""Operation":"PAYMENT""#, r#""Operation":"PAYMENT_ERR""#);
  let measurement = TpccMeasurement::parse(&with_error)?;
  assert_eq!(measurement.error_li().count(), 1);

  assert!(matches!(
    TpccMeasurement::parse("Finished\n"),
    Err(Error::Input(msg)) if msg.contains("no operation row")
  ));
  assert!(matches!(
    TpccMeasurement::parse("[]\n"),
    Err(Error::Input(msg)) if msg.contains("no operation row")
  ));
  assert!(matches!(
    TpccMeasurement::parse(r#"[{"Operation":"NEW_ORDER"}]"#),
    Err(Error::Input(msg)) if msg.contains("lacks")
  ));
  Ok(())
}

#[test]
fn tpcc_check_requires_every_condition_and_no_failure() {
  let mut passing = String::new();
  for warehouse in 1..=2 {
    for condition in [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 12] {
      passing.push_str(&format!(
        "begin to check warehouse {warehouse} at condition 3.3.2.{condition}\n"
      ));
    }
  }
  passing.push_str("Finished\n");
  let check = TpccCheck::parse(&passing, "", 2);
  assert!(check.passed());
  assert_eq!(check.begin_cnt, 22);
  assert_eq!(check.expected_begin_cnt(), 22);
  assert!(check.detail().contains("22/22"));

  let missing = passing.replacen("begin to check warehouse 2 at condition 3.3.2.1\n", "", 1);
  let missing_check = TpccCheck::parse(&missing, "", 2);
  assert_eq!(missing_check.begin_cnt, 21);
  assert!(!missing_check.passed());

  let failed = format!("{passing}check warehouse 1 at condition 3.3.2.4 failed boom\n");
  let check = TpccCheck::parse(&failed, "", 2);
  assert!(!check.passed());
  assert_eq!(check.failure_li.len(), 1);
  assert_eq!(failure_line_li(&failed).len(), 1);
  assert!(
    TpccCheck::parse(&passing, "panic: boom\n", 2)
      .failure_li
      .len()
      == 1
  );
}

#[test]
fn tpcc_report_projects_paired_comparison_to_json_and_markdown() -> TestResult {
  let mut report = TpccReport::new(vec![1, 10], 1, 5);
  report.push_pair(
    tpcc_sample(
      Target::AnyDb,
      TpccSpec {
        warehouse_cnt: 1,
        thread_cnt: 1,
        new_order_cnt: 20_000,
        tpm_c: 120.0,
        p50: 2.0,
        p99: 30.0,
      },
    ),
    tpcc_sample(
      Target::TiDb,
      TpccSpec {
        warehouse_cnt: 1,
        thread_cnt: 1,
        new_order_cnt: 21_000,
        tpm_c: 100.0,
        p50: 1.0,
        p99: 20.0,
      },
    ),
  )?;
  assert_eq!(report.pair_cnt(), 1);
  assert!(report.passed());
  let row = &report.row_li[0];
  assert!((row.tpmc_ratio - 1.2).abs() <= 1e-9);
  assert!((row.new_order_p50_ratio - 2.0).abs() <= 1e-9);
  assert!((row.new_order_p95_ratio - 1.0).abs() <= 1e-9);
  assert!((row.new_order_p99_ratio - 1.5).abs() <= 1e-9);
  assert!((row.payment_p50_ratio - 2.0).abs() <= 1e-9);
  assert!((row.payment_p95_ratio - 1.0).abs() <= 1e-9);

  let json: Value = from_str(&report.to_json()?)?;
  assert_eq!(json["row_li"].as_array().map(|array| array.len()), Some(1));
  assert_eq!(json["row_li"][0]["warehouse_cnt"].as_u64(), Some(1));
  assert_eq!(json["row_li"][0]["thread_cnt"].as_u64(), Some(1));
  assert_eq!(
    json["row_li"][0]["anydb"]["target"].as_str(),
    Some("anydbd")
  );
  assert_eq!(
    json["row_li"][0]["anydb"]["op_li"]
      .as_array()
      .map(|array| array.len()),
    Some(3)
  );
  assert_eq!(
    json["row_li"][0]["anydb"]["tpmc"]["tpm_c"].as_f64(),
    Some(120.0)
  );
  assert_eq!(json["check_li"][0]["passed"].as_bool(), Some(true));

  let markdown = report.to_markdown();
  assert!(markdown.contains("# go-tpc v1.0.12 TPC-C anydbd vs tidb-server"));
  assert!(markdown.contains("## Throughput (tpmC)"));
  assert!(markdown.contains("## Transaction latency (milliseconds)"));
  assert!(markdown.contains("anydbd p95"));
  assert!(markdown.contains("NEW_ORDER p95"));
  assert!(markdown.contains("## Latency ratios"));
  assert!(markdown.contains("| 1 | 1 | NEW_ORDER |"));
  assert!(markdown.contains("| 1 | 1 | PAYMENT |"));
  assert!(markdown.contains("| measured_operation_count | PASS |"));
  assert!(markdown.contains("| no_operation_error | PASS |"));
  assert!(markdown.contains("| identical_workload_config | PASS |"));
  assert!(markdown.contains("| tpmc_available | PASS |"));
  Ok(())
}

#[test]
fn tpcc_report_fails_on_zero_count_error_and_config_mismatch() -> TestResult {
  let mut report = TpccReport::new(vec![1], 1, 5);
  report.push_pair(
    tpcc_sample(
      Target::AnyDb,
      TpccSpec {
        warehouse_cnt: 1,
        thread_cnt: 1,
        new_order_cnt: 0,
        tpm_c: 0.0,
        p50: 1.0,
        p99: 1.0,
      },
    ),
    tpcc_sample(
      Target::TiDb,
      TpccSpec {
        warehouse_cnt: 1,
        thread_cnt: 1,
        new_order_cnt: 10,
        tpm_c: 10.0,
        p50: 1.0,
        p99: 1.0,
      },
    ),
  )?;
  assert!(!report.passed());

  let mut report = TpccReport::new(vec![1], 1, 5);
  let err_text = tpcc_text(10, 10, 10.0, 1.0, 1.0)
    .replace(r#""Operation":"PAYMENT""#, r#""Operation":"PAYMENT_ERR""#);
  let err_measurement = TpccMeasurement::parse(&err_text)?;
  let anydb = TpccSample::new(
    Target::AnyDb,
    1,
    1,
    String::from("anydbd-run.txt"),
    err_measurement,
  );
  report.push_pair(anydb, tpcc_sample(Target::TiDb, base_spec(10)))?;
  assert!(!report.passed());
  let check = report
    .check_li
    .iter()
    .find(|check| check.name == "no_operation_error")
    .expect("error check");
  assert!(!check.passed);

  let mut report = TpccReport::new(vec![1], 1, 5);
  let mut anydb = tpcc_sample(Target::AnyDb, base_spec(10));
  anydb.param = Some(TpccParam {
    warehouse_cnt: 1,
    thread_cnt: 1,
    warmup_s: 1,
    run_s: 9,
  });
  report.push_pair(anydb, tpcc_sample(Target::TiDb, base_spec(10)))?;
  assert!(!report.passed());
  Ok(())
}

#[test]
fn sysbench_plan_parity_holds_across_targets() -> TestResult {
  let plan = SysPlan::new(sys_config(), SysWorkload::LIST.to_vec())?;
  let inv_li = plan.invocation_li();
  let expected = Target::LIST.len() * 2
    + plan.workload_li().len() * plan.config().thread_li.len() * Target::LIST.len() * 2;
  assert_eq!(inv_li.len(), expected);

  let (pair_li, rem) = inv_li.as_chunks::<2>();
  assert!(rem.is_empty());
  for [anydb, tidb] in pair_li {
    assert_eq!(anydb.target, Target::AnyDb);
    assert_eq!(tidb.target, Target::TiDb);
    assert_eq!(anydb.phase, tidb.phase);
    assert_eq!(anydb.workload, tidb.workload);
    assert_eq!(anydb.thread_cnt, tidb.thread_cnt);
    assert_eq!(anydb.workload_fingerprint(), tidb.workload_fingerprint());
    assert_ne!(anydb.file_name(), tidb.file_name());
    assert!(
      anydb
        .command_line(Path::new("sysbench"))
        .contains("--db-driver=pgsql")
    );
    assert!(
      tidb
        .command_line(Path::new("sysbench"))
        .contains("--db-driver=mysql")
    );
    let fingerprint = anydb.workload_fingerprint();
    assert!(fingerprint.contains(&format!("--threads={}", anydb.thread_cnt)));
    if anydb.phase == SysPhase::Run {
      // The native option is an `INT`; a trailing unit makes it reject `10s`.
      assert!(fingerprint.lines().any(|line| line == "--time=5"));
    }
    if anydb.phase == SysPhase::WarmUp {
      assert!(fingerprint.lines().any(|line| line == "--time=1"));
    }
    assert!(fingerprint.contains("--histogram=on"));
    assert!(fingerprint.contains("--percentile=99"));
  }
  plan.verify_pair_parity()?;

  let smoke = SysConfig::smoke();
  assert_eq!(smoke.lua_dir, Path::new(DEFAULT_SYSBENCH_LUA_DIR));
  assert_eq!(smoke.table_cnt, 1);
  assert_eq!(smoke.table_size, 10_000);
  assert!(smoke.run_s > 0 && smoke.warmup_s > 0);
  Ok(())
}

#[test]
fn mariadb_target_is_mysql_and_pairs_with_tidb() -> TestResult {
  assert_eq!(Target::parse("anydbd-mariadb"), Some(Target::AnyDbMariaDb));
  assert_eq!(Target::parse("mariadb"), Some(Target::AnyDbMariaDb));
  assert_eq!(Target::AnyDbMariaDb.port(), 3306);
  assert!(!Target::AnyDbMariaDb.is_pg());
  assert!(Target::AnyDbMariaDb.is_anydb());
  assert_eq!(Target::AnyDbMariaDb.name(), "anydbd-mariadb");
  assert_eq!(Target::MARIA_LIST, [Target::AnyDbMariaDb, Target::TiDb]);

  let mut config = tpcc_config();
  config.primary = Target::AnyDbMariaDb;
  assert_eq!(config.pair(), Target::MARIA_LIST);
  let plan = TpccPlan::new(config)?;
  plan.verify_pair_parity()?;
  let inv_li = plan.invocation_li();
  let (pair_li, rem) = inv_li.as_chunks::<2>();
  assert!(rem.is_empty());
  for [anydb, tidb] in pair_li {
    assert_eq!(anydb.target, Target::AnyDbMariaDb);
    assert_eq!(tidb.target, Target::TiDb);
    assert_eq!(anydb.workload_fingerprint(), tidb.workload_fingerprint());
    assert!(anydb.command_line(Path::new("go-tpc")).contains("-d mysql"));
    assert!(anydb.command_line(Path::new("go-tpc")).contains("-P 3306"));
  }

  let mut sys = sys_config();
  sys.primary = Target::AnyDbMariaDb;
  let plan = SysPlan::new(sys, SysWorkload::LIST.to_vec())?;
  plan.verify_pair_parity()?;
  let inv_li = plan.invocation_li();
  let (pair_li, rem) = inv_li.as_chunks::<2>();
  assert!(rem.is_empty());
  for [anydb, tidb] in pair_li {
    assert_eq!(anydb.target, Target::AnyDbMariaDb);
    assert_eq!(tidb.target, Target::TiDb);
    assert_eq!(anydb.workload_fingerprint(), tidb.workload_fingerprint());
    let cmd = anydb.command_line(Path::new("sysbench"));
    assert!(cmd.contains("--db-driver=mysql"));
    assert!(cmd.contains("--mysql-port=3306"));
  }
  Ok(())
}

#[test]
fn sysbench_plan_rejects_invalid_thread() {
  for thread_li in [vec![0_u32], vec![2, 1], vec![1, 1], Vec::new()] {
    let mut config = SysConfig::smoke();
    config.thread_li = thread_li;
    assert!(
      matches!(
        SysPlan::new(config, SysWorkload::LIST.to_vec()),
        Err(Error::Input(_))
      ),
      "thread list must be rejected"
    );
  }
  let mut config = SysConfig::smoke();
  config.table_size = 0;
  assert!(matches!(
    SysPlan::new(config, SysWorkload::LIST.to_vec()),
    Err(Error::Input(_))
  ));
  let mut config = SysConfig::smoke();
  config.run_s = 0;
  assert!(matches!(
    SysPlan::new(config, SysWorkload::LIST.to_vec()),
    Err(Error::Input(_))
  ));
  assert!(matches!(
    SysPlan::new(SysConfig::smoke(), Vec::new()),
    Err(Error::Input(_))
  ));
}

#[test]
fn sysbench_measurement_parses_rate_latency_and_histogram() -> TestResult {
  let stat = SysStat::parse(&sysbench_text(1_000, 199.95, 7.5))?;
  assert_eq!(stat.event_cnt, 1_000);
  assert!((stat.txn_per_s - 199.95).abs() <= 1e-9);
  assert_eq!(stat.query_cnt, 8_000);
  assert!((stat.query_per_s - 1_599.62).abs() <= 1e-9);
  assert_eq!(stat.ignored_error_cnt, 0);
  assert_eq!(stat.reconnect_cnt, 0);
  assert!((stat.avg_ms - 2.0).abs() <= f64::EPSILON);
  assert!((stat.p99_ms - 7.5).abs() <= f64::EPSILON);
  assert_eq!(stat.p50_ms, Some(8.0));
  assert_eq!(stat.p95_ms, Some(8.0));
  assert!((stat.total_time_s - 5.0012).abs() <= 1e-9);

  assert!(matches!(
    SysStat::parse(""),
    Err(Error::Input(msg)) if msg.contains("lacks")
  ));
  assert!(matches!(
    SysStat::parse("General statistics:\n"),
    Err(Error::Input(msg)) if msg.contains("lacks")
  ));
  Ok(())
}

#[test]
fn sysbench_failure_detector_ignores_zero_errors_and_flags_real_ones() {
  let prepare_text = "\
sysbench 1.0.20 (using system LuaJIT 2.1.0-beta3)
Creating table 'sbtest1'...
Inserting 10000 records into 'sbtest1'
Creating secondary indexes on 'sbtest1'...

SQL statistics:
    queries performed:
        read:                            0
        write:                           10000
        other:                           0
        total:                           10000
    ignored errors:                      0      (0.00 per sec.)
    reconnects:                          0      (0.00 per sec.)
";
  for clean in [
    sysbench_text(1_000, 199.95, 7.5),
    String::from(prepare_text),
  ] {
    assert!(
      sys_failure_line_li(&clean).is_empty(),
      "healthy transcript must not report a failure"
    );
  }

  let clean = sysbench_text(1_000, 199.95, 7.5);
  for marker in [
    r#"FATAL: database "sbtest" does not exist"#,
    "ALERT: wrong number of parameters in prepared statement",
    "ERROR: exiting mysql_drv_execute(), uninitialized statement",
    "    ignored errors:                      3      (1.50 per sec.)",
  ] {
    let text = format!("{clean}{marker}\n");
    let failure_li = sys_failure_line_li(&text);
    assert_eq!(failure_li.len(), 1, "marker {marker}");
    assert!(failure_li[0].contains(marker.trim()));
  }
}

#[test]
fn sysbench_report_projects_paired_comparison_to_json_and_markdown() -> TestResult {
  let mut report = SysReport::new(1, 10_000, 1, 5);
  report.push_pair(
    sys_sample(
      Target::AnyDb,
      SysWorkload::OltpReadWrite,
      2,
      2_000,
      400.0,
      8.0,
    ),
    sys_sample(
      Target::TiDb,
      SysWorkload::OltpReadWrite,
      2,
      1_600,
      320.0,
      4.0,
    ),
  )?;
  assert_eq!(report.pair_cnt(), 1);
  assert!(report.passed());
  let row = &report.row_li[0];
  assert!((row.txn_ratio - 1.25).abs() <= 1e-9);
  assert!((row.p99_ratio - 2.0).abs() <= 1e-9);
  assert!((row.p95_ratio - 1.0).abs() <= 1e-9);
  assert!((row.p50_ratio - 1.0).abs() <= 1e-9);

  let json: Value = from_str(&report.to_json()?)?;
  assert_eq!(json["row_li"].as_array().map(|array| array.len()), Some(1));
  assert_eq!(
    json["row_li"][0]["anydb"]["workload"].as_str(),
    Some("oltp_read_write")
  );
  assert_eq!(
    json["row_li"][0]["anydb"]["event_cnt"].as_u64(),
    Some(2_000)
  );
  assert_eq!(json["row_li"][0]["anydb"]["p50_ms"].as_f64(), Some(8.0));
  assert_eq!(json["row_li"][0]["anydb"]["p95_ms"].as_f64(), Some(8.0));
  assert_eq!(json["check_li"][0]["passed"].as_bool(), Some(true));

  let markdown = report.to_markdown();
  assert!(markdown.contains("# sysbench 1.0.20 anydbd vs tidb-server"));
  assert!(markdown.contains("## Throughput"));
  assert!(markdown.contains("## Latency (milliseconds)"));
  assert!(markdown.contains("## Latency ratios"));
  assert!(markdown.contains("| oltp_read_write | 2 |"));
  assert!(markdown.contains("anydbd p95"));
  assert!(markdown.contains("p95 ratio"));
  assert!(markdown.contains("| measured_event_count | PASS |"));
  assert!(markdown.contains("| no_ignored_error | PASS |"));
  assert!(markdown.contains("| no_reconnect | PASS |"));
  assert!(markdown.contains("| p50_available | PASS |"));
  assert!(markdown.contains("| p95_available | PASS |"));
  Ok(())
}

#[test]
fn sysbench_report_fails_on_zero_event_error_and_mismatch() -> TestResult {
  let mut report = SysReport::new(1, 10_000, 1, 5);
  report.push_pair(
    sys_sample(Target::AnyDb, SysWorkload::OltpPointSelect, 2, 0, 0.0, 1.0),
    sys_sample(Target::TiDb, SysWorkload::OltpPointSelect, 2, 10, 10.0, 1.0),
  )?;
  assert!(!report.passed());

  let mut err_stat = SysStat::parse(&sysbench_text(10, 10.0, 1.0))?;
  err_stat.ignored_error_cnt = 3;
  let anydb = SysSample::new(
    Target::AnyDb,
    SysWorkload::OltpPointSelect,
    2,
    String::from("anydbd-run.txt"),
    err_stat,
  );
  let mut report = SysReport::new(1, 10_000, 1, 5);
  report.push_pair(
    anydb,
    sys_sample(Target::TiDb, SysWorkload::OltpPointSelect, 2, 10, 10.0, 1.0),
  )?;
  assert!(!report.passed());
  let check = report
    .check_li
    .iter()
    .find(|check| check.name == "no_ignored_error")
    .expect("error check");
  assert!(!check.passed);

  let mut report = SysReport::new(1, 10_000, 1, 5);
  let mut anydb = sys_sample(
    Target::AnyDb,
    SysWorkload::OltpPointSelect,
    2,
    10,
    10.0,
    1.0,
  );
  anydb.param = Some(SysParam {
    table_cnt: 1,
    table_size: 10_000,
    warmup_s: 1,
    run_s: 9,
  });
  report.push_pair(
    anydb,
    sys_sample(Target::TiDb, SysWorkload::OltpPointSelect, 2, 10, 10.0, 1.0),
  )?;
  assert!(!report.passed());
  Ok(())
}
