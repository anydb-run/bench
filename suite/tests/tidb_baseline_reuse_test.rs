//! Offline TiDB baseline loading, checksum round-trip, and single-target plans.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
};

use anydb_bench::{
  Error,
  clickbench::{
    Checksum, checksum::canonical_cell, load_tidb_baseline as load_clickbench_baseline,
    parse_query_li as parse_cb_queries,
  },
  sysbench::{
    SysConfig, SysParam, SysPlan, SysReport, SysSample, SysStat, SysWorkload,
    load_tidb_baseline as load_sys_baseline,
  },
  target::Target,
  tpcc::{
    OP_NEW_ORDER, OP_PAYMENT, TpccConfig, TpccMeasurement, TpccOp, TpccParam, TpccPlan, TpccReport,
    TpccSample, Tpmc, load_tidb_baseline as load_tpcc_baseline,
  },
  tpch::{
    Phase as TpchPhase, TpchConfig, TpchPlan, load_tidb_baseline as load_tpch_baseline,
    parse_query_li as parse_tpch_queries,
  },
  ycsb::{Plan as YcsbPlan, Workload, YcsbConfig, load_tidb_baseline as load_ycsb_baseline},
};

fn baseline_path(name: &str) -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .join("../baseline")
    .join(name)
}

#[test]
fn loads_repo_tidb_baselines_completely() {
  let tpch =
    load_tpch_baseline(&baseline_path("analytic-pg-tpch-08c2b.json")).expect("load tpch baseline");
  assert_eq!(tpch.scale_factor, 1);
  assert_eq!(tpch.cold.op_li.len(), 22);
  assert_eq!(tpch.warm.op_li.len(), 22);
  assert!(tpch.cold.op(19).expect("q19").avg_s > 0.0);

  let cb = load_clickbench_baseline(&baseline_path("analytic-pg-clickbench.json"))
    .expect("load clickbench baseline");
  assert_eq!(cb.row_cnt, 600_000);
  assert_eq!(cb.sample_map.len(), 43);
  assert!(cb.sample_map.contains_key(&29));
  let q1 = cb.sample_map.get(&1).expect("q1");
  assert_eq!(q1.row_cnt, 1);
  assert_eq!(q1.checksum.row_cnt, 1);

  let ycsb = load_ycsb_baseline(&baseline_path("ycsb-8core.json")).expect("load ycsb baseline");
  assert_eq!(ycsb.record_cnt, 100_000);
  assert_eq!(ycsb.op_cnt, 100_000);
  assert_eq!(ycsb.warmup_s, 10);
  assert_eq!(ycsb.sample_map.len(), 8);
  assert!(ycsb.sample_map.contains_key(&(Workload::A, 8)));
  assert!(ycsb.sample_map.contains_key(&(Workload::F, 32)));
}

#[test]
fn checksum_hex_round_trip_and_rejects_malformed() {
  let mut cs = Checksum::default();
  cs.push_row(&[Some(b"42".to_vec()), Some(b"hello".to_vec())]);
  cs.push_row(&[None, Some(b"world".to_vec())]);
  let hex = cs.hex();
  let parsed = Checksum::from_hex(&hex).expect("parse checksum");
  assert_eq!(parsed, cs);
  assert!(matches!(
    Checksum::from_hex("bad"),
    Err(Error::Input(msg)) if msg.contains("missing `/`")
  ));
  assert!(matches!(
    Checksum::from_hex("0123/1"),
    Err(Error::Input(msg)) if msg.contains("hex digits")
  ));
  assert!(matches!(
    Checksum::from_hex(&format!("{}/not_a_num", "0".repeat(64))),
    Err(Error::Input(msg)) if msg.contains("row count")
  ));

  // Large-integer and near-2^53 fractional boundaries: wide exact integers must not
  // truncate to 10-digit floats, and non-integral floats must not round into integers.
  assert_ne!(
    canonical_cell(Some(b"9223372036854775807")),
    canonical_cell(Some(b"9223372036854775808"))
  );
  assert_ne!(
    canonical_cell(Some(b"9223372036854775808")),
    canonical_cell(Some(b"9223372036854775809"))
  );
  assert_ne!(
    canonical_cell(Some(b"18446744073709551614")),
    canonical_cell(Some(b"18446744073709551615"))
  );
  assert_ne!(
    canonical_cell(Some(b"-9223372036854775809")),
    canonical_cell(Some(b"-9223372036854775810"))
  );
  assert_ne!(
    canonical_cell(Some(b"9223372036854775807")),
    canonical_cell(Some(b"9223372036854775808.0"))
  );
  assert_ne!(
    canonical_cell(Some(b"9007199254740992")),
    canonical_cell(Some(b"9007199254740993.0"))
  );
  assert_ne!(
    canonical_cell(Some(b"9007199254740992")),
    canonical_cell(Some(b"9007199254740992.4"))
  );
  assert_eq!(
    canonical_cell(Some(b"9223372036854775807")),
    canonical_cell(Some(b"9223372036854775807.0"))
  );
  assert_eq!(
    canonical_cell(Some(b"9223372036854775808")),
    canonical_cell(Some(b"9223372036854775808.00"))
  );
  assert_eq!(
    canonical_cell(Some(b"18446744073709551615")),
    canonical_cell(Some(b"18446744073709551615.00"))
  );
  assert_eq!(canonical_cell(Some(b"0001")), canonical_cell(Some(b"1.0")));
  assert_eq!(canonical_cell(Some(b"1")), canonical_cell(Some(b"1.000")));
  assert_eq!(canonical_cell(Some(b"-0.0")), canonical_cell(Some(b"0")));
  assert_eq!(canonical_cell(Some(b"+000.00")), canonical_cell(Some(b"0")));
}

#[test]
fn query_subset_parsers_normalize_and_validate() {
  assert_eq!(
    parse_tpch_queries("q19, 10, Q9, q19").unwrap(),
    vec![19, 10, 9]
  );
  assert!(matches!(parse_tpch_queries(""), Err(Error::Input(_))));
  assert!(matches!(parse_tpch_queries("q23"), Err(Error::Input(_))));

  assert_eq!(
    parse_cb_queries("Q29, 24, q29, 30").unwrap(),
    vec![29, 24, 30]
  );
  assert!(matches!(parse_cb_queries(""), Err(Error::Input(_))));
  assert!(matches!(parse_cb_queries("Q44"), Err(Error::Input(_))));
}

#[test]
fn single_target_tpch_and_ycsb_plans_skip_tidb() {
  let mut cfg = TpchConfig::full();
  cfg.reuse_data = true;
  cfg.tidb_baseline = Some(baseline_path("analytic-pg-tpch-08c2b.json"));
  cfg.query_li = vec![19, 10];
  let plan = TpchPlan::new(cfg).expect("tpch subset plan");
  plan.verify_pair_parity().expect("single-target parity");
  let inv_li = plan.invocation_li();
  assert_eq!(inv_li.len(), 2);
  assert!(inv_li.iter().all(|inv| inv.target == Target::AnyDb));
  assert_eq!(inv_li[0].phase, TpchPhase::ColdRun);
  assert_eq!(inv_li[0].count, 2);
  assert_eq!(inv_li[1].phase, TpchPhase::WarmRun);
  assert_eq!(inv_li[1].count, 6);

  // Q1-only subset omits go-tpc subprocess invocations completely.
  let mut q1_cfg = TpchConfig::full();
  q1_cfg.reuse_data = true;
  q1_cfg.tidb_baseline = Some(baseline_path("analytic-pg-tpch-08c2b.json"));
  q1_cfg.query_li = vec![1];
  let q1_plan = TpchPlan::new(q1_cfg).expect("tpch q1 plan");
  q1_plan.verify_pair_parity().expect("q1 parity");
  assert!(q1_plan.invocation_li().is_empty());

  let mut ycfg = YcsbConfig::smoke();
  ycfg.tidb_baseline = Some(baseline_path("ycsb-8core.json"));
  let yplan = YcsbPlan::new(ycfg, vec![Workload::A, Workload::B]).expect("ycsb plan");
  let out_dir = Path::new("/tmp/ycsb-baseline-plan-test");
  yplan
    .verify_pair_parity(out_dir)
    .expect("ycsb single-target parity");
  let yinv_li = yplan.invocation_li(out_dir);
  assert_eq!(yinv_li.len(), 4);
  assert!(yinv_li.iter().all(|inv| inv.target == Target::AnyDb));
}

fn temp_json_path(tag: &str) -> PathBuf {
  env::temp_dir().join(format!("anydb-bench-{tag}-{}.json", process::id()))
}

fn sample_tpcc_op(op: &str) -> TpccOp {
  TpccOp {
    op: String::from(op),
    takes_s: 5.0,
    count: 120,
    tpm: 1440.0,
    avg_ms: 2.0,
    p50_ms: 1.5,
    p90_ms: 3.0,
    p95_ms: 4.0,
    p99_ms: 8.0,
    p999_ms: 12.0,
    max_ms: 15.0,
  }
}

fn sample_tpcc(target: Target, warehouse_cnt: u32, thread_cnt: u32) -> TpccSample {
  TpccSample::new(
    target,
    warehouse_cnt,
    thread_cnt,
    format!("{}-{warehouse_cnt}w-{thread_cnt}t.txt", target.name()),
    TpccMeasurement {
      op_li: vec![sample_tpcc_op(OP_NEW_ORDER), sample_tpcc_op(OP_PAYMENT)],
      tpmc: Some(Tpmc {
        tpm_c: 1440.0,
        tpm_total: 3200.0,
        efficiency_pct: 95.0,
      }),
    },
  )
  .with_param(TpccParam {
    warehouse_cnt,
    thread_cnt,
    warmup_s: 1,
    run_s: 5,
  })
}

fn sample_sys(target: Target, workload: SysWorkload, thread_cnt: u32) -> SysSample {
  SysSample::new(
    target,
    workload,
    thread_cnt,
    format!("{}-{}-{thread_cnt}t.txt", target.name(), workload.name()),
    SysStat {
      total_time_s: 5.0,
      event_cnt: 500,
      txn_per_s: 100.0,
      query_cnt: 2000,
      query_per_s: 400.0,
      ignored_error_cnt: 0,
      reconnect_cnt: 0,
      min_ms: 0.2,
      avg_ms: 1.0,
      max_ms: 10.0,
      p99_ms: 5.0,
      p50_ms: Some(0.8),
      p95_ms: Some(3.0),
    },
  )
  .with_param(SysParam {
    table_cnt: 1,
    table_size: 10_000,
    warmup_s: 1,
    run_s: 5,
  })
}

#[test]
fn tpcc_tidb_baseline_round_trips_and_fails_closed_on_scale_mismatch() {
  let mut seed = TpccReport::new(vec![1], 1, 5);
  seed
    .push_pair(
      sample_tpcc(Target::AnyDb, 1, 1),
      sample_tpcc(Target::TiDb, 1, 1),
    )
    .expect("seed tpcc pair");
  let path = temp_json_path("tpcc-baseline");
  fs::write(&path, seed.to_json().expect("tpcc json")).expect("write tpcc baseline");

  let mut loaded = load_tpcc_baseline(&path).expect("load tpcc baseline");
  assert_eq!(loaded.warehouse_li, vec![1]);
  assert_eq!(loaded.warmup_s, 1);
  assert_eq!(loaded.run_s, 5);

  let mut cfg = TpccConfig::smoke();
  cfg.tidb_baseline = Some(path.clone());
  let plan = TpccPlan::new(cfg.clone()).expect("single-target tpcc plan");
  plan
    .verify_pair_parity()
    .expect("single-target tpcc parity");
  let inv_li = plan.invocation_li();
  assert_eq!(inv_li.len(), 5);
  assert!(inv_li.iter().all(|inv| inv.target == Target::AnyDb));
  loaded
    .verify_plan(&plan)
    .expect("baseline matches smoke plan");

  let mut replayed = TpccReport::new(cfg.warehouse_li.clone(), cfg.warmup_s, cfg.run_s);
  let tidb = loaded
    .sample_map
    .remove(&(1, 1))
    .expect("baseline tidb sample");
  replayed
    .push_pair(sample_tpcc(Target::AnyDb, 1, 1), tidb)
    .expect("pair with baseline tidb");
  assert!(replayed.passed());

  // Scale mismatches and missing thread samples must fail closed.
  let reload = load_tpcc_baseline(&path).expect("reload tpcc baseline");
  let mut bad_wh = cfg.clone();
  bad_wh.warehouse_li = vec![1, 10];
  let bad_wh_plan = TpccPlan::new(bad_wh).expect("bad warehouse plan");
  assert!(matches!(
    reload.verify_plan(&bad_wh_plan),
    Err(Error::Input(msg)) if msg.contains("sizing")
  ));

  let mut bad_run = cfg.clone();
  bad_run.run_s = 10;
  let bad_run_plan = TpccPlan::new(bad_run).expect("bad run_s plan");
  assert!(matches!(
    reload.verify_plan(&bad_run_plan),
    Err(Error::Input(msg)) if msg.contains("sizing")
  ));

  let mut missing_thr = cfg;
  missing_thr.thread_li = vec![4];
  let missing_thr_plan = TpccPlan::new(missing_thr).expect("missing thread plan");
  assert!(matches!(
    reload.verify_plan(&missing_thr_plan),
    Err(Error::Input(msg)) if msg.contains("lacks TiDB sample")
  ));

  let _ = fs::remove_file(&path);
}

#[test]
fn sysbench_tidb_baseline_round_trips_and_fails_closed_on_scale_mismatch() {
  let mut seed = SysReport::new(1, 10_000, 1, 5);
  for workload in SysWorkload::LIST {
    seed
      .push_pair(
        sample_sys(Target::AnyDb, workload, 1),
        sample_sys(Target::TiDb, workload, 1),
      )
      .expect("seed sys pair");
  }
  let path = temp_json_path("sysbench-baseline");
  fs::write(&path, seed.to_json().expect("sys json")).expect("write sys baseline");

  let mut loaded = load_sys_baseline(&path).expect("load sys baseline");
  assert_eq!(loaded.table_cnt, 1);
  assert_eq!(loaded.table_size, 10_000);
  assert_eq!(loaded.warmup_s, 1);
  assert_eq!(loaded.run_s, 5);

  let mut cfg = SysConfig::smoke();
  cfg.tidb_baseline = Some(path.clone());
  let plan = SysPlan::new(cfg.clone(), SysWorkload::LIST.to_vec()).expect("single-target sys plan");
  plan.verify_pair_parity().expect("single-target sys parity");
  let inv_li = plan.invocation_li();
  assert_eq!(inv_li.len(), 6);
  assert!(inv_li.iter().all(|inv| inv.target == Target::AnyDb));
  loaded
    .verify_plan(&plan)
    .expect("baseline matches smoke plan");

  let mut replayed = SysReport::new(cfg.table_cnt, cfg.table_size, cfg.warmup_s, cfg.run_s);
  for workload in SysWorkload::LIST {
    let tidb = loaded
      .sample_map
      .remove(&(workload, 1))
      .expect("baseline tidb sample");
    replayed
      .push_pair(sample_sys(Target::AnyDb, workload, 1), tidb)
      .expect("pair with baseline tidb");
  }
  assert!(replayed.passed());

  // Scale mismatches and missing thread samples must fail closed.
  let reload = load_sys_baseline(&path).expect("reload sys baseline");
  let mut bad_rows = cfg.clone();
  bad_rows.table_size = 20_000;
  let bad_rows_plan =
    SysPlan::new(bad_rows, SysWorkload::LIST.to_vec()).expect("bad table_size plan");
  assert!(matches!(
    reload.verify_plan(&bad_rows_plan),
    Err(Error::Input(msg)) if msg.contains("sizing")
  ));

  let mut missing_thr = cfg;
  missing_thr.thread_li = vec![4];
  let missing_thr_plan =
    SysPlan::new(missing_thr, SysWorkload::LIST.to_vec()).expect("missing thread plan");
  assert!(matches!(
    reload.verify_plan(&missing_thr_plan),
    Err(Error::Input(msg)) if msg.contains("lacks TiDB sample")
  ));

  let _ = fs::remove_file(&path);
}
