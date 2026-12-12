//! Invocation parity, memtier measurement parsing, container bounds and the
//! Valkey baseline projection.

use core::hint::black_box;
use std::env;

use anydb_bench::{
  Error,
  valkey::{
    client::encode_command,
    invariant::InvariantCase,
    invocation::{DataKind, MemtierCase, Plan, memtier_file_name, ycsb_file_name},
    memtier::{MemtierMeasurement, MemtierStat},
    plan::{
      BATCH_MAX, FULL_CONTAINER_KEY_CNT, IDLE_CONN_MAX, OP_CNT_MAX, SAMPLE_KEY_MAX, ValkeyConfig,
    },
    report::{InvariantRow, MemtierRow, ReportParam, ValkeyReport, YcsbRow},
    rss::{
      ACTIVE_SESSION_BYTE, IDLE_SLOT_BUDGET_BYTE, IDLE_SLOT_BYTE, IdleRssOutcome, parse_vm_rss_byte,
    },
    run::FlameMode,
    target::ValkeyTarget,
  },
  ycsb::{OpLatency, Phase, Workload},
};
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

type TestResult = Result<(), Error>;

/// Smoke configuration with every compared endpoint group populated.
fn config() -> ValkeyConfig {
  ValkeyConfig::smoke()
}

/// Builds one plan over every supported method, workload and datatype.
/// One aggregate memtier statistics block.
fn memtier_stat(ops_sec: f64, p50_ms: f64, p95_ms: f64, p99_ms: f64) -> MemtierStat {
  MemtierStat {
    count: 1_000,
    ops_sec,
    avg_ms: p50_ms,
    p50_ms,
    p95_ms,
    p99_ms,
    error_cnt: 0,
  }
}

/// One memtier sample.
fn memtier_row(
  target: ValkeyTarget,
  case: MemtierCase,
  parallel_cnt: u32,
  ops_sec: f64,
  p99_ms: f64,
) -> MemtierRow {
  MemtierRow {
    target,
    case,
    parallel_cnt,
    stat: memtier_stat(ops_sec, p99_ms / 2.0, p99_ms, p99_ms),
    output_path: format!("memtier-{}-{parallel_cnt}.json", target.name()),
  }
}

/// One go-ycsb operation row.
fn op_latency(ops: f64, p50_us: f64, p95_us: f64, p99_us: f64) -> OpLatency {
  OpLatency {
    op: String::from("TOTAL"),
    takes_s: 1.0,
    count: 1_000,
    ops,
    avg_us: p50_us,
    min_us: 1.0,
    max_us: p99_us,
    p50_us,
    p90_us: p95_us,
    p95_us,
    p99_us,
    p999_us: p99_us,
    p9999_us: p99_us,
  }
}

/// One go-ycsb sample.
fn ycsb_row(
  target: ValkeyTarget,
  workload: Workload,
  data_kind: DataKind,
  thread_cnt: u32,
  ops: f64,
) -> YcsbRow {
  YcsbRow {
    target,
    workload,
    data_kind,
    thread_cnt,
    total: op_latency(ops, 100.0, 200.0, 300.0),
    output_path: format!("ycsb-{}-{thread_cnt}.json", target.name()),
  }
}

/// One invariant result.
fn invariant_row(case: InvariantCase, passed: bool) -> InvariantRow {
  InvariantRow {
    case,
    passed,
    p50_us: 12.0,
    p99_us: 34.0,
    detail: format!("{} sample", case.name()),
  }
}

/// Report parameters of a full baseline.
fn param() -> ReportParam {
  ReportParam {
    is_smoke: false,
    server_note: String::from("pd=v9.0.0-beta.1, tikv=v9.0.0-beta.1"),
    note: String::new(),
    container_key_cnt: FULL_CONTAINER_KEY_CNT,
    sample_key_cnt: SAMPLE_KEY_MAX,
    batch_size: BATCH_MAX,
    op_cnt: OP_CNT_MAX,
    idle_conn_cnt: 4_096,
    field_cnt: 4,
    field_len: 50,
  }
}

#[test]
fn plan_keeps_identical_workload_across_endpoint() -> TestResult {
  let mut config = config();
  config.parallel_li = vec![1, 16];
  config.ycsb_thread_li = vec![8, 16];
  let plan = Plan::new(
    config.clone(),
    MemtierCase::LIST.to_vec(),
    vec![Workload::A, Workload::B, Workload::C],
    DataKind::LIST.to_vec(),
  )?;
  let out_dir = env::temp_dir().join("valkey-plan-test");
  let memtier_li = plan.memtier_invocation_li(&out_dir);
  assert_eq!(
    memtier_li.len(),
    MemtierCase::LIST.len() * 2 * ValkeyTarget::LIST.len()
  );
  plan.verify_memtier_parity(&out_dir)?;
  let ycsb_li = plan.ycsb_invocation_li(&out_dir);
  assert_eq!(ycsb_li.len(), 3 * DataKind::LIST.len() * (3 + 2 * 3));
  plan.verify_ycsb_parity(&out_dir)?;

  let group = ValkeyTarget::LIST.len();
  for (idx, inv) in memtier_li.iter().enumerate() {
    if idx % group != 0 {
      continue;
    }
    let peer_li = &memtier_li[idx..idx + group];
    for (offset, peer) in peer_li.iter().enumerate() {
      assert_eq!(peer.target, ValkeyTarget::LIST[offset]);
      assert_eq!(peer.fingerprint(), inv.fingerprint());
      if offset > 0 {
        assert_ne!(peer.file_name, inv.file_name);
      }
    }
    for peer in peer_li {
      assert!(
        peer
          .arg_li
          .iter()
          .any(|arg| arg == &format!("--port={}", config.port(peer.target)))
      );
      assert_eq!(
        memtier_file_name(peer.target, peer.case, peer.parallel_cnt),
        peer.file_name
      );
    }
  }

  let get_set = memtier_li
    .iter()
    .find(|inv| inv.case == MemtierCase::GetSet1To10)
    .expect("built-in case");
  assert!(get_set.arg_li.iter().any(|arg| arg == "--ratio=1:10"));
  assert!(get_set.arg_li.iter().any(|arg| arg == "--key-pattern=R:R"));
  let hash_set = memtier_li
    .iter()
    .find(|inv| inv.case == MemtierCase::HashSet1To10)
    .expect("hash case");
  assert!(
    hash_set
      .arg_li
      .iter()
      .any(|arg| arg == "--command=HSET __key__ field __data__")
  );
  assert!(
    hash_set
      .arg_li
      .iter()
      .any(|arg| arg == "--command=HGET __key__ field")
  );
  assert!(
    hash_set
      .arg_li
      .iter()
      .any(|arg| arg == "--command-ratio=10")
  );
  let zadd = memtier_li
    .iter()
    .find(|inv| inv.case == MemtierCase::ZAdd)
    .expect("zadd case");
  assert!(
    zadd
      .arg_li
      .iter()
      .any(|arg| arg == "--command=ZADD __key__ 1 __data__")
  );

  for inv in &ycsb_li {
    assert!(
      inv
        .arg_li
        .iter()
        .any(|arg| arg == &format!("redis.addr={}", config.addr(inv.target)))
    );
    assert!(
      inv
        .arg_li
        .iter()
        .any(|arg| arg == &format!("redis.datatype={}", inv.data_kind.wire_name()))
    );
    assert!(!inv.arg_li.iter().any(|arg| arg == "redis.datatype=json"));
    match inv.phase {
      Phase::Load => assert!(inv.arg_li.iter().any(|arg| arg == "dropdata=true")),
      Phase::Run => assert!(inv.arg_li.iter().any(|arg| arg.starts_with("warmuptime="))),
    }
    assert_eq!(
      ycsb_file_name(
        inv.target,
        inv.workload,
        inv.data_kind,
        inv.phase,
        inv.thread_cnt
      ),
      inv.file_name
    );
  }
  for target in ValkeyTarget::LIST {
    assert!(ValkeyTarget::parse(target.name()) == Some(target));
    assert!(target.port() > 0);
  }
  assert_eq!(ValkeyTarget::parse("unknown"), None);
  Ok(())
}

#[test]
fn plan_rejects_json_outside_abc_and_unbounded_sizing() -> TestResult {
  assert_eq!(DataKind::parse("json"), None);
  assert_eq!(DataKind::parse("string"), Some(DataKind::Str));
  assert_eq!(DataKind::parse("hash"), Some(DataKind::Hash));
  assert!(
    Plan::new(
      config(),
      MemtierCase::LIST.to_vec(),
      vec![Workload::F],
      DataKind::LIST.to_vec(),
    )
    .is_err()
  );

  let mut over_sample = config();
  over_sample.sample_key_cnt = SAMPLE_KEY_MAX + 1;
  assert!(over_sample.validate().is_err());
  let mut over_batch = config();
  over_batch.batch_size = BATCH_MAX + 1;
  assert!(over_batch.validate().is_err());
  let mut over_op = config();
  over_op.op_cnt = OP_CNT_MAX + 1;
  assert!(over_op.validate().is_err());
  let mut over_idle = config();
  over_idle.idle_conn_cnt = IDLE_CONN_MAX + 1;
  assert!(over_idle.validate().is_err());
  let mut duplicate_port = config();
  duplicate_port.valkey_port = duplicate_port.anydb_port;
  assert!(duplicate_port.validate().is_err());
  let mut unsorted = config();
  unsorted.parallel_li = vec![16, 1];
  assert!(unsorted.validate().is_err());
  let mut zero = config();
  zero.container_key_cnt = 0;
  assert!(zero.validate().is_err());
  Ok(())
}

#[test]
fn memtier_measurement_parses_total_percentile_and_error() -> TestResult {
  let text = r#"{
    "ALL STATS": {
      "Totals": {
        "Count": 20000,
        "Ops/sec": 12345.67,
        "Average Latency": 0.42,
        "Percentile Latencies": {"p50": 0.40, "p95": 0.90, "p99": 1.20},
        "Errors": 0
      },
      "Sets": {
        "Count": 1818,
        "Ops/sec": 1122.33,
        "Average Latency": 0.50,
        "Percentile Latencies": {"p50": 0.45, "p95": 1.00, "p99": 1.30}
      },
      "Gets": {
        "Count": 18182,
        "Ops/sec": 11223.34,
        "Average Latency": 0.41,
        "Percentile Latencies": {"p50": 0.39, "p95": 0.88, "p99": 1.18}
      }
    }
  }"#;
  let measurement = MemtierMeasurement::parse(text)?;
  assert_eq!(measurement.total.count, 20_000);
  assert!((measurement.total.ops_sec - 12_345.67).abs() <= 1e-9);
  assert!((measurement.total.p50_ms - 0.40).abs() <= 1e-9);
  assert!((measurement.total.p95_ms - 0.90).abs() <= 1e-9);
  assert!((measurement.total.p99_ms - 1.20).abs() <= 1e-9);
  assert_eq!(measurement.total.error_cnt, 0);
  assert_eq!(measurement.named_li.len(), 2);
  assert_eq!(measurement.named_li[0].name, "Sets");
  assert_eq!(measurement.named_li[1].name, "Gets");

  let quoted = text.replace("\"Ops/sec\": 12345.67", "\"Ops/sec\": \"12345.67\"");
  let measurement = MemtierMeasurement::parse(&quoted)?;
  assert!((measurement.total.ops_sec - 12_345.67).abs() <= 1e-9);

  let dotted = text
    .replace("\"p50\": 0.40", "\"p50.00\": 0.40")
    .replace("\"p95\": 0.90", "\"p95.00\": 0.90")
    .replace("\"p99\": 1.20", "\"p99.00\": 1.20");
  let measurement = MemtierMeasurement::parse(&dotted)?;
  assert!((measurement.total.p50_ms - 0.40).abs() <= 1e-9);
  assert!((measurement.total.p99_ms - 1.20).abs() <= 1e-9);

  let no_percentile = text.replace("\"p99\": 1.20", "\"p99x\": 1.20");
  assert!(MemtierMeasurement::parse(&no_percentile).is_err());
  assert!(MemtierMeasurement::parse("").is_err());
  assert!(MemtierMeasurement::parse("{}").is_err());
  assert!(MemtierMeasurement::parse("[]").is_err());
  Ok(())
}

#[test]
fn report_projects_memtier_ycsb_invariant_and_idle_budget() -> TestResult {
  let mut report = ValkeyReport::new(param());
  for case in MemtierCase::LIST.iter() {
    for target in ValkeyTarget::LIST {
      let ops = match target {
        ValkeyTarget::AnyDb => 100.0,
        ValkeyTarget::Valkey => 80.0,
        ValkeyTarget::Kvrocks => 50.0,
      };
      let p99 = match target {
        ValkeyTarget::AnyDb => 10.0,
        ValkeyTarget::Valkey => 20.0,
        ValkeyTarget::Kvrocks => 40.0,
      };
      assert_eq!(
        memtier_file_name(target, *case, 16),
        format!("memtier-{}-{}-p16.json", target.name(), case.name())
      );
      report.push_memtier(memtier_row(target, *case, 16, ops, p99));
    }
  }
  for workload in [Workload::A, Workload::B, Workload::C] {
    for data_kind in DataKind::LIST {
      for target in ValkeyTarget::LIST {
        report.push_ycsb(ycsb_row(target, workload, data_kind, 8, 90.0));
      }
    }
  }
  for case in InvariantCase::LIST {
    report.push_invariant(invariant_row(case, true));
  }
  report.set_idle(IdleRssOutcome {
    warmup_conn_cnt: 128,
    measure_conn_cnt: 384,
    rss_before_byte: 1_000,
    rss_warm_byte: 2_000,
    rss_full_byte: 3_000,
  });
  report.residual_container_cnt = Some(0);
  report.check("zero_residual_container", true, "0 containers");
  assert!(report.passed(), "{:?}", report.check_li);
  assert_eq!(report.memtier_cnt(), MemtierCase::LIST.len() * 3);
  assert_eq!(report.ycsb_cnt(), 3 * DataKind::LIST.len() * 3);

  let json: Value = from_str(&report.to_json()?).expect("report json");
  assert_eq!(json["is_smoke"].as_bool(), Some(false));
  assert_eq!(
    json["container_key_cnt"].as_u64(),
    Some(FULL_CONTAINER_KEY_CNT)
  );
  assert_eq!(
    json["data_kind_li"].as_array().map(|item| item.len()),
    Some(2)
  );
  assert_eq!(
    json["memtier_li"].as_array().map(|item| item.len()),
    Some(MemtierCase::LIST.len() * 3)
  );
  assert_eq!(
    json["memtier_li"][0]["method"].as_str(),
    Some("get-set-1-10")
  );
  assert_eq!(json["ycsb_li"][0]["datatype"].as_str(), Some("string"));
  assert_eq!(
    json["invariant_li"].as_array().map(|item| item.len()),
    Some(9)
  );
  assert_eq!(json["idle"]["slot_byte"].as_u64(), Some(IDLE_SLOT_BYTE));
  assert_eq!(json["residual_container_cnt"].as_u64(), Some(0));

  let markdown = report.to_markdown();
  assert!(markdown.contains("## memtier throughput"));
  assert!(markdown.contains("## memtier AnyDB ratios"));
  assert!(markdown.contains("## go-ycsb throughput"));
  assert!(markdown.contains("## Container invariants"));
  assert!(markdown.contains("## Idle connection RSS"));
  assert!(markdown.contains("## Assertions"));
  assert!(markdown.contains("| get-set-1-10 | 16 | anydbd |"));
  assert!(markdown.contains("| A | string | 8 | anydbd |"));
  assert!(markdown.contains("| zrank_lazy_bct | PASS |"));
  assert!(markdown.contains("`112` B"));
  Ok(())
}

#[test]
fn report_fails_when_an_invariant_or_the_cleanup_fails() -> TestResult {
  let mut report = ValkeyReport::new(param());
  report.push_invariant(invariant_row(InvariantCase::JsonPath, false));
  report.residual_container_cnt = Some(2);
  report.check("zero_residual_container", false, "2 containers");
  assert!(!report.passed());
  assert!(
    report
      .check_li
      .iter()
      .any(|check| check.name == "invariant_json_path" && !check.passed)
  );
  let markdown = report.to_markdown();
  assert!(markdown.contains("| json_path | FAIL |"));
  assert!(markdown.contains("| zero_residual_container | FAIL |"));
  Ok(())
}

#[test]
fn idle_rss_uses_the_marginal_slope_and_the_slot_budget() {
  let outcome = IdleRssOutcome {
    warmup_conn_cnt: 100,
    measure_conn_cnt: 300,
    rss_before_byte: 10_000,
    rss_warm_byte: 12_000,
    rss_full_byte: 45_600,
  };
  assert!((outcome.marginal_byte() - 112.0).abs() <= 1e-9);
  assert!(outcome.within_budget());
  let mean = (45_600.0 - 10_000.0) / 400.0;
  assert!((outcome.mean_byte() - mean).abs() <= 1e-9);
  let shrinking = IdleRssOutcome {
    rss_full_byte: 11_000,
    ..outcome
  };
  assert!((shrinking.marginal_byte() - 0.0).abs() <= 1e-9);
  let slot_byte = black_box(IDLE_SLOT_BYTE);
  let budget_byte = black_box(IDLE_SLOT_BUDGET_BYTE);
  let session_byte = black_box(ACTIVE_SESSION_BYTE);
  assert!(slot_byte <= budget_byte);
  assert!(slot_byte < session_byte);
  let mut report = ValkeyReport::new(param());
  report.set_idle(outcome);
  let text = report.to_json().expect("idle json");
  assert!(text.contains("marginal_byte"), "{text}");
}

#[test]
fn vm_rss_parser_reads_the_status_member() {
  let status = "Name:\tanydbd\nVmPeak:\t  2048 kB\nVmRSS:\t  1234 kB\nThreads:\t9\n";
  assert_eq!(parse_vm_rss_byte(status), Some(1_234 * 1024));
  assert_eq!(parse_vm_rss_byte("Name:\tanydbd\n"), None);
  assert_eq!(parse_vm_rss_byte("VmRSS:\tkB\n"), None);
}

#[test]
fn resp_command_keeps_nul_and_ff_byte() {
  let raw = encode_command(&[b"SET", b"k", b"\x00\xff"]);
  assert_eq!(raw, b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\n\x00\xff\r\n");
  let empty = encode_command(&[]);
  assert_eq!(empty, b"*0\r\n");
  let long = vec![0x7f_u8; 1_000];
  let raw = encode_command(&[b"SET", b"key", &long]);
  assert!(raw.starts_with(b"*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$1000\r\n"));
}

#[test]
fn invariant_case_covers_every_named_check() {
  let mut name_li = Vec::new();
  let mut check_li = Vec::new();
  for case in InvariantCase::LIST {
    assert!(!name_li.contains(&case.name()));
    assert!(!check_li.contains(&case.check_name()));
    name_li.push(case.name());
    check_li.push(case.check_name());
  }
  assert_eq!(name_li.len(), 9);
  assert_eq!(check_li.len(), 9);
  assert_eq!(InvariantCase::LIST[0], InvariantCase::ZRankLazyBct);
  assert_eq!(
    InvariantCase::LIST[InvariantCase::LIST.len() - 1],
    InvariantCase::BinarySafe
  );
}

#[test]
fn flame_mode_parses_only_the_supported_server() {
  assert_eq!(FlameMode::parse("off"), Some(FlameMode::Off));
  assert_eq!(FlameMode::parse("anydbd"), Some(FlameMode::AnyDb));
  assert_eq!(FlameMode::parse("valkey"), None);
  assert!(!FlameMode::Off.covers_anydb());
  assert!(FlameMode::AnyDb.covers_anydb());
  assert_eq!(FlameMode::default(), FlameMode::Off);
}
