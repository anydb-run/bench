//! Live orchestration of the symmetric Valkey comparison cluster.
//!
//! The runner owns the Docker Compose project, the anydbd child and every
//! benchmark child it starts. Cleanup runs on every exit path: the project is
//! brought down before the first run and after the last one, and the residual
//! container count is recorded in the report.

use core::result::Result as CoreResult;
use std::{
  env, fs,
  io::{self, Write},
  path::{Path, PathBuf},
  time::Duration,
};

use hio::{Runtime, RuntimeBuilder};

use super::{
  client::Client,
  process::{
    Gate, compose, compose_ps_count, image_digest, perf_header, prepare_gate, progress,
    read_perf_event_paranoid, report_base, run_process, run_shell, start_anydb, stop_anydb,
  },
};
use crate::{
  valkey::{
    invariant,
    invocation::{DataKind, MemtierCase, Plan},
    memtier::{MemtierMeasurement, parse_folded_sample_cnt, parse_lost_sample_cnt, perf_sample_ok},
    perf::{perf_start, perf_stop, profile_collect},
    plan::{
      BATCH_MAX, FULL_CONTAINER_KEY_CNT, GO_YCSB_VERSION, KVROCKS_IMAGE, MEMTIER_VERSION,
      PERF_SAMPLE_MIN_CNT, PerfRecord, SAMPLE_KEY_MAX, VALKEY_IMAGE, ValkeyConfig, record_byte,
      record_crosses_inline,
    },
    report::{MemtierRow, ReportParam, ValkeyReport, YcsbRow},
    rss::{ACTIVE_SESSION_BYTE, IDLE_SLOT_BUDGET_BYTE, IDLE_SLOT_BYTE},
    target::ValkeyTarget,
  },
  work_dir::WorkDir,
  ycsb::{Measurement, Phase, Workload},
};

/// Compose project file of the Valkey cluster.
pub const COMPOSE_FILE: &str = "docker/docker-compose.valkey.yml";
/// Compose environment file shared with the PostgreSQL cluster.
pub const ENV_FILE: &str = "docker/.env";
/// Readiness probe of the Valkey cluster.
pub const WAIT_SCRIPT: &str = "docker/wait_valkey_ready.sh";
/// Default anydbd command line.
pub const DEFAULT_ANYDB_CMD: &str = "../anydb/target/release/anydbd -c docker/anydb-valkey.nt";
/// memtier build script.
pub const BUILD_MEMTIER: &str = "docker/build_memtier.sh";
/// go-ycsb build script reused from the PostgreSQL suite.
pub const BUILD_GO_YCSB: &str = "docker/build_go_ycsb.sh";
/// Compose project name.
pub const COMPOSE_PROJECT: &str = "anydb-bench-valkey";
/// Lengths that force the chunked string path of the server.
pub const CHUNKED_LEN_LI: [usize; 3] = [1_025, 65_536, 65_537];
/// Suffix appended by the chunked string invariant.
const CHUNKED_APPEND: &[u8] = b"-append";
/// Default timeout of one invariant connection.
pub const DEFAULT_TIMEOUT: Duration = Duration::from_secs(30);

/// Which server `perf record` samples.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FlameMode {
  /// No profiling.
  #[default]
  Off,
  /// Profile the AnyDB daemon.
  AnyDb,
}

impl FlameMode {
  /// Parses the command-line spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "off" | "none" => Some(Self::Off),
      "anydbd" | "anydb" => Some(Self::AnyDb),
      _ => None,
    }
  }

  /// Whether this mode profiles AnyDB.
  #[inline]
  pub const fn covers_anydb(self) -> bool {
    matches!(self, Self::AnyDb)
  }
}

/// Fully parsed run request.
#[derive(Debug, Clone)]
pub struct RunOpt {
  /// Shared workload configuration.
  pub config: ValkeyConfig,
  /// Compared memtier methods.
  pub method_li: Vec<MemtierCase>,
  /// Compared go-ycsb workloads.
  pub workload_li: Vec<Workload>,
  /// Compared go-ycsb datatypes.
  pub data_li: Vec<DataKind>,
  /// Server command started and stopped by this run.
  pub anydbd_cmd: Option<String>,
  /// Already running anydbd process, never stopped by this run.
  pub anydbd_pid: Option<u32>,
  /// Whether the runner owns the Docker Compose project.
  pub compose: bool,
  /// Build both benchmark binaries before the run.
  pub build_tool: bool,
  /// Profiling selection.
  pub flame: FlameMode,
  /// Report path base; `.json` and `.md` are appended.
  pub out: String,
  /// Explicit work directory instead of a random temporary one.
  pub work_dir: Option<PathBuf>,
  /// Keep the temporary measurement directory on exit.
  pub keep: bool,
  /// Connection and process timeout.
  pub timeout: Duration,
  /// Skip the memtier phase.
  pub skip_memtier: bool,
  /// Skip the go-ycsb phase.
  pub skip_ycsb: bool,
  /// Skip the container invariants.
  pub skip_invariant: bool,
  /// Skip the idle-connection RSS sample.
  pub skip_idle: bool,
  /// Use the smoke sizing.
  pub is_smoke: bool,
  /// Operator note recorded in the report.
  pub note: String,
}

/// Runs the harness and returns a process-level error on failure.
pub fn execute(opt: RunOpt) -> CoreResult<(), String> {
  let rt = RuntimeBuilder::new()
    .build()
    .map_err(|err| format!("runtime: {err}"))?;
  rt.block_on(run(&rt, opt))
}

/// Runs one comparison session on the supplied runtime.
async fn run(rt: &Runtime, opt: RunOpt) -> CoreResult<(), String> {
  let plan = Plan::new(
    opt.config.clone(),
    opt.method_li.clone(),
    opt.workload_li.clone(),
    opt.data_li.clone(),
  )
  .map_err(|err| err.to_string())?;
  let mut work_dir = match &opt.work_dir {
    Some(path) => WorkDir::at(path.clone()),
    None => WorkDir::create(&env::temp_dir(), "anydb-valkey"),
  }
  .map_err(|err| err.to_string())?;
  if opt.keep {
    work_dir.keep();
  }
  let mut gate = prepare_gate(rt, &opt, &plan, work_dir.path()).await?;
  if opt.build_tool {
    build_tool(rt).await?;
  }
  if opt.compose {
    let _ = compose(rt, "down -v --remove-orphans", true).await;
    compose(rt, "up -d", false).await?;
    run_shell(rt, WAIT_SCRIPT, false).await?;
  }
  if gate.is_baseline {
    let digest = image_digest(rt, VALKEY_IMAGE, work_dir.path(), "valkey").await;
    let kvrocks = image_digest(rt, KVROCKS_IMAGE, work_dir.path(), "kvrocks").await;
    match (digest, kvrocks) {
      (Ok(valkey), Ok(kvrocks)) => {
        gate.image.valkey_digest = valkey;
        gate.image.kvrocks_digest = kvrocks;
      }
      (Err(err), _) | (_, Err(err)) => {
        if opt.compose {
          let _ = compose(rt, "down -v --remove-orphans", true).await;
        }
        return Err(err);
      }
    }
  }
  let server = match start_anydb(rt, &opt).await {
    Ok(server) => server,
    Err(err) => {
      if opt.compose {
        let _ = compose(rt, "down -v --remove-orphans", true).await;
      }
      return Err(err);
    }
  };
  gate.build.anydbd_pid = server.pid;
  let body = run_body(rt, &opt, &plan, &work_dir, &gate).await;
  stop_anydb(rt, &server).await;
  if opt.compose {
    let _ = compose(rt, "down -v --remove-orphans", true).await;
  }
  let mut report = match body {
    Ok(report) => report,
    Err(err) => {
      let path = work_dir.path().join("valkey-diagnostic-error.txt");
      fs::write(&path, &err)
        .map_err(|write_err| format!("{err}; write {}: {write_err}", path.display()))?;
      work_dir.keep();
      return Err(err);
    }
  };
  let residual = if opt.compose {
    compose_ps_count(rt, work_dir.path())
      .await
      .unwrap_or(usize::MAX)
  } else {
    0
  };
  report.residual_container_cnt = Some(residual);
  report.check(
    "zero_residual_container",
    residual == 0,
    format!("{residual} containers still running"),
  );
  let base = report_base(&opt.out);
  let profile_dir = work_dir.path().join("profile");
  let publish = publish_report(&base, &report, work_dir.path(), &profile_dir);
  let mut out = io::stdout().lock();
  write!(out, "{}", report.to_markdown()).map_err(|err| format!("stdout: {err}"))?;
  out.flush().map_err(|err| format!("stdout: {err}"))?;
  if publish.is_err() {
    for check in &report.check_li {
      if !check.passed {
        progress(&format!("FAIL {}: {}", check.name, check.detail));
      }
    }
    work_dir.keep();
    progress(&format!(
      "kept diagnostic work dir {}",
      work_dir.path().display()
    ));
  } else if opt.keep {
    progress(&format!("kept work dir {}", work_dir.path().display()));
  } else {
    work_dir.finish().map_err(|err| err.to_string())?;
  }
  publish
}

/// Whether `base` is a report inside the published baseline directory.
#[must_use]
pub fn is_baseline_path(base: &str) -> bool {
  Path::new(base)
    .parent()
    .and_then(Path::file_name)
    .is_some_and(|name| name == "baseline")
}

/// Keeps an operator note out of the published baseline.
#[must_use]
pub fn note_for(is_baseline: bool, note: &str) -> String {
  if is_baseline {
    String::new()
  } else {
    note.to_owned()
  }
}

/// Publishes a passing report or writes a failed diagnostic under `work_dir`.
///
/// # Errors
///
/// Returns the structured assertion failure of a rejected report or an
/// artifact failure.
pub fn publish_report(
  base: &str,
  report: &ValkeyReport,
  work_dir: &Path,
  profile_dir: &Path,
) -> CoreResult<(), String> {
  super::process::publish_report(base, report, work_dir, profile_dir)
}

/// SHA-256 of `data` as lowercase hexadecimal.
#[must_use]
pub fn sha256_hex(data: &[u8]) -> String {
  super::process::sha256_hex(data)
}

/// Compiles both benchmark binaries through the checked-in scripts.
async fn build_tool(rt: &Runtime) -> CoreResult<(), String> {
  run_shell(rt, BUILD_MEMTIER, false).await?;
  run_shell(rt, BUILD_GO_YCSB, false).await
}

/// Runs one benchmark phase and folds it into the report.
async fn run_body(
  rt: &Runtime,
  opt: &RunOpt,
  plan: &Plan,
  work_dir: &WorkDir,
  gate: &Gate,
) -> CoreResult<ValkeyReport, String> {
  let config = plan.config();
  let param = ReportParam {
    is_smoke: opt.is_smoke,
    is_baseline: gate.is_baseline,
    note: note_for(gate.is_baseline, &opt.note),
    build: gate.build.clone(),
    image: gate.image.clone(),
    inline_max_byte: gate.inline_max_byte,
    config_fingerprint: config.fingerprint(),
    parallel_li: config.parallel_li.clone(),
    ycsb_thread_li: config.ycsb_thread_li.clone(),
    container_key_cnt: config.container_key_cnt,
    sample_key_cnt: config.sample_key_cnt,
    batch_size: config.batch_size,
    op_cnt: config.op_cnt,
    idle_conn_cnt: config.idle_conn_cnt,
    field_cnt: config.field_cnt,
    field_len: config.field_len,
  };
  let mut report = ValkeyReport::new(param);
  let parity = plan.verify_memtier_parity(work_dir.path()).err();
  report.check(
    "memtier_plan_parity",
    parity.is_none(),
    parity.map_or_else(
      || {
        format!(
          "methods={}, connections={:?}, seconds={}",
          plan.method_li().len(),
          config.parallel_li,
          config.test_time_s
        )
      },
      |err| err.to_string(),
    ),
  );
  let parity = plan.verify_ycsb_parity(work_dir.path()).err();
  report.check(
    "ycsb_plan_parity",
    parity.is_none(),
    parity.map_or_else(
      || {
        format!(
          "workloads={:?}, datatypes={}, workers={:?}",
          plan
            .workload_li()
            .iter()
            .map(|workload| workload.name())
            .collect::<Vec<_>>(),
          plan.data_li().len(),
          config.ycsb_thread_li
        )
      },
      |err| err.to_string(),
    ),
  );
  report.check(
    "hundred_million_container_plan",
    config.container_key_cnt == FULL_CONTAINER_KEY_CNT || opt.is_smoke,
    format!(
      "logical={}, materialized={}, cap={SAMPLE_KEY_MAX}",
      config.container_key_cnt, config.sample_key_cnt
    ),
  );
  if gate.is_baseline {
    let parity = config.full_parity().err().map(|err| err.to_string());
    report.check(
      "full_plan_parity",
      parity.is_none(),
      parity.unwrap_or_else(|| format!("fingerprint={}", config.fingerprint())),
    );
  }
  let record_byte = record_byte(config.field_cnt, config.field_len);
  report.check(
    "record_layout",
    record_crosses_inline(config.field_cnt, config.field_len, gate.inline_max_byte),
    format!(
      "field_cnt={}, field_len={}, record_byte={record_byte}, inline_max_byte={}",
      config.field_cnt, config.field_len, gate.inline_max_byte
    ),
  );
  report.check(
    "bounded_container_memory",
    config.sample_key_cnt <= SAMPLE_KEY_MAX && config.batch_size <= BATCH_MAX,
    format!(
      "sample={}, sample_cap={SAMPLE_KEY_MAX}, batch={}, batch_cap={BATCH_MAX}",
      config.sample_key_cnt, config.batch_size
    ),
  );
  report.check(
    "idle_slot_without_heap_session",
    IDLE_SLOT_BYTE <= IDLE_SLOT_BUDGET_BYTE && IDLE_SLOT_BYTE < ACTIVE_SESSION_BYTE,
    format!(
      "ValkeyIdle={IDLE_SLOT_BYTE} B, budget={IDLE_SLOT_BUDGET_BYTE} B, ValkeySession={ACTIVE_SESSION_BYTE} B"
    ),
  );

  if !opt.skip_memtier {
    run_memtier_phase(rt, opt, plan, work_dir, gate, &mut report).await?;
  }
  if !opt.skip_ycsb {
    run_ycsb_phase(rt, plan, work_dir, &mut report).await?;
  }
  if !opt.skip_invariant {
    let row_li = invariant::run(config, opt.timeout).map_err(|err| err.to_string())?;
    for row in row_li {
      report.push_invariant(row);
    }
    let (passed, detail) = chunked_string_roundtrip(config, opt.timeout)?;
    report.check("chunked_string_roundtrip", passed, detail);
  }
  if !opt.skip_idle {
    let pid = gate.build.anydbd_pid.ok_or_else(|| {
      String::from("the idle RSS sample needs a running anydbd pid; pass --anydbd-pid")
    })?;
    let outcome = invariant::idle_rss(config, pid, opt.timeout).map_err(|err| err.to_string())?;
    report.check(
      "idle_rss_budget",
      outcome.within_budget(),
      format!(
        "marginal={:.2} B/conn, budget={IDLE_SLOT_BUDGET_BYTE} B, connections={}",
        outcome.marginal_byte(),
        outcome
          .warmup_conn_cnt
          .saturating_add(outcome.measure_conn_cnt)
      ),
    );
    report.set_idle(outcome);
  }
  if !opt.skip_memtier && !opt.skip_ycsb {
    let parity = measured_plan_parity(&report, config).err();
    report.check(
      "measured_plan_parity",
      parity.is_none(),
      parity.unwrap_or_else(|| {
        format!(
          "connections={:?}, workers={:?}",
          config.parallel_li, config.ycsb_thread_li
        )
      }),
    );
  }
  Ok(report)
}

/// Requires the measured concurrency to equal the planned concurrency.
///
/// # Errors
///
/// Returns a structured mismatch when a worker or connection count was
/// silently reduced, or when a phase produced no sample at all.
pub fn measured_plan_parity(
  report: &ValkeyReport,
  config: &ValkeyConfig,
) -> CoreResult<(), String> {
  if report.memtier_li.is_empty() || report.ycsb_li.is_empty() {
    return Err(format!(
      "measured samples memtier={}, ycsb={}",
      report.memtier_li.len(),
      report.ycsb_li.len()
    ));
  }
  let mut measured_parallel_li: Vec<u32> = report
    .memtier_li
    .iter()
    .map(|row| row.parallel_cnt)
    .collect();
  measured_parallel_li.sort_unstable();
  measured_parallel_li.dedup();
  if measured_parallel_li != config.parallel_li {
    return Err(format!(
      "memtier connections measured {measured_parallel_li:?}, planned {:?}",
      config.parallel_li
    ));
  }
  let mut measured_thread_li: Vec<u32> = report.ycsb_li.iter().map(|row| row.thread_cnt).collect();
  measured_thread_li.sort_unstable();
  measured_thread_li.dedup();
  if measured_thread_li != config.ycsb_thread_li {
    return Err(format!(
      "go-ycsb workers measured {measured_thread_li:?}, planned {:?}",
      config.ycsb_thread_li
    ));
  }
  Ok(())
}

/// Verifies the chunked string path on both sides of the inline boundary.
///
/// # Errors
///
/// Returns a wire failure when the value cannot be written or read; every
/// length, range and append comparison is folded into the returned detail.
fn chunked_string_roundtrip(
  config: &ValkeyConfig,
  timeout: Duration,
) -> CoreResult<(bool, String), String> {
  let mut client = Client::new(&config.host, config.anydb_port, &config.password, timeout)
    .map_err(|err| err.to_string())?;
  let mut fail_li = Vec::new();
  for (idx, &len) in CHUNKED_LEN_LI.iter().enumerate() {
    let key = format!("vkbench:chunk:{idx}");
    let peer = format!("{key}:peer");
    let payload = chunk_payload(len);
    let half = &payload[..len / 2];
    let exact = roundtrip_len(&mut client, &key, &payload, &peer, half, &mut fail_li);
    if !exact {
      continue;
    }
    let range = client
      .cmd(&[b"GETRANGE", key.as_bytes(), b"0", b"-1"])
      .map_err(|err| err.to_string())?;
    if range.bulk() != Some(payload.as_slice()) {
      fail_li.push(format!("GETRANGE {len}"));
    }
    let begin = len / 3;
    let mid = client
      .cmd(&[
        b"GETRANGE",
        key.as_bytes(),
        begin.to_string().as_bytes(),
        (len - 1).to_string().as_bytes(),
      ])
      .map_err(|err| err.to_string())?;
    if mid.bulk() != Some(&payload[begin..]) {
      fail_li.push(format!("GETRANGE {begin}..{len}"));
    }
    let appended = client
      .cmd(&[b"APPEND", key.as_bytes(), CHUNKED_APPEND])
      .map_err(|err| err.to_string())?;
    let expected_len = len.saturating_add(CHUNKED_APPEND.len());
    if appended.int() != Some(expected_len as i64) {
      fail_li.push(format!("APPEND {len}"));
      continue;
    }
    let grown = client
      .cmd(&[b"GET", key.as_bytes()])
      .map_err(|err| err.to_string())?;
    let mut expected = payload.clone();
    expected.extend_from_slice(CHUNKED_APPEND);
    if grown.bulk() != Some(expected.as_slice()) {
      fail_li.push(format!("APPEND GET {len}"));
    }
  }
  let detail = if fail_li.is_empty() {
    format!("lengths={CHUNKED_LEN_LI:?}, commands=SET/GET/MGET/GETRANGE/APPEND")
  } else {
    format!("lengths={CHUNKED_LEN_LI:?}, failures={fail_li:?}")
  };
  Ok((fail_li.is_empty(), detail))
}

/// Runs the shared and ranged reads of one chunked value.
fn roundtrip_len(
  client: &mut Client,
  key: &str,
  payload: &[u8],
  peer: &str,
  half: &[u8],
  fail_li: &mut Vec<String>,
) -> bool {
  let len = payload.len();
  let set = client
    .cmd(&[b"SET", key.as_bytes(), payload])
    .map_err(|err| err.to_string());
  let set = match set {
    Ok(reply) if reply.is_ok() => true,
    Ok(_) => {
      fail_li.push(format!("SET {len}"));
      false
    }
    Err(err) => {
      fail_li.push(err);
      false
    }
  };
  let got = client.cmd(&[b"GET", key.as_bytes()]);
  if !matches!(&got, Ok(reply) if reply.bulk() == Some(payload)) {
    fail_li.push(format!("GET {len}"));
  }
  let peer_set = client.cmd(&[b"SET", peer.as_bytes(), half]);
  if !matches!(&peer_set, Ok(reply) if reply.is_ok()) {
    fail_li.push(format!("SET peer {len}"));
  }
  let mget = client.cmd(&[b"MGET", key.as_bytes(), peer.as_bytes()]);
  let mget_ok = mget.is_ok_and(|reply| {
    reply.array().is_some_and(|item_li| {
      item_li.len() == 2 && item_li[0].bulk() == Some(payload) && item_li[1].bulk() == Some(half)
    })
  });
  if !mget_ok {
    fail_li.push(format!("MGET {len}"));
  }
  set && got.is_ok() && peer_set.is_ok() && mget_ok
}

/// Deterministic payload of one chunked string.
#[must_use]
pub fn chunk_payload(len: usize) -> Vec<u8> {
  (0..len)
    .map(|idx| b'a'.saturating_add((idx % 26) as u8))
    .collect()
}

/// Runs every memtier invocation and profiles AnyDB when requested.
async fn run_memtier_phase(
  rt: &Runtime,
  opt: &RunOpt,
  plan: &Plan,
  work_dir: &WorkDir,
  gate: &Gate,
  report: &mut ValkeyReport,
) -> CoreResult<(), String> {
  let config = plan.config();
  let anydb_pid = gate.build.anydbd_pid;
  let perf_dir = work_dir.path().join("profile");
  for inv in plan.memtier_invocation_li(work_dir.path()) {
    progress(&format!(
      "memtier {} {} {}P",
      inv.case.name(),
      inv.target.name(),
      inv.parallel_cnt
    ));
    let perf = if opt.flame.covers_anydb() && inv.target.is_anydb() {
      let pid =
        anydb_pid.ok_or_else(|| String::from("--flamegraph anydbd needs a running anydbd pid"))?;
      fs::create_dir_all(&perf_dir)
        .map_err(|err| format!("perf dir {}: {err}", perf_dir.display()))?;
      let data_path = perf_dir.join(format!(
        "{}-{}-p{}.data",
        inv.target.name(),
        inv.case.name(),
        inv.parallel_cnt
      ));
      Some((perf_start(rt, pid, &data_path)?, data_path))
    } else {
      None
    };
    let run_result = run_process(rt, &config.memtier, &inv.arg_li, "memtier").await;
    let stop_result = match &perf {
      Some((pid, _)) => perf_stop(rt, *pid).await,
      None => Ok(()),
    };
    run_result?;
    stop_result?;
    if let Some((_, data_path)) = perf {
      let label = format!("memtier-{}-p{}", inv.case.name(), inv.parallel_cnt);
      let header = perf_header(rt, &data_path, work_dir.path()).await?;
      let profile = profile_collect(rt, &label, &data_path).await?;
      let folded_path = data_path.with_extension("folded");
      let folded = fs::read_to_string(&folded_path)
        .map_err(|err| format!("read {}: {err}", folded_path.display()))?;
      let sample_cnt = parse_folded_sample_cnt(&folded);
      let lost_sample_cnt = parse_lost_sample_cnt(&header);
      let perf_event_paranoid = read_perf_event_paranoid()?;
      let hotspot_cnt = profile.hotspot_li.len();
      report.check(
        "perf_sample_floor",
        perf_sample_ok(sample_cnt) && hotspot_cnt > 0,
        format!(
          "label={label}, samples={sample_cnt}, min={PERF_SAMPLE_MIN_CNT}, lost={lost_sample_cnt}, hotspots={hotspot_cnt}, paranoid={perf_event_paranoid}"
        ),
      );
      report.push_perf(PerfRecord {
        label,
        sample_cnt,
        lost_sample_cnt,
        perf_event_paranoid,
        binary_sha256: gate.build.binary_sha256.clone(),
        binary_profile: gate.build.build_profile.clone(),
        hotspot_cnt,
      });
      report.push_profile(profile);
    }
    let path = work_dir.file(&inv.file_name);
    let text = fs::read_to_string(&path)
      .map_err(|err| format!("read measurement {}: {err}", path.display()))?;
    let measurement = MemtierMeasurement::parse(&text).map_err(|err| err.to_string())?;
    report.push_memtier(MemtierRow {
      target: inv.target,
      case: inv.case,
      parallel_cnt: inv.parallel_cnt,
      stat: measurement.total,
      output_path: path.display().to_string(),
    });
  }
  let expected = plan.method_li().len() * config.parallel_li.len() * ValkeyTarget::LIST.len();
  report.check(
    "memtier_row_coverage",
    report.memtier_cnt() == expected,
    format!("{} of {expected} samples", report.memtier_cnt()),
  );
  let error_cnt: u64 = report.memtier_li.iter().map(|row| row.stat.error_cnt).sum();
  let empty_cnt = report
    .memtier_li
    .iter()
    .filter(|row| row.stat.count == 0)
    .count();
  report.check(
    "memtier_no_error",
    error_cnt == 0 && empty_cnt == 0,
    format!("{error_cnt} failed requests, {empty_cnt} empty runs"),
  );
  Ok(())
}

/// Runs every go-ycsb invocation and parses its HDR measurement block.
async fn run_ycsb_phase(
  rt: &Runtime,
  plan: &Plan,
  work_dir: &WorkDir,
  report: &mut ValkeyReport,
) -> CoreResult<(), String> {
  let config = plan.config();
  for inv in plan.ycsb_invocation_li(work_dir.path()) {
    progress(&format!(
      "go-ycsb {} {} {} {} {}T",
      inv.workload.name(),
      inv.data_kind.wire_name(),
      inv.phase.name(),
      inv.target.name(),
      inv.thread_cnt
    ));
    run_process(rt, &config.go_ycsb, &inv.arg_li, "go-ycsb").await?;
    let path = work_dir.file(&inv.file_name);
    let text = fs::read_to_string(&path)
      .map_err(|err| format!("read measurement {}: {err}", path.display()))?;
    let measurement = Measurement::parse(&text).map_err(|err| err.to_string())?;
    match inv.phase {
      Phase::Load => {
        let total = measurement
          .required_total()
          .map_err(|err| err.to_string())?;
        let error_cnt = measurement.error_li().count();
        if total.count != config.ycsb_record_cnt || error_cnt > 0 {
          return Err(format!(
            "load {} {} {} inserted {} rows with {error_cnt} errors, expected {}",
            inv.workload.name(),
            inv.data_kind.wire_name(),
            inv.target.name(),
            total.count,
            config.ycsb_record_cnt
          ));
        }
      }
      Phase::Run => {
        let total = measurement
          .required_total()
          .map_err(|err| err.to_string())?
          .clone();
        let error_cnt = measurement.error_li().count();
        report.check(
          "ycsb_no_operation_error",
          error_cnt == 0 && total.count > 0,
          format!(
            "{} {} {} {}T: {error_cnt} errors, {} samples",
            inv.workload.name(),
            inv.data_kind.wire_name(),
            inv.target.name(),
            inv.thread_cnt,
            total.count
          ),
        );
        report.push_ycsb(YcsbRow {
          target: inv.target,
          workload: inv.workload,
          data_kind: inv.data_kind,
          thread_cnt: inv.thread_cnt,
          total,
          output_path: path.display().to_string(),
        });
      }
    }
  }
  let expected = plan.workload_li().len()
    * plan.data_li().len()
    * config.ycsb_thread_li.len()
    * ValkeyTarget::LIST.len();
  report.check(
    "ycsb_row_coverage",
    report.ycsb_cnt() == expected,
    format!("{} of {expected} samples", report.ycsb_cnt()),
  );
  let datatype_ok = report
    .ycsb_li
    .iter()
    .all(|row| matches!(row.data_kind, DataKind::Str | DataKind::Hash));
  report.check(
    "ycsb_string_hash_only",
    datatype_ok,
    format!("memtier={MEMTIER_VERSION}, go-ycsb={GO_YCSB_VERSION}, datatypes=string,hash"),
  );
  Ok(())
}
