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

use hio::{
  Runtime, RuntimeBuilder,
  proc::{ProcSignal, ProcSpawnDriver},
  time::{sleep, timeout},
  watch::wait_proc_exit,
};
use hio_trait::PathView;

use super::process::{run_process, run_shell, spawn_server, wait_ready};
use crate::{
  valkey::{
    invariant,
    invocation::{DataKind, MemtierCase, Plan},
    memtier::MemtierMeasurement,
    perf::{perf_start, perf_stop, profile_collect},
    plan::{
      BATCH_MAX, CPU_CNT, DEFAULT_GO_YCSB_SRC, DEFAULT_MEMTIER_SRC, FULL_CONTAINER_KEY_CNT,
      GO_YCSB_VERSION, INLINE_VALUE_MAX_BYTE, MEMTIER_VERSION, SAMPLE_KEY_MAX, ValkeyConfig,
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
/// How long an already running server may take to accept connections.
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(180);
/// How long one owned anydbd attempt may take to accept connections.
const SERVER_START_TIMEOUT: Duration = Duration::from_secs(60);
/// Attempts granted to an owned anydbd before the run fails.
const SERVER_START_ATTEMPT_CNT: u32 = 3;
/// Pause between two anydbd start attempts.
const SERVER_START_RETRY_DELAY: Duration = Duration::from_secs(2);
/// Fallback TiKV image tag of the checked-in Compose environment file.
const DEFAULT_TIKV_TAG: &str = "v9.0.0-beta.1";
/// Fallback PD image tag of the checked-in Compose environment file.
const DEFAULT_PD_TAG: &str = "v9.0.0-beta.1";
/// Official Valkey image.
const VALKEY_IMAGE: &str = "valkey/valkey:9.2.1";
/// Kvrocks image.
const KVROCKS_IMAGE: &str = "apache/kvrocks:2.17.0";
/// Grace period between `SIGTERM` and `SIGKILL` on a child.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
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
  validate_input(&opt, &plan)?;
  if opt.build_tool {
    build_tool(rt).await?;
  }
  if opt.compose {
    let _ = compose(rt, "down -v --remove-orphans", true).await;
    compose(rt, "up -d", false).await?;
    run_shell(rt, WAIT_SCRIPT, false).await?;
  }
  let mut work_dir = match &opt.work_dir {
    Some(path) => WorkDir::at(path.clone()),
    None => WorkDir::create(&env::temp_dir(), "anydb-valkey"),
  }
  .map_err(|err| err.to_string())?;
  if opt.keep {
    work_dir.keep();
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
  let body = run_body(rt, &opt, &plan, &work_dir, server.pid).await;
  stop_anydb(rt, &server).await;
  if opt.compose {
    let _ = compose(rt, "down -v --remove-orphans", true).await;
  }
  let mut report = body?;
  let residual = if opt.compose {
    compose_ps_count(rt, &work_dir).await.unwrap_or(usize::MAX)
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
  write_report(&base, &report)?;
  let mut out = io::stdout().lock();
  write!(out, "{}", report.to_markdown()).map_err(|err| format!("stdout: {err}"))?;
  out.flush().map_err(|err| format!("stdout: {err}"))?;
  if opt.keep {
    progress(&format!("kept work dir {}", work_dir.path().display()));
  } else {
    work_dir.finish().map_err(|err| err.to_string())?;
  }
  if !report.passed() {
    for check in &report.check_li {
      if !check.passed {
        progress(&format!("FAIL {}: {}", check.name, check.detail));
      }
    }
    return Err(String::from("Valkey comparison assertions failed"));
  }
  Ok(())
}

/// Confirms both tools and every workload file exist before any process starts.
fn validate_input(opt: &RunOpt, plan: &Plan) -> CoreResult<(), String> {
  let config = plan.config();
  if !config.memtier.is_file() && !opt.skip_memtier {
    return Err(format!(
      "memtier_benchmark {} not found; run {} to build {DEFAULT_MEMTIER_SRC} or pass --build-tools",
      config.memtier.display(),
      BUILD_MEMTIER
    ));
  }
  if !config.go_ycsb.is_file() && !opt.skip_ycsb {
    return Err(format!(
      "go-ycsb {} not found; run {} to build {DEFAULT_GO_YCSB_SRC} or pass --build-tools",
      config.go_ycsb.display(),
      BUILD_GO_YCSB
    ));
  }
  if !opt.skip_ycsb {
    for &workload in plan.workload_li() {
      let path = config.workload_path(workload);
      if !path.is_file() {
        return Err(format!("workload file {} not found", path.display()));
      }
    }
  }
  Ok(())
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
  anydb_pid: Option<u32>,
) -> CoreResult<ValkeyReport, String> {
  let config = plan.config();
  let param = ReportParam {
    is_smoke: opt.is_smoke,
    note: opt.note.clone(),
    server_note: format!(
      "cores={CPU_CNT}, pd={}, tikv={}, {VALKEY_IMAGE}, {KVROCKS_IMAGE}",
      env::var("PD_TAG").unwrap_or_else(|_| String::from(DEFAULT_PD_TAG)),
      env::var("TIKV_TAG").unwrap_or_else(|_| String::from(DEFAULT_TIKV_TAG))
    ),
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
  report.check(
    "ycsb_inline_record",
    config
      .field_cnt
      .saturating_mul(config.field_len.saturating_add(16))
      <= INLINE_VALUE_MAX_BYTE,
    format!(
      "field_cnt={}, field_len={}, inline_max={INLINE_VALUE_MAX_BYTE}",
      config.field_cnt, config.field_len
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
    run_memtier_phase(rt, opt, plan, work_dir, anydb_pid, &mut report).await?;
  }
  if !opt.skip_ycsb {
    run_ycsb_phase(rt, plan, work_dir, &mut report).await?;
  }
  if !opt.skip_invariant {
    let row_li = invariant::run(config, opt.timeout).map_err(|err| err.to_string())?;
    for row in row_li {
      report.push_invariant(row);
    }
  }
  if !opt.skip_idle {
    let pid = anydb_pid.ok_or_else(|| {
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
  Ok(report)
}

/// Runs every memtier invocation and profiles AnyDB when requested.
async fn run_memtier_phase(
  rt: &Runtime,
  opt: &RunOpt,
  plan: &Plan,
  work_dir: &WorkDir,
  anydb_pid: Option<u32>,
  report: &mut ValkeyReport,
) -> CoreResult<(), String> {
  let config = plan.config();
  let base = report_base(&opt.out);
  let perf_dir = PathBuf::from(format!("{base}.perf"));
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
      report.push_profile(profile_collect(rt, &label, &data_path).await?);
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

/// One anydbd process owned or observed by this run.
struct Server {
  /// Process id reported to `perf` and the RSS sampler.
  pid: Option<u32>,
  /// Whether this run must stop the process.
  owned: bool,
}

/// Starts anydbd or adopts the operator-supplied pid.
async fn start_anydb(rt: &Runtime, opt: &RunOpt) -> CoreResult<Server, String> {
  if let Some(pid) = opt.anydbd_pid {
    wait_ready(
      &opt.config.host,
      opt.config.anydb_port,
      pid,
      SERVER_READY_TIMEOUT,
    )
    .await?;
    return Ok(Server {
      pid: Some(pid),
      owned: false,
    });
  }
  let cmd = opt
    .anydbd_cmd
    .clone()
    .unwrap_or_else(|| String::from(DEFAULT_ANYDB_CMD));
  let mut env_li: Vec<(PathView<'_>, PathView<'_>)> =
    vec![(PathView::new(b"RUST_MIN_STACK"), PathView::new(b"16777216"))];
  if !opt.config.password.is_empty() {
    env_li.push((
      PathView::new(b"ANYDB_VALKEY_PASSWORD"),
      PathView::new(opt.config.password.as_bytes()),
    ));
  }
  let mut last_err = String::new();
  for attempt in 0..SERVER_START_ATTEMPT_CNT {
    let pid = spawn_server(rt, &cmd, &env_li)?;
    match wait_ready(
      &opt.config.host,
      opt.config.anydb_port,
      pid,
      SERVER_START_TIMEOUT,
    )
    .await
    {
      Ok(()) => {
        return Ok(Server {
          pid: Some(pid),
          owned: true,
        });
      }
      Err(err) => {
        last_err = err;
        progress(&format!(
          "anydbd start attempt {} of {SERVER_START_ATTEMPT_CNT} failed: {last_err}",
          attempt + 1
        ));
        let _ = rt.driver().proc_kill(pid, ProcSignal::Terminate);
        let _ = timeout(Duration::from_secs(5), wait_proc_exit(pid)).await;
        sleep(SERVER_START_RETRY_DELAY).await;
      }
    }
  }
  Err(format!(
    "anydbd did not accept connections after {SERVER_START_ATTEMPT_CNT} attempts: {last_err}"
  ))
}

/// Stops the anydbd process when this run started it.
async fn stop_anydb(rt: &Runtime, server: &Server) {
  if !server.owned {
    return;
  }
  let Some(pid) = server.pid else {
    return;
  };
  let _ = rt.driver().proc_kill(pid, ProcSignal::Terminate);
  if timeout(STOP_TIMEOUT, wait_proc_exit(pid)).await.is_err() {
    let _ = rt.driver().proc_kill(pid, ProcSignal::Kill);
    let _ = timeout(Duration::from_secs(2), wait_proc_exit(pid)).await;
  }
}

/// Runs one Docker Compose subcommand against the Valkey project.
async fn compose(rt: &Runtime, action: &str, ignore_error: bool) -> CoreResult<(), String> {
  let script = format!(
    "docker compose --project-name {COMPOSE_PROJECT} --env-file {ENV_FILE} -f {COMPOSE_FILE} {action}"
  );
  let result = run_shell(rt, &script, false).await;
  if ignore_error { Ok(()) } else { result }
}

/// Counts the running container records of the Valkey project.
async fn compose_ps_count(rt: &Runtime, work_dir: &WorkDir) -> CoreResult<usize, String> {
  let path = work_dir.file("compose-ps.txt");
  let script = format!(
    "docker compose --project-name {COMPOSE_PROJECT} --env-file {ENV_FILE} -f {COMPOSE_FILE} ps -q > {}",
    path.to_string_lossy()
  );
  run_shell(rt, &script, false).await?;
  let text = fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
  Ok(text.lines().filter(|line| !line.trim().is_empty()).count())
}

/// Normalizes `out` to a report base path.
fn report_base(out: &str) -> String {
  if let Some(stem) = out.strip_suffix(".json") {
    stem.to_owned()
  } else if let Some(stem) = out.strip_suffix(".md") {
    stem.to_owned()
  } else {
    out.to_owned()
  }
}

/// Writes the JSON and Markdown projections next to `base`.
fn write_report(base: &str, report: &ValkeyReport) -> CoreResult<(), String> {
  let json = report.to_json().map_err(|err| err.to_string())?;
  let json_path = format!("{base}.json");
  let md_path = format!("{base}.md");
  write_file(&json_path, json.as_bytes())?;
  write_file(&md_path, report.to_markdown().as_bytes())?;
  progress(&format!("wrote {json_path} and {md_path}"));
  Ok(())
}

/// Writes one file, creating its parent directory.
fn write_file(path: &str, data: &[u8]) -> CoreResult<(), String> {
  if let Some(parent) = Path::new(path).parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  fs::write(path, data).map_err(|err| format!("write {path}: {err}"))
}

/// Writes one progress line to standard error.
fn progress(text: &str) {
  let _ = writeln!(io::stderr(), "[valkey] {text}");
}
