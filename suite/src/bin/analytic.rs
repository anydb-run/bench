//! Live analytical comparator for `anydbd` and `tidb-server`.
//!
//! ```text
//! cargo run -p anydb_bench --bin analytic -- --smoke
//! cargo run -p anydb_bench --bin analytic -- --out target/analytic
//! cargo run -p anydb_bench --bin analytic -- --build-go-tpc
//! ```
//!
//! The runner expects both servers to accept connections on their configured
//! ports. It drives `go-tpc tpch` for the 22 TPC-H queries and its own
//! PostgreSQL/MySQL text-protocol clients for the 43 `ClickBench` queries.
//! Files `<out>-tpch.{json,md}` and `<out>-clickbench.{json,md}` are written
//! next to the standard-output report.

use std::{
  env, fs,
  io::{self, BufWriter, Write},
  net::{TcpStream, ToSocketAddrs},
  path::{Path, PathBuf},
  process::ExitCode,
  time::Duration,
};

use anydb_bench::{
  clickbench::{self, ClickBenchConfig, Client, ClientCfg},
  target::Target,
  tpcc::check::failure_line_li,
  tpch::{
    DEFAULT_GO_TPC_SRC, Phase as TpchPhase, TpchConfig, TpchInvocation, TpchMeasurement, TpchOp,
    TpchParam, TpchPlan, TpchReport, TpchRun, build_go_tpc_arg_li, measure_q1,
  },
  work_dir::WorkDir,
};
use hio::{
  Runtime, RuntimeBuilder,
  proc::{ProcSpawnDriver, SpawnOpt, StdioMode},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

/// Default report base path.
const DEFAULT_OUT: &str = "target/analytic-report";
/// Shell wrapper that captures both standard streams of one child.
const CAPTURE_SCRIPT: &str = "out=$1; shift; exec \"$@\" >\"$out\" 2>&1";

/// Usage message printed on `-h` / `--help`.
const USAGE: &str = "\
Usage: analytic [OPTIONS]

Compare live anydbd (PostgreSQL wire, 5432) against tidb-server (MySQL wire, 14000)
on go-tpc TPC-H (22 queries) and ClickBench (43 queries).

Options:
  -h, --help                    Show this help message and exit
      --smoke                   Use fast smoke sizing
      --json                    Print JSON instead of Markdown
      --keep                    Keep the temporary transcript directory
      --out <base>              Output path base (default target/analytic-report)
      --work-dir <dir>          Explicit non-existent transcript directory
      --skip-tpch               Skip the TPC-H section
      --skip-clickbench         Skip the ClickBench section
      --build-go-tpc            Build ../ref/bench/go_tpc into --go-tpc
      --go-tpc <path>           go-tpc binary (default bin/go-tpc)
      --tpch-sf <n>             TPC-H scale factor (default 1)
      --tpch-warm-reps <n>      Warm executions per TPC-H query (default 3)
      --tpch-no-check           Disable the SF1 answer check
      --tpch-keep-data          Do not drop the TPC-H tables
      --tpch-reuse-data         Reuse existing TPC-H tables without prepare
      --clickbench-rows <n>     Deterministic hits rows per target
      --clickbench-chunk <n>    Rows per ClickBench INSERT
      --clickbench-warm <n>     Warm executions per ClickBench query
      --clickbench-keep-data    Do not drop the ClickBench table
      --timeout <sec>           Connect and query timeout
      --host <host>             Shared server host (default 127.0.0.1)
      --anydb-port <port>       anydbd wire port (default 5432)
      --tidb-port <port>        tidb-server wire port (default 14000)
      --anydb-db <name>         anydbd database (default anydb)
      --anydb-user <name>       anydbd login user (default anydb)
      --anydb-password <pw>     anydbd login password (default secret)
      --tidb-db <name>          tidb-server database (default test)
      --tidb-user <name>        tidb-server login user (default root)
      --tidb-password <pw>      tidb-server login password (default empty)
";

/// Top-level command action parsed from CLI flags.
enum CliAction {
  /// Print usage and exit zero.
  Help,
  /// Compile `go-tpc` and exit.
  BuildGoTpc {
    /// Upstream source directory.
    src_dir: PathBuf,
    /// Output binary path.
    out_bin: PathBuf,
  },
  /// Execute the live comparison.
  Run(Box<Cli>),
}

/// Parsed command line.
struct Cli {
  /// Print JSON instead of Markdown.
  json: bool,
  /// Keep the temporary directory.
  keep: bool,
  /// Report base path.
  out: String,
  /// Explicit work directory.
  work_dir: Option<PathBuf>,
  /// Whether the TPC-H section runs.
  run_tpch: bool,
  /// Whether the ClickBench section runs.
  run_clickbench: bool,
  /// TPC-H configuration.
  tpch: TpchConfig,
  /// ClickBench configuration.
  clickbench: ClickBenchConfig,
}

/// Result of one spawned process.
struct ProcOutcome {
  /// Termination reason.
  status: ProcExitStatus,
  /// Combined standard output and standard error.
  text: String,
}

impl ProcOutcome {
  /// Whether the process exited with code zero.
  #[inline]
  fn clean(&self) -> bool {
    matches!(self.status, ProcExitStatus::Exited(0))
  }

  /// Human-readable termination reason.
  fn status_text(&self) -> String {
    match self.status {
      ProcExitStatus::Exited(code) => format!("exited with {code}"),
      ProcExitStatus::Signaled(signal) => format!("killed by signal {signal}"),
    }
  }
}

/// Parses the command line.
fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  if raw_li.iter().any(|arg| arg == "-h" || arg == "--help") {
    return Ok(CliAction::Help);
  }
  let smoke = raw_li.iter().any(|arg| arg == "--smoke");
  let mut cli = Cli {
    json: raw_li.iter().any(|arg| arg == "--json"),
    keep: raw_li.iter().any(|arg| arg == "--keep"),
    out: String::from(DEFAULT_OUT),
    work_dir: None,
    run_tpch: !raw_li.iter().any(|arg| arg == "--skip-tpch"),
    run_clickbench: !raw_li.iter().any(|arg| arg == "--skip-clickbench"),
    tpch: if smoke {
      TpchConfig::smoke()
    } else {
      TpchConfig::full()
    },
    clickbench: if smoke {
      ClickBenchConfig::smoke()
    } else {
      ClickBenchConfig::full()
    },
  };
  if raw_li.iter().any(|arg| arg == "--tpch-no-check") {
    cli.tpch.check_output = false;
  }
  if raw_li.iter().any(|arg| arg == "--tpch-keep-data") {
    cli.tpch.cleanup = false;
  }
  if raw_li.iter().any(|arg| arg == "--tpch-reuse-data") {
    cli.tpch.reuse_data = true;
  }
  if raw_li.iter().any(|arg| arg == "--clickbench-keep-data") {
    cli.clickbench.cleanup = false;
  }
  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "--smoke"
      | "--json"
      | "--keep"
      | "--skip-tpch"
      | "--skip-clickbench"
      | "--build-go-tpc"
      | "--tpch-no-check"
      | "--tpch-keep-data"
      | "--tpch-reuse-data"
      | "--clickbench-keep-data" => {}
      "--out" => cli.out = take_value(&raw_li, &mut idx, arg)?,
      "--work-dir" => cli.work_dir = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?)),
      "--go-tpc" => cli.tpch.go_tpc = PathBuf::from(take_value(&raw_li, &mut idx, arg)?),
      "--tpch-sf" => cli.tpch.scale_factor = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--tpch-warm-reps" => {
        cli.tpch.warm_repeat_cnt = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--clickbench-rows" => {
        cli.clickbench.row_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--clickbench-chunk" => {
        cli.clickbench.chunk_row_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--clickbench-warm" => {
        cli.clickbench.warm_cnt = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--timeout" => {
        let timeout_s = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.clickbench.timeout_s = timeout_s;
      }
      "--host" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.host = value.clone();
        cli.clickbench.host = value;
      }
      "--anydb-port" => {
        let port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpch.anydb_port = port;
        cli.clickbench.anydb_port = port;
      }
      "--tidb-port" => {
        let port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpch.tidb_port = port;
        cli.clickbench.tidb_port = port;
      }
      "--anydb-db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.anydb_db = value.clone();
        cli.clickbench.anydb_db = value;
      }
      "--anydb-user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.anydb_user = value.clone();
        cli.clickbench.anydb_user = value;
      }
      "--anydb-password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.anydb_password = value.clone();
        cli.clickbench.anydb_password = value;
      }
      "--tidb-db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.tidb_db = value.clone();
        cli.clickbench.tidb_db = value;
      }
      "--tidb-user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.tidb_user = value.clone();
        cli.clickbench.tidb_user = value;
      }
      "--tidb-password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.tidb_password = value.clone();
        cli.clickbench.tidb_password = value;
      }
      // An unknown flag or a stray value would silently change the measured
      // workload, so the parser rejects it instead of ignoring it.
      _ => return Err(format!("unknown argument: {arg}")),
    }
    idx += 1;
  }
  if raw_li.iter().any(|arg| arg == "--build-go-tpc") {
    return Ok(CliAction::BuildGoTpc {
      src_dir: PathBuf::from(DEFAULT_GO_TPC_SRC),
      out_bin: cli.tpch.go_tpc,
    });
  }
  Ok(CliAction::Run(Box::new(cli)))
}

/// Consumes the value of `flag`.
fn take_value(raw_li: &[String], idx: &mut usize, flag: &str) -> Result<String, String> {
  *idx += 1;
  raw_li
    .get(*idx)
    .cloned()
    .ok_or_else(|| format!("missing value for {flag}"))
}

/// Parses one unsigned 64-bit value.
fn parse_u64(text: &str, flag: &str) -> Result<u64, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

/// Parses one unsigned 32-bit value.
fn parse_u32(text: &str, flag: &str) -> Result<u32, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

/// Parses one unsigned 16-bit value.
fn parse_u16(text: &str, flag: &str) -> Result<u16, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

/// Writes one progress line to standard error.
fn progress(message: &str) {
  let mut out = BufWriter::new(io::stderr());
  let _ = writeln!(out, "{message}");
  let _ = out.flush();
}

/// Resolves a possibly relative path against the current directory.
fn absolute_path(path: &Path) -> Result<PathBuf, String> {
  if path.is_absolute() {
    return Ok(path.to_path_buf());
  }
  env::current_dir()
    .map(|cwd| cwd.join(path))
    .map_err(|err| format!("cwd: {err}"))
}

/// Spawns one child through the `hio` process contract.
fn spawn(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  stdout: StdioMode,
  stderr: StdioMode,
) -> Result<u32, String> {
  let view_li: Vec<PathView<'_>> = arg_li
    .iter()
    .map(|arg| PathView::new(arg.as_bytes()))
    .collect();
  let opt = SpawnOpt::new()
    .with_arg_li(&view_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(stdout)
    .with_stderr(stderr);
  rt.driver()
    .proc_spawn(PathView::from(program), &opt, &[])
    .map(|spawned| spawned.pid)
    .map_err(|err| format!("spawn {}: {err}", program.display()))
}

/// Runs one process and reads its combined transcript.
async fn run_capture(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  out_path: &Path,
) -> Result<ProcOutcome, String> {
  if let Some(parent) = out_path.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let mut shell_li = vec![
    String::from("-c"),
    String::from(CAPTURE_SCRIPT),
    String::from("sh"),
    out_path.to_string_lossy().into_owned(),
    program.to_string_lossy().into_owned(),
  ];
  shell_li.extend_from_slice(arg_li);
  let pid = spawn(
    rt,
    Path::new("sh"),
    &shell_li,
    StdioMode::Null,
    StdioMode::Inherit,
  )?;
  let status = wait_proc_exit(pid)
    .await
    .map_err(|err| format!("wait {}: {err}", program.display()))?;
  let text = fs::read_to_string(out_path).unwrap_or_default();
  Ok(ProcOutcome { status, text })
}

/// Compiles `go-tpc` from `src_dir` into `out_bin`.
async fn build_go_tpc(rt: &Runtime, src_dir: &Path, out_bin: &Path) -> Result<(), String> {
  let abs_out = absolute_path(out_bin)?;
  if let Some(parent) = abs_out.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let arg_li = build_go_tpc_arg_li(src_dir, &abs_out);
  progress(&format!(
    "building {} -> {}",
    src_dir.display(),
    abs_out.display()
  ));
  let pid = spawn(
    rt,
    Path::new("go"),
    &arg_li,
    StdioMode::Inherit,
    StdioMode::Inherit,
  )?;
  match wait_proc_exit(pid)
    .await
    .map_err(|err| format!("go build: {err}"))?
  {
    ProcExitStatus::Exited(0) => {
      progress(&format!("built {}", abs_out.display()));
      Ok(())
    }
    ProcExitStatus::Exited(code) => Err(format!("go build exited with {code}")),
    ProcExitStatus::Signaled(signal) => Err(format!("go build killed by signal {signal}")),
  }
}

/// Requires a clean process exit.
fn require_clean(outcome: &ProcOutcome, inv: &TpchInvocation) -> Result<(), String> {
  if outcome.clean() {
    Ok(())
  } else {
    Err(format!(
      "{} {} {}",
      inv.target.name(),
      inv.phase.name(),
      outcome.status_text()
    ))
  }
}

/// Timeout of the TPC-H compatibility shim connection.
const SHIM_TIMEOUT_S: u64 = 600;
/// Upstream `go-tpc` builds `revenue0` with MySQL `date_add` even when the
/// driver is PostgreSQL, so the runner installs an equivalent function before
/// the measured runs.
const PG_DATE_ADD_SHIM: &str = "\
CREATE OR REPLACE FUNCTION date_add(timestamp, interval) RETURNS timestamp \
AS $$ SELECT $1 + $2 $$ LANGUAGE sql";
/// Statements that remove the shim and the view that depends on it.
const PG_SHIM_CLEANUP_LI: [&str; 2] = [
  "DROP VIEW IF EXISTS revenue0",
  "DROP FUNCTION IF EXISTS date_add(timestamp, interval)",
];

/// Client settings of one TPC-H connection.
fn tpch_client_cfg(config: &TpchConfig, target: Target) -> ClientCfg {
  ClientCfg {
    target,
    host: config.host.clone(),
    port: config.port(target),
    db: config.db(target).to_owned(),
    user: config.user(target).to_owned(),
    password: config.password(target).to_owned(),
    timeout_s: SHIM_TIMEOUT_S,
  }
}

/// Client settings of the anydbd TPC-H connection.
fn pg_client_cfg(config: &TpchConfig) -> ClientCfg {
  tpch_client_cfg(config, Target::AnyDb)
}

/// Drops the upstream `revenue0` view before the table cleanup.
///
/// PostgreSQL refuses to drop a table while a view depends on it, and
/// `go-tpc tpch cleanup` only drops the eight base tables.
fn drop_tpch_view(config: &TpchConfig, target: Target) {
  let Ok(mut client) = Client::connect(&tpch_client_cfg(config, target)) else {
    return;
  };
  if let Err(err) = client.execute("DROP VIEW IF EXISTS revenue0") {
    progress(&format!("tpch {} view cleanup: {err}", target.name()));
  }
  client.close();
}

/// Installs the `date_add` compatibility function on anydbd.
fn install_tpch_shim(config: &TpchConfig) -> Result<(), String> {
  let mut client = Client::connect(&pg_client_cfg(config)).map_err(|err| err.to_string())?;
  let result = client
    .execute(PG_DATE_ADD_SHIM)
    .map(|_| ())
    .map_err(|err| err.to_string());
  client.close();
  result
}

/// Best-effort removal of the shim and the upstream view.
fn cleanup_tpch_shim(config: &TpchConfig) {
  let Ok(mut client) = Client::connect(&pg_client_cfg(config)) else {
    return;
  };
  for sql in PG_SHIM_CLEANUP_LI {
    let _ = client.execute(sql);
  }
  client.close();
}

/// Runs the TPC-H section and returns its report.
async fn run_tpch(rt: &Runtime, plan: &TpchPlan, work_dir: &WorkDir) -> Result<TpchReport, String> {
  let config = plan.config();
  let param = TpchParam {
    scale_factor: config.scale_factor,
    warm_repeat_cnt: config.warm_repeat_cnt,
    cold_count: config.cold_count(),
    warm_count: config.warm_count(),
  };
  let mut report = TpchReport::new(param);
  let parity_err = plan.verify_pair_parity().err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "sf={}, warm_repeat_cnt={}, cold_count={}, warm_count={}",
          config.scale_factor,
          config.warm_repeat_cnt,
          config.cold_count(),
          config.warm_count()
        )
      },
      |err| err.to_string(),
    ),
  );
  if !config.go_tpc.is_file() {
    return Err(format!(
      "go-tpc {} not found; build it with docker/build_go_tpc.sh or --build-go-tpc",
      config.go_tpc.display()
    ));
  }
  let mut cold_anydb = None;
  let mut cold_tidb = None;
  let mut warm_anydb = None;
  let mut warm_tidb = None;
  let mut failure_li = Vec::new();
  let mut q1_check_li = Vec::new();
  let mut output_checked = false;
  let mut paired = false;
  for inv in plan.invocation_li() {
    progress(&format!(
      "tpch {} {} count={}",
      inv.target.name(),
      inv.phase.name(),
      inv.count
    ));
    if inv.phase == TpchPhase::CleanupAfter {
      drop_tpch_view(config, inv.target);
    }
    let path = work_dir.file(&inv.file_name());
    let outcome = run_capture(rt, &config.go_tpc, &inv.arg_li, &path).await?;
    match inv.phase {
      TpchPhase::CleanupBefore | TpchPhase::CleanupAfter => require_clean(&outcome, &inv)?,
      TpchPhase::Prepare => {
        require_clean(&outcome, &inv)?;
        failure_li.extend(failure_line_li(&outcome.text));
        if inv.target == Target::AnyDb {
          match install_tpch_shim(config) {
            Ok(()) => progress("tpch date_add shim installed"),
            Err(err) => progress(&format!("tpch date_add shim unavailable: {err}")),
          }
        }
      }
      TpchPhase::ColdRun | TpchPhase::WarmRun => {
        require_clean(&outcome, &inv)?;
        failure_li.extend(failure_line_li(&outcome.text));
        output_checked = true;
        let mut measurement = TpchMeasurement::parse(&outcome.text)
          .map_err(|err| format!("parse {}: {err}", path.display()))?;
        let q1_count = match inv.phase {
          TpchPhase::ColdRun => 1,
          TpchPhase::WarmRun => config.warm_repeat_cnt,
          _ => return Err(String::from("timed phase expected for Q1")),
        };
        let q1_sample = measure_q1(config, inv.target, q1_count)
          .map_err(|err| format!("tpch q1 {}: {err}", inv.target.name()))?;
        progress(&format!("tpch q1 {}", q1_sample.detail));
        if config.verifies_output() {
          q1_check_li.push((
            inv.target,
            inv.phase,
            q1_sample.passed,
            q1_sample.detail.clone(),
          ));
        }
        measurement
          .insert_op(TpchOp {
            query_index: 1,
            avg_s: q1_sample.avg_s,
          })
          .map_err(|err| format!("tpch q1 {}: {err}", inv.target.name()))?;
        match (inv.phase, inv.target) {
          (TpchPhase::ColdRun, Target::AnyDb) => cold_anydb = Some(measurement),
          (TpchPhase::ColdRun, Target::TiDb) => cold_tidb = Some(measurement),
          (TpchPhase::WarmRun, Target::AnyDb) => warm_anydb = Some(measurement),
          (TpchPhase::WarmRun, Target::TiDb) => warm_tidb = Some(measurement),
          _ => {}
        }
        if let (Some(cold_anydb), Some(cold_tidb), Some(warm_anydb), Some(warm_tidb)) = (
          cold_anydb.as_ref(),
          cold_tidb.as_ref(),
          warm_anydb.as_ref(),
          warm_tidb.as_ref(),
        ) {
          report
            .push_pair(
              TpchRun {
                target: Target::AnyDb,
                cold: cold_anydb,
                warm: warm_anydb,
              },
              TpchRun {
                target: Target::TiDb,
                cold: cold_tidb,
                warm: warm_tidb,
              },
            )
            .map_err(|err| err.to_string())?;
          paired = true;
        }
      }
    }
  }
  if !paired {
    return Err(String::from("TPC-H plan produced no measured pair"));
  }
  report.finish();
  let checked = config.verifies_output();
  report.check_output(
    !checked || (output_checked && failure_li.is_empty()),
    if checked {
      format!(
        "go-tpc Q2-Q22 failure lines: {}; Q1 verified independently with 108-day filter",
        failure_li.len()
      )
    } else {
      String::from("SF1 answer check skipped")
    },
  );
  if checked {
    let q1_failure_li: Vec<String> = q1_check_li
      .iter()
      .filter(|(_, _, passed, _)| !passed)
      .map(|(target, phase, _, detail)| format!("{} {}: {detail}", target.name(), phase.name()))
      .collect();
    report.check(
      "tpch_q1_108_day_check",
      !q1_check_li.is_empty() && q1_failure_li.is_empty(),
      if q1_failure_li.is_empty() {
        format!("{} Q1 runs matched q1.out", q1_check_li.len())
      } else {
        q1_failure_li.join("; ")
      },
    );
  }
  if config.cleanup {
    cleanup_tpch_shim(config);
  }
  Ok(report)
}

/// Best-effort cleanup after a failed TPC-H section.
async fn cleanup_tpch(rt: &Runtime, plan: &TpchPlan, work_dir: &WorkDir) {
  if !plan.config().cleanup {
    return;
  }
  for inv in plan.invocation_li() {
    if inv.phase != TpchPhase::CleanupAfter {
      continue;
    }
    drop_tpch_view(plan.config(), inv.target);
    let path = work_dir.file(&format!("retry-{}", inv.file_name()));
    let _ = run_capture(rt, &plan.config().go_tpc, &inv.arg_li, &path).await;
  }
  cleanup_tpch_shim(plan.config());
}

/// Runs the ClickBench section.
fn run_clickbench(config: &ClickBenchConfig) -> Result<clickbench::ClickBenchReport, String> {
  progress(&format!(
    "clickbench rows={} warm={}",
    config.row_cnt, config.warm_cnt
  ));
  clickbench::run(config).map_err(|err| err.to_string())
}

/// Writes `data` to `path`.
fn write_file(path: &str, data: &[u8]) -> io::Result<()> {
  if let Some(parent) = Path::new(path).parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent)?;
  }
  let file = fs::File::create(path)?;
  let mut out = BufWriter::new(file);
  out.write_all(data)?;
  out.flush()
}

/// Writes one report pair and returns the two file paths.
fn persist(base: &str, suffix: &str, json: &str, markdown: &str) -> io::Result<(String, String)> {
  let stem = base
    .strip_suffix(".json")
    .or_else(|| base.strip_suffix(".md"))
    .unwrap_or(base);
  let json_path = format!("{stem}-{suffix}.json");
  let md_path = format!("{stem}-{suffix}.md");
  write_file(&json_path, json.as_bytes())?;
  write_file(&md_path, markdown.as_bytes())?;
  Ok((json_path, md_path))
}

/// Writes the section reports as one JSON object.
fn write_json_object(out: &mut impl Write, json_li: &[(&str, String)]) -> io::Result<()> {
  out.write_all(b"{")?;
  for (index, (name, json)) in json_li.iter().enumerate() {
    if index != 0 {
      out.write_all(b",")?;
    }
    write!(out, "\"{name}\":{json}")?;
  }
  out.write_all(b"}\n")
}

/// Runs the harness.
fn real_main() -> Result<(), String> {
  let cli = match parse_cli()? {
    CliAction::Help => {
      let mut out = BufWriter::new(io::stdout());
      out
        .write_all(USAGE.as_bytes())
        .map_err(|err| format!("stdout: {err}"))?;
      out.flush().map_err(|err| format!("stdout: {err}"))?;
      return Ok(());
    }
    CliAction::BuildGoTpc { src_dir, out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      return rt.block_on(build_go_tpc(&rt, &src_dir, &out_bin));
    }
    CliAction::Run(cli) => *cli,
  };
  if !cli.run_tpch && !cli.run_clickbench {
    return Err(String::from("both sections are disabled"));
  }
  validate_endpoint(&cli.tpch.host, cli.tpch.anydb_port)?;
  validate_endpoint(&cli.tpch.host, cli.tpch.tidb_port)?;
  let mut work_dir = match cli.work_dir {
    Some(path) => WorkDir::at(path).map_err(|err| err.to_string())?,
    None => WorkDir::create(&env::temp_dir(), "analytic").map_err(|err| err.to_string())?,
  };
  if cli.keep {
    work_dir.keep();
  }
  let mut report_li = Vec::new();
  if cli.run_tpch {
    let plan = TpchPlan::new(cli.tpch.clone()).map_err(|err| err.to_string())?;
    let rt = RuntimeBuilder::new()
      .build()
      .map_err(|err| format!("runtime: {err}"))?;
    let result = rt.block_on(run_tpch(&rt, &plan, &work_dir));
    if result.is_err() {
      rt.block_on(cleanup_tpch(&rt, &plan, &work_dir));
    }
    report_li.push(Report::Tpch(result?));
  }
  if cli.run_clickbench {
    let report = run_clickbench(&cli.clickbench)?;
    report_li.push(Report::ClickBench(report));
  }
  let mut stdout = BufWriter::new(io::stdout().lock());
  let mut json_li = Vec::with_capacity(report_li.len());
  let mut failed = false;
  for report in &report_li {
    match report {
      Report::Tpch(report) => {
        let json = report.to_json().map_err(|err| err.to_string())?;
        let markdown = report.to_markdown();
        let (json_path, md_path) = persist(&cli.out, "tpch", &json, &markdown)
          .map_err(|err| format!("write {}: {err}", cli.out))?;
        progress(&format!("wrote {json_path} and {md_path}"));
        if cli.json {
          json_li.push(("tpch", json));
        } else {
          write!(stdout, "{markdown}").map_err(|err| format!("stdout: {err}"))?;
        }
        failed |= !report.passed();
      }
      Report::ClickBench(report) => {
        let json = report.to_json().map_err(|err| err.to_string())?;
        let markdown = report.to_markdown();
        let (json_path, md_path) = persist(&cli.out, "clickbench", &json, &markdown)
          .map_err(|err| format!("write {}: {err}", cli.out))?;
        progress(&format!("wrote {json_path} and {md_path}"));
        if cli.json {
          json_li.push(("clickbench", json));
        } else {
          write!(stdout, "{markdown}").map_err(|err| format!("stdout: {err}"))?;
        }
        failed |= !report.passed();
      }
    }
  }
  if cli.json {
    write_json_object(&mut stdout, &json_li).map_err(|err| format!("stdout: {err}"))?;
  }
  stdout.flush().map_err(|err| format!("stdout: {err}"))?;
  if failed {
    return Err(String::from("analytical benchmark assertions failed"));
  }
  Ok(())
}

/// One section report.
enum Report {
  /// TPC-H report.
  Tpch(TpchReport),
  /// ClickBench report.
  ClickBench(clickbench::ClickBenchReport),
}

/// Confirms both endpoints accept a TCP connection before any process starts.
fn validate_endpoint(host: &str, port: u16) -> Result<(), String> {
  let address_li = (host, port)
    .to_socket_addrs()
    .map_err(|err| format!("resolve {host}:{port}: {err}"))?;
  let mut last_error = None;
  for address in address_li {
    match TcpStream::connect_timeout(&address, Duration::from_millis(500)) {
      Ok(_) => return Ok(()),
      Err(error) => last_error = Some(error),
    }
  }
  Err(format!(
    "{host}:{port} is not reachable: {}",
    last_error.map_or_else(|| String::from("no address"), |err| err.to_string())
  ))
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = BufWriter::new(io::stderr());
      let _ = writeln!(out, "analytic: {message}");
      let _ = out.flush();
      ExitCode::FAILURE
    }
  }
}
