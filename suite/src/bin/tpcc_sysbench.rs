//! Live comparative TPC-C and sysbench runner for `anydbd` and `tidb-server`.
//!
//! ```text
//! cargo run -p anydb_bench --bin tpcc_sysbench -- --smoke
//! cargo run -p anydb_bench --bin tpcc_sysbench -- --out target/tpcc-sysbench
//! cargo run -p anydb_bench --bin tpcc_sysbench -- \
//!   --anydbd-cmd '../anydb/target/release/anydbd -c anydb.nt' \
//!   --tidb-cmd '../tidb/bin/tidb-server -P 14000'
//! ```
//!
//! Both servers must already listen on their configured ports, or be supplied
//! as `--anydbd-cmd` / `--tidb-cmd`. The runner owns the children it starts,
//! stops them before it exits, and removes its temporary directory unless
//! `--keep` is set. Each section writes `<out>-tpcc.{json,md}` and
//! `<out>-sysbench.{json,md}`.

use std::{
  env, fs,
  io::{self, Write},
  net::{TcpStream, ToSocketAddrs},
  path::{Path, PathBuf},
  process::ExitCode,
  time::{Duration, Instant},
};

use anydb_bench::{
  sysbench::{
    DEFAULT_SYSBENCH_SRC, Phase as SysPhase, SysConfig, SysInvocation, SysParam, SysPlan,
    SysReport, SysSample, SysStat, SysWorkload, failure_line_li as sys_failure_line_li,
  },
  target::Target,
  tpcc::{
    DEFAULT_GO_TPC_SRC, Phase as TpccPhase, TpccCheck, TpccConfig, TpccInvocation, TpccMeasurement,
    TpccParam, TpccPlan, TpccReport, TpccSample, build_go_tpc_arg_li, check::failure_line_li,
  },
  work_dir::WorkDir,
};
use hio::{
  Runtime, RuntimeBuilder,
  proc::{ProcSignal, ProcSpawnDriver, SpawnOpt, StdioMode},
  time::{sleep, timeout},
  watch::{ProcExitStatus, wait_proc_exit},
};
use hio_trait::PathView;

/// How long a spawned server may take to accept connections.
const SERVER_READY_TIMEOUT: Duration = Duration::from_secs(120);
/// Poll interval while waiting for a server port.
const SERVER_POLL_INTERVAL: Duration = Duration::from_millis(200);
/// Connect timeout of one readiness probe.
const PROBE_TIMEOUT: Duration = Duration::from_millis(200);
/// Grace period between `SIGTERM` and `SIGKILL` on a child.
const STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Grace period after a build command.
const BUILD_TIMEOUT: Duration = Duration::from_secs(3_600);
/// Default report base path.
const DEFAULT_OUT: &str = "target/tpcc-sysbench-report";
/// Shell wrapper that captures both standard streams of one child.
const CAPTURE_SCRIPT: &str = "out=$1; shift; exec \"$@\" >\"$out\" 2>&1";
/// Usage message printed on `-h` / `--help`.
const USAGE: &str = "\
Usage: tpcc_sysbench [OPTIONS]

Compare live anydbd (PostgreSQL wire, 5432) against tidb-server (MySQL wire, 14000)
using identical go-tpc v1.0.12 TPC-C and sysbench 1.0.20 OLTP workloads.

Options:
  -h, --help                 Show this help message and exit
      --build-go-tpc         Build ../ref/bench/go_tpc into --go-tpc (default bin/go-tpc)
      --build-sysbench       Build ../ref/bench/sysbench with docker/build_sysbench.sh
      --smoke                Use fast smoke sizing
      --keep                 Keep the temporary transcript directory on exit
      --out <base>           Output path base (default target/tpcc-sysbench-report)
      --work-dir <dir>       Explicit non-existent directory for raw transcripts
      --skip-tpcc            Skip the go-tpc TPC-C section
      --skip-sysbench        Skip the sysbench section
      --go-tpc <path>        go-tpc binary path (default bin/go-tpc)
      --sysbench <path>      sysbench binary path (default bin/sysbench)
      --sysbench-lua-dir <dir>  Bundled oltp_*.lua directory
      --warehouses <list>    Strictly ascending TPC-C warehouse counts (default 1,10)
      --threads <list>       Strictly ascending thread counts (default 8,16,32)
      --warmup <sec>         Warm-up seconds discarded before measurement
      --time <sec>           Measured seconds per invocation
      --load-threads <n>     TPC-C and sysbench load concurrency
      --tables <n>           sysbench sbtest table count (default 1)
      --table-size <n>       sysbench rows per table (default 1000000)
      --sysbench-workloads <list>  oltp_read_write,oltp_point_select
      --host <host>          Shared server host (default 127.0.0.1)
      --db <name>            Override database name for both targets
      --user <name>          Override login user for both targets
      --password <pass>      Override login password for both targets
      --anydb-port <port>    anydbd wire port (default 5432)
      --anydb-db <name>      anydbd database name (default anydb)
      --anydb-user <name>    anydbd login user (default anydb)
      --anydb-password <pw>  anydbd login password (default secret)
      --tidb-port <port>     tidb-server wire port (default 14000)
      --tidb-db <name>       tidb-server database name (default test)
      --tidb-user <name>     tidb-server login user (default root)
      --tidb-password <pw>   tidb-server login password (default empty)
      --anydbd-cmd <cmd>     Spawn and stop anydbd around the run
      --tidb-cmd <cmd>       Spawn and stop tidb-server around the run
";

/// One server command supplied by the operator.
struct ServerCmd {
  /// Server started by this command.
  target: Target,
  /// Shell command line executed through `sh -c "exec ..."`.
  cmd: String,
}

/// One child process owned by the runner.
struct ServerProc {
  /// Server of this process.
  target: Target,
  /// Operating-system process id.
  pid: u32,
}

/// Top-level command action parsed from CLI flags.
enum CliAction {
  /// Print usage text and exit zero.
  Help,
  /// Compile `go-tpc` from `../ref/bench/go_tpc` into `out_bin`.
  BuildGoTpc {
    /// Upstream `go-tpc` source directory.
    src_dir: PathBuf,
    /// Output binary path.
    out_bin: PathBuf,
  },
  /// Build `sysbench` from `../ref/bench/sysbench` into `out_bin`.
  BuildSysbench {
    /// Output binary path.
    out_bin: PathBuf,
  },
  /// Execute the live comparative benchmark.
  Run(Box<Cli>),
}

/// Parsed command line.
struct Cli {
  /// Keep the temporary work directory.
  keep: bool,
  /// Report path base; `.json` and `.md` files are derived from it.
  out: String,
  /// Explicit work directory instead of a random temporary one.
  work_dir: Option<PathBuf>,
  /// Whether the TPC-C section runs.
  run_tpcc: bool,
  /// Whether the sysbench section runs.
  run_sysbench: bool,
  /// Shared TPC-C configuration.
  tpcc: TpccConfig,
  /// Shared sysbench configuration.
  sys: SysConfig,
  /// Compared sysbench workloads.
  sys_workload_li: Vec<SysWorkload>,
  /// Server commands to start and stop.
  server_cmd_li: Vec<ServerCmd>,
}

/// Result of one spawned benchmark process.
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

/// Parses the command line, returning early for `--help` and build actions.
fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  if raw_li.iter().any(|arg| arg == "-h" || arg == "--help") {
    return Ok(CliAction::Help);
  }
  let smoke = raw_li.iter().any(|arg| arg == "--smoke");
  let build_tpcc = raw_li.iter().any(|arg| arg == "--build-go-tpc");
  let build_sys = raw_li.iter().any(|arg| arg == "--build-sysbench");
  let mut cli = Cli {
    keep: false,
    out: String::from(DEFAULT_OUT),
    work_dir: None,
    run_tpcc: !raw_li.iter().any(|arg| arg == "--skip-tpcc"),
    run_sysbench: !raw_li.iter().any(|arg| arg == "--skip-sysbench"),
    tpcc: if smoke {
      TpccConfig::smoke()
    } else {
      TpccConfig::full()
    },
    sys: if smoke {
      SysConfig::smoke()
    } else {
      SysConfig::full()
    },
    sys_workload_li: SysWorkload::LIST.to_vec(),
    server_cmd_li: Vec::new(),
  };
  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "--build-go-tpc" | "--build-sysbench" | "--smoke" | "--skip-tpcc" | "--skip-sysbench" => {}
      "--keep" => cli.keep = true,
      "--out" => cli.out = take_value(&raw_li, &mut idx, arg)?,
      "--work-dir" => cli.work_dir = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?)),
      "--go-tpc" => cli.tpcc.go_tpc = PathBuf::from(take_value(&raw_li, &mut idx, arg)?),
      "--sysbench" => cli.sys.sysbench = PathBuf::from(take_value(&raw_li, &mut idx, arg)?),
      "--sysbench-lua-dir" => {
        cli.sys.lua_dir = PathBuf::from(take_value(&raw_li, &mut idx, arg)?);
      }
      "--warehouses" => {
        cli.tpcc.warehouse_li = parse_u32_li(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--threads" => {
        let thread_li = parse_u32_li(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.thread_li = thread_li.clone();
        cli.sys.thread_li = thread_li;
      }
      "--warmup" => {
        let warmup_s = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.warmup_s = warmup_s;
        cli.sys.warmup_s = warmup_s;
      }
      "--time" => {
        let run_s = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.run_s = run_s;
        cli.sys.run_s = run_s;
      }
      "--load-threads" => {
        let load_thread_cnt = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.load_thread_cnt = load_thread_cnt;
        cli.sys.load_thread_cnt = load_thread_cnt;
      }
      "--tables" => {
        cli.sys.table_cnt = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--table-size" => {
        cli.sys.table_size = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--sysbench-workloads" => {
        cli.sys_workload_li = parse_sys_workload_li(&take_value(&raw_li, &mut idx, arg)?)?;
      }
      "--host" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.host = value.clone();
        cli.sys.host = value;
      }
      "--db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_db = value.clone();
        cli.tpcc.tidb_db = value.clone();
        cli.sys.anydb_db = value.clone();
        cli.sys.tidb_db = value;
      }
      "--user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_user = value.clone();
        cli.tpcc.tidb_user = value.clone();
        cli.sys.anydb_user = value.clone();
        cli.sys.tidb_user = value;
      }
      "--password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_password = value.clone();
        cli.tpcc.tidb_password = value.clone();
        cli.sys.anydb_password = value.clone();
        cli.sys.tidb_password = value;
      }
      "--anydb-port" => {
        let port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.anydb_port = port;
        cli.sys.anydb_port = port;
      }
      "--tidb-port" => {
        let port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.tidb_port = port;
        cli.sys.tidb_port = port;
      }
      "--anydb-db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_db = value.clone();
        cli.sys.anydb_db = value;
      }
      "--anydb-user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_user = value.clone();
        cli.sys.anydb_user = value;
      }
      "--anydb-password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_password = value.clone();
        cli.sys.anydb_password = value;
      }
      "--tidb-db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.tidb_db = value.clone();
        cli.sys.tidb_db = value;
      }
      "--tidb-user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.tidb_user = value.clone();
        cli.sys.tidb_user = value;
      }
      "--tidb-password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.tidb_password = value.clone();
        cli.sys.tidb_password = value;
      }
      "--anydbd-cmd" => cli.server_cmd_li.push(ServerCmd {
        target: Target::AnyDb,
        cmd: take_value(&raw_li, &mut idx, arg)?,
      }),
      "--tidb-cmd" => cli.server_cmd_li.push(ServerCmd {
        target: Target::TiDb,
        cmd: take_value(&raw_li, &mut idx, arg)?,
      }),
      // Cargo and libtest flags carry no meaning for the runner.
      _ => {}
    }
    idx += 1;
  }
  if build_tpcc {
    return Ok(CliAction::BuildGoTpc {
      src_dir: PathBuf::from(DEFAULT_GO_TPC_SRC),
      out_bin: cli.tpcc.go_tpc,
    });
  }
  if build_sys {
    return Ok(CliAction::BuildSysbench {
      out_bin: cli.sys.sysbench,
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

/// Parses a comma-separated unsigned 32-bit list.
fn parse_u32_li(text: &str, flag: &str) -> Result<Vec<u32>, String> {
  let mut value_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    value_li.push(parse_u32(part, flag)?);
  }
  if value_li.is_empty() {
    return Err(format!("{flag} must name at least one value"));
  }
  Ok(value_li)
}

/// Parses a comma-separated sysbench workload list.
fn parse_sys_workload_li(text: &str) -> Result<Vec<SysWorkload>, String> {
  let mut workload_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    workload_li
      .push(SysWorkload::parse(part).ok_or_else(|| format!("unknown sysbench workload {part}"))?);
  }
  if workload_li.is_empty() {
    return Err(String::from(
      "--sysbench-workloads must name at least one workload",
    ));
  }
  Ok(workload_li)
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

/// Spawns one child through the `hio` process contract.
fn spawn(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  stdout: StdioMode,
  stderr: StdioMode,
  env_li: &[(String, String)],
) -> Result<u32, String> {
  let view_li: Vec<PathView<'_>> = arg_li
    .iter()
    .map(|arg| PathView::new(arg.as_bytes()))
    .collect();
  let env_view_li: Vec<(PathView<'_>, PathView<'_>)> = env_li
    .iter()
    .map(|(key, value)| {
      (
        PathView::new(key.as_bytes()),
        PathView::new(value.as_bytes()),
      )
    })
    .collect();
  let opt = SpawnOpt::new()
    .with_arg_li(&view_li)
    .with_env_li(&env_view_li)
    .with_stdin(StdioMode::Null)
    .with_stdout(stdout)
    .with_stderr(stderr);
  rt.driver()
    .proc_spawn(PathView::from(program), &opt, &[])
    .map(|spawned| spawned.pid)
    .map_err(|err| format!("spawn {}: {err}", program.display()))
}

/// Runs one benchmark process and reads its combined transcript.
async fn run_capture(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  out_path: &Path,
  env_li: &[(String, String)],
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
    env_li,
  )?;
  let status = wait_proc_exit(pid)
    .await
    .map_err(|err| format!("wait {}: {err}", program.display()))?;
  let text = fs::read_to_string(out_path).unwrap_or_default();
  Ok(ProcOutcome { status, text })
}

/// Starts a server command as `sh -c "exec ..."`, so the pid is the server.
fn spawn_server(rt: &Runtime, cmd: &str) -> Result<u32, String> {
  let arg_li = [String::from("-c"), format!("exec {cmd}")];
  spawn(
    rt,
    Path::new("sh"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
    &[],
  )
}

/// Waits until `host:port` accepts a TCP connection.
async fn wait_ready(host: &str, port: u16, pid: u32) -> Result<(), String> {
  let started = Instant::now();
  loop {
    if (host, port).to_socket_addrs().is_ok_and(|addr_li| {
      addr_li
        .into_iter()
        .any(|addr| TcpStream::connect_timeout(&addr, PROBE_TIMEOUT).is_ok())
    }) {
      return Ok(());
    }
    if started.elapsed() >= SERVER_READY_TIMEOUT {
      return Err(format!(
        "server {host}:{port} (pid {pid}) did not accept connections"
      ));
    }
    sleep(SERVER_POLL_INTERVAL).await;
  }
}

/// Starts every configured server and waits for its port.
async fn server_start(
  rt: &Runtime,
  cmd_li: &[ServerCmd],
  cli: &Cli,
  out_li: &mut Vec<ServerProc>,
) -> Result<(), String> {
  for cmd in cmd_li {
    let pid = spawn_server(rt, &cmd.cmd)?;
    out_li.push(ServerProc {
      target: cmd.target,
      pid,
    });
    let port = match cmd.target {
      Target::AnyDb => cli.tpcc.anydb_port,
      Target::TiDb => cli.tpcc.tidb_port,
    };
    wait_ready(&cli.tpcc.host, port, pid).await?;
  }
  Ok(())
}

/// Stops every server this run started.
async fn server_stop(rt: &Runtime, server_li: &[ServerProc]) {
  for server in server_li {
    progress(&format!("stopping {}", server.target.name()));
    let _ = rt.driver().proc_kill(server.pid, ProcSignal::Terminate);
  }
  for server in server_li {
    if timeout(STOP_TIMEOUT, wait_proc_exit(server.pid))
      .await
      .is_err()
    {
      let _ = rt.driver().proc_kill(server.pid, ProcSignal::Kill);
      let _ = timeout(Duration::from_secs(2), wait_proc_exit(server.pid)).await;
    }
  }
}

/// Confirms the binaries and sysbench Lua scripts exist before any process
/// starts.
fn validate_input(tpcc_plan: Option<&TpccPlan>, sys_plan: Option<&SysPlan>) -> Result<(), String> {
  if let Some(plan) = tpcc_plan {
    let program = &plan.config().go_tpc;
    if !program.is_file() {
      return Err(format!(
        "go-tpc {} not found; build it with `docker/build_go_tpc.sh` or `--build-go-tpc`",
        program.display()
      ));
    }
  }
  if let Some(plan) = sys_plan {
    let config = plan.config();
    if !config.sysbench.is_file() {
      return Err(format!(
        "sysbench {} not found; build it with `docker/build_sysbench.sh` or `--build-sysbench`",
        config.sysbench.display()
      ));
    }
    for &workload in plan.workload_li() {
      let path = config.lua_dir.join(format!("{}.lua", workload.name()));
      if !path.is_file() {
        return Err(format!(
          "sysbench workload file {} not found; pass --sysbench-lua-dir",
          path.display()
        ));
      }
    }
  }
  Ok(())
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
  run_build(rt, Path::new("go"), &arg_li, &[]).await?;
  progress(&format!("built {}", abs_out.display()));
  Ok(())
}

/// Builds `sysbench` into `out_bin` through the repository build script.
async fn build_sysbench(rt: &Runtime, out_bin: &Path) -> Result<(), String> {
  let script = Path::new("docker/build_sysbench.sh");
  if !script.is_file() {
    return Err(String::from(
      "docker/build_sysbench.sh not found; run the runner from the bench directory",
    ));
  }
  let abs_out = absolute_path(out_bin)?;
  let env_li = [(
    String::from("SYSBENCH_BIN"),
    abs_out.to_string_lossy().into_owned(),
  )];
  progress(&format!(
    "building {} -> {}",
    DEFAULT_SYSBENCH_SRC,
    abs_out.display()
  ));
  let arg_li = vec![script.to_string_lossy().into_owned()];
  run_build(rt, Path::new("bash"), &arg_li, &env_li).await?;
  progress(&format!("built {}", abs_out.display()));
  Ok(())
}

/// Runs one build command and requires a clean exit.
async fn run_build(
  rt: &Runtime,
  program: &Path,
  arg_li: &[String],
  env_li: &[(String, String)],
) -> Result<(), String> {
  let pid = spawn(
    rt,
    program,
    arg_li,
    StdioMode::Inherit,
    StdioMode::Inherit,
    env_li,
  )?;
  match timeout(BUILD_TIMEOUT, wait_proc_exit(pid)).await {
    Ok(Ok(ProcExitStatus::Exited(0))) => Ok(()),
    Ok(Ok(ProcExitStatus::Exited(code))) => {
      Err(format!("{} exited with {code}", program.display()))
    }
    Ok(Ok(ProcExitStatus::Signaled(signal))) => {
      Err(format!("{} killed by signal {signal}", program.display()))
    }
    Ok(Err(err)) => Err(format!("{} wait: {err}", program.display())),
    Err(_) => Err(format!("{} did not finish", program.display())),
  }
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

/// Runs one TPC-C section and returns its report.
async fn run_tpcc(rt: &Runtime, plan: &TpccPlan, work_dir: &WorkDir) -> Result<TpccReport, String> {
  let config = plan.config();
  let mut report = TpccReport::new(config.warehouse_li.clone(), config.warmup_s, config.run_s);
  let parity_err = plan.verify_pair_parity().err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "warehouse_li={:?}, thread_li={:?}, warmup_s={}, run_s={}",
          config.warehouse_li, config.thread_li, config.warmup_s, config.run_s
        )
      },
      |err| err.to_string(),
    ),
  );
  let mut pending = None;
  for inv in plan.invocation_li() {
    let path = work_dir.file(&inv.file_name());
    let outcome = run_capture(rt, &config.go_tpc, &inv.arg_li, &path, &[]).await?;
    match inv.phase {
      TpccPhase::Cleanup => {}
      TpccPhase::Prepare => {
        require_clean(&outcome, &inv)?;
        require_no_failure(&outcome, &inv)?;
      }
      // A warm-up transaction error is recorded by the measured run below;
      // only a failed process aborts the pair.
      TpccPhase::WarmUp => {
        require_clean(&outcome, &inv)?;
      }
      TpccPhase::Run => {
        require_clean(&outcome, &inv)?;
        let measurement = TpccMeasurement::parse(&outcome.text)
          .map_err(|err| format!("parse {}: {err}", path.display()))?;
        let sample = TpccSample::new(
          inv.target,
          inv.warehouse_cnt,
          inv.thread_cnt,
          path.display().to_string(),
          measurement,
        )
        .with_param(TpccParam {
          warehouse_cnt: inv.warehouse_cnt,
          thread_cnt: inv.thread_cnt,
          warmup_s: config.warmup_s,
          run_s: config.run_s,
        });
        if inv.target == Target::AnyDb {
          pending = Some(sample);
        } else {
          let anydb = pending
            .take()
            .ok_or_else(|| String::from("tidb-server run arrived without an anydbd pair"))?;
          report
            .push_pair(anydb, sample)
            .map_err(|err| err.to_string())?;
        }
      }
      TpccPhase::Check => {
        let check = TpccCheck::parse(&outcome.text, "", inv.warehouse_cnt);
        report.check(
          "tpcc_check",
          outcome.clean() && check.passed(),
          format!(
            "{} {}W: {}, process {}",
            inv.target.name(),
            inv.warehouse_cnt,
            check.detail(),
            outcome.status_text()
          ),
        );
      }
    }
  }
  let expected = config.warehouse_li.len() * config.thread_li.len();
  report.check(
    "pair_coverage",
    report.pair_cnt() == expected,
    format!("{} of {expected} pairs", report.pair_cnt()),
  );
  let expected_check = config.warehouse_li.len() * Target::LIST.len();
  let check_cnt = report
    .check_li
    .iter()
    .filter(|check| check.name == "tpcc_check")
    .count();
  report.check(
    "check_coverage",
    check_cnt == expected_check,
    format!("{check_cnt} of {expected_check} strict checks"),
  );
  Ok(report)
}

/// Requires a benchmark process to exit zero.
fn require_clean(outcome: &ProcOutcome, inv: &TpccInvocation) -> Result<(), String> {
  if outcome.clean() {
    Ok(())
  } else {
    Err(format!(
      "go-tpc {} {}W {}T {}",
      inv.phase.name(),
      inv.warehouse_cnt,
      inv.thread_cnt,
      outcome.status_text()
    ))
  }
}

/// Rejects a clean exit whose transcript reports a failed or panicked step.
fn require_no_failure(outcome: &ProcOutcome, inv: &TpccInvocation) -> Result<(), String> {
  let failure_li = failure_line_li(&outcome.text);
  if let Some(first) = failure_li.first() {
    return Err(format!(
      "go-tpc {} {}W {}T: {first}",
      inv.phase.name(),
      inv.warehouse_cnt,
      inv.thread_cnt
    ));
  }
  Ok(())
}

/// Runs one sysbench section and returns its report.
async fn run_sysbench(
  rt: &Runtime,
  plan: &SysPlan,
  work_dir: &WorkDir,
) -> Result<SysReport, String> {
  let config = plan.config();
  let mut report = SysReport::new(
    config.table_cnt,
    config.table_size,
    config.warmup_s,
    config.run_s,
  );
  let parity_err = plan.verify_pair_parity().err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "table_cnt={}, table_size={}, thread_li={:?}, warmup_s={}, run_s={}",
          config.table_cnt, config.table_size, config.thread_li, config.warmup_s, config.run_s
        )
      },
      |err| err.to_string(),
    ),
  );
  let lua_path = format!("{}/?.lua;;", config.lua_dir.to_string_lossy());
  let env_li = [(String::from("LUA_PATH"), lua_path)];
  let mut pending = None;
  for inv in plan.invocation_li() {
    let path = work_dir.file(&inv.file_name());
    let outcome = run_capture(rt, &config.sysbench, &inv.arg_li, &path, &env_li).await?;
    match inv.phase {
      SysPhase::Cleanup => {}
      SysPhase::Prepare | SysPhase::WarmUp => {
        require_sys_clean(&outcome, &inv)?;
        require_sys_no_failure(&outcome, &inv)?;
      }
      SysPhase::Run => {
        require_sys_clean(&outcome, &inv)?;
        let stat = SysStat::parse(&outcome.text)
          .map_err(|err| format!("parse {}: {err}", path.display()))?;
        let sample = SysSample::new(
          inv.target,
          inv.workload,
          inv.thread_cnt,
          path.display().to_string(),
          stat,
        )
        .with_param(SysParam {
          table_cnt: config.table_cnt,
          table_size: config.table_size,
          warmup_s: config.warmup_s,
          run_s: config.run_s,
        });
        if inv.target == Target::AnyDb {
          pending = Some(sample);
        } else {
          let anydb = pending
            .take()
            .ok_or_else(|| String::from("tidb-server run arrived without an anydbd pair"))?;
          report
            .push_pair(anydb, sample)
            .map_err(|err| err.to_string())?;
        }
      }
    }
  }
  let expected = plan.workload_li().len() * config.thread_li.len();
  report.check(
    "pair_coverage",
    report.pair_cnt() == expected,
    format!("{} of {expected} pairs", report.pair_cnt()),
  );
  Ok(report)
}

/// Requires a sysbench process to exit zero.
fn require_sys_clean(outcome: &ProcOutcome, inv: &SysInvocation) -> Result<(), String> {
  if outcome.clean() {
    Ok(())
  } else {
    Err(format!(
      "sysbench {} {} {}T {}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt,
      outcome.status_text()
    ))
  }
}

/// Rejects a clean exit whose transcript reports a fatal error.
///
/// The ignored-error counter is only a failure when positive, and only the
/// `FATAL:`, `ALERT:` and `ERROR:` prefixes mark a genuine failure; a healthy
/// summary still prints `ignored errors: 0 (0.00 per sec.)`.
fn require_sys_no_failure(outcome: &ProcOutcome, inv: &SysInvocation) -> Result<(), String> {
  let failure_li = sys_failure_line_li(&outcome.text);
  if let Some(first) = failure_li.first() {
    return Err(format!(
      "sysbench {} {} {}T: {first}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt
    ));
  }
  Ok(())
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

/// Writes one JSON and Markdown projection pair.
fn write_report_pair(base: &str, suffix: &str, json: &str, markdown: &str) -> Result<(), String> {
  let json_path = format!("{base}-{suffix}.json");
  let md_path = format!("{base}-{suffix}.md");
  write_file(&json_path, json.as_bytes())?;
  write_file(&md_path, markdown.as_bytes())?;
  progress(&format!("wrote {json_path} and {md_path}"));
  Ok(())
}

/// Writes one file, creating its parent directory.
fn write_file(path: &str, data: &[u8]) -> Result<(), String> {
  if let Some(parent) = Path::new(path).parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  fs::write(path, data).map_err(|err| format!("write {path}: {err}"))
}

/// Writes one progress line to standard error.
fn progress(text: &str) {
  let _ = writeln!(io::stderr(), "[tpcc-sysbench] {text}");
}

/// Runs the harness and returns a process-level error message on failure.
fn real_main() -> Result<(), String> {
  match parse_cli()? {
    CliAction::Help => {
      let mut out = io::stdout().lock();
      write!(out, "{USAGE}").map_err(|err| format!("stdout: {err}"))?;
      out.flush().map_err(|err| format!("stdout: {err}"))?;
      Ok(())
    }
    CliAction::BuildGoTpc { src_dir, out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(build_go_tpc(&rt, &src_dir, &out_bin))
    }
    CliAction::BuildSysbench { out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(build_sysbench(&rt, &out_bin))
    }
    CliAction::Run(cli) => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(run_cli(&rt, *cli))
    }
  }
}

/// Runs one comparison session on the supplied runtime.
async fn run_cli(rt: &Runtime, cli: Cli) -> Result<(), String> {
  let tpcc_plan = if cli.run_tpcc {
    Some(TpccPlan::new(cli.tpcc.clone()).map_err(|err| err.to_string())?)
  } else {
    None
  };
  let sys_plan = if cli.run_sysbench {
    Some(SysPlan::new(cli.sys.clone(), cli.sys_workload_li.clone()).map_err(|err| err.to_string())?)
  } else {
    None
  };
  validate_input(tpcc_plan.as_ref(), sys_plan.as_ref())?;
  let mut work_dir = match &cli.work_dir {
    Some(path) => WorkDir::at(path.clone()),
    None => WorkDir::create(&env::temp_dir(), "anydb-tpcc-sysbench"),
  }
  .map_err(|err| err.to_string())?;
  if cli.keep {
    work_dir.keep();
  }

  let mut server_li = Vec::new();
  if let Err(err) = server_start(rt, &cli.server_cmd_li, &cli, &mut server_li).await {
    server_stop(rt, &server_li).await;
    return Err(err);
  }

  let base = report_base(&cli.out);
  let result = run_compare(rt, tpcc_plan.as_ref(), sys_plan.as_ref(), &work_dir, &base).await;
  server_stop(rt, &server_li).await;
  let failed = result?;

  if cli.keep {
    progress(&format!("kept work dir {}", work_dir.path().display()));
  } else {
    work_dir.finish().map_err(|err| err.to_string())?;
  }
  if failed {
    return Err(String::from(
      "TPC-C or sysbench comparison assertions failed",
    ));
  }
  Ok(())
}

/// Runs every enabled section and persists its reports.
///
/// Returns whether any assertion failed. Server cleanup is the caller's
/// responsibility so a write or parse error cannot leak a spawned process.
async fn run_compare(
  rt: &Runtime,
  tpcc_plan: Option<&TpccPlan>,
  sys_plan: Option<&SysPlan>,
  work_dir: &WorkDir,
  base: &str,
) -> Result<bool, String> {
  let mut failed = false;
  if let Some(plan) = tpcc_plan {
    let report = run_tpcc(rt, plan, work_dir).await?;
    let json = report.to_json().map_err(|err| err.to_string())?;
    write_report_pair(base, "tpcc", &json, &report.to_markdown())?;
    write_stdout(&report.to_markdown())?;
    failed |= !report.passed();
  }
  if let Some(plan) = sys_plan {
    let report = run_sysbench(rt, plan, work_dir).await?;
    let json = report.to_json().map_err(|err| err.to_string())?;
    write_report_pair(base, "sysbench", &json, &report.to_markdown())?;
    write_stdout(&report.to_markdown())?;
    failed |= !report.passed();
  }
  Ok(failed)
}

/// Writes one report to standard output.
fn write_stdout(markdown: &str) -> Result<(), String> {
  let mut out = io::stdout().lock();
  write!(out, "{markdown}").map_err(|err| format!("stdout: {err}"))?;
  out.flush().map_err(|err| format!("stdout: {err}"))
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = io::stderr();
      let _ = writeln!(out, "tpcc_sysbench: {message}");
      ExitCode::FAILURE
    }
  }
}
