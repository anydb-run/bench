//! Live comparative `go-ycsb` runner for `anydbd` and `tidb-server`.
//!
//! ```text
//! cargo run -p anydb_bench --bin ycsb -- --smoke
//! cargo run -p anydb_bench --bin ycsb -- --out target/ycsb --keep
//! cargo run -p anydb_bench --bin ycsb -- \
//!   --anydbd-cmd '../anydb/target/release/anydbd -c anydb.nt' --flamegraph anydbd
//! ```
//!
//! Both servers must already listen on their configured ports, or be supplied
//! as `--anydbd-cmd` / `--tidb-cmd`. The runner owns the children it starts,
//! stops them before it exits, and removes its temporary directory unless
//! `--keep` is set. `--flamegraph` records the selected server with
//! `perf record -p <pid>` around every measured run and keeps the profiles next
//! to the report.

use std::{
  env, fs,
  io::{self, Write},
  net::{TcpStream, ToSocketAddrs},
  path::{Path, PathBuf},
  process::ExitCode,
  time::{Duration, Instant},
};

use anydb_bench::ycsb::{
  Invocation, Measurement, Phase, Plan, RunParam, Sample, Target, WorkDir, Workload, YcsbConfig,
  YcsbReport, build_go_ycsb_arg_li,
  plan::{DEFAULT_GO_YCSB, DEFAULT_GO_YCSB_SRC},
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
/// Grace period for `perf` to flush after `SIGINT`.
const PERF_STOP_TIMEOUT: Duration = Duration::from_secs(10);
/// Sampling frequency passed to `perf record`.
const PERF_SAMPLE_HZ: &str = "99";
/// Usage message printed on `-h` / `--help`.
const USAGE: &str = "\
Usage: ycsb [OPTIONS]

Compare live anydbd (PostgreSQL wire, 5432) against tidb-server (MySQL wire, 14000)
using identical go-ycsb v1.0.3 workloads on a shared TiKV 9 / PD cluster.

Options:
  -h, --help                 Show this help message and exit
      --build-go-ycsb        Build ../ref/bench/go_ycsb into --go-ycsb (default bin/go-ycsb)
      --smoke                Use fast smoke sizing (10k rows, 20k ops, 1s warm-up, 8 threads)
      --keep                 Keep the temporary measurement directory on exit
      --out <base>           Output path base for <base>.json and <base>.md (default target/ycsb-report)
      --work-dir <dir>       Explicit non-existent directory for raw go-ycsb outputs
      --go-ycsb <path>       go-ycsb binary path (default bin/go-ycsb)
      --workload-dir <dir>   Workload directory (default ../ref/bench/go_ycsb/workloads)
      --workloads <list>     Comma-separated subset of A,B,C,F (default A,B,C,F)
      --threads <list>       Strictly ascending thread counts in 8..=32 (default 8,16,32)
      --recordcount <n>      Rows loaded per workload
      --operationcount <n>   Measured operations per invocation
      --warmup <sec>         Warm-up seconds excluded from histograms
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
      --table <name>         Benchmark table name (default usertable)
      --anydbd-cmd <cmd>     Spawn and stop anydbd around the run
      --tidb-cmd <cmd>       Spawn and stop tidb-server around the run
      --anydbd-pid <pid>     Existing anydbd PID for --flamegraph
      --tidb-pid <pid>       Existing tidb-server PID for --flamegraph
      --flamegraph <mode>    off, anydbd, tidb, or both (default off)
";

/// Server selected by `--flamegraph`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FlameMode {
  /// No profiling.
  Off,
  /// Profile `anydbd` only.
  AnyDb,
  /// Profile `tidb-server` only.
  TiDb,
  /// Profile both servers.
  Both,
}

impl FlameMode {
  /// Parses the command-line spelling.
  fn parse(text: &str) -> Option<Self> {
    match text {
      "off" | "none" => Some(Self::Off),
      "anydbd" | "anydb" => Some(Self::AnyDb),
      "tidb" | "tidb-server" => Some(Self::TiDb),
      "both" => Some(Self::Both),
      _ => None,
    }
  }

  /// Whether this mode profiles `target`.
  fn covers(self, target: Target) -> bool {
    match self {
      Self::Off => false,
      Self::AnyDb => target == Target::AnyDb,
      Self::TiDb => target == Target::TiDb,
      Self::Both => true,
    }
  }
}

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
  /// Compile `go-ycsb` from `../ref/bench/go_ycsb` into `out_bin`.
  BuildGoYcsb {
    /// Upstream `go-ycsb` source directory.
    src_dir: PathBuf,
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
  /// Report path base; `.json` and `.md` are appended.
  out: String,
  /// Explicit work directory instead of a random temporary one.
  work_dir: Option<PathBuf>,
  /// Shared workload configuration.
  config: YcsbConfig,
  /// Compared workloads.
  workload_li: Vec<Workload>,
  /// Server commands to start and stop.
  server_cmd_li: Vec<ServerCmd>,
  /// Already running server processes to profile, never stopped by the runner.
  server_pid_li: Vec<(Target, u32)>,
  /// Profiling selection.
  flame: FlameMode,
}

/// Execution context shared by every measured invocation.
struct RunCtx<'a> {
  /// Active runtime.
  rt: &'a Runtime,
  /// Validated plan.
  plan: &'a Plan,
  /// Temporary measurement directory.
  work_dir: &'a WorkDir,
  /// Profiling selection.
  flame: FlameMode,
  /// Directory that receives `perf.data` files.
  perf_dir: &'a Path,
  /// Server pid per target, whether spawned or external.
  server_pid_li: &'a [(Target, u32)],
}

impl RunCtx<'_> {
  /// Runs one schema load and verifies the row count.
  async fn run_load(&self, inv: &Invocation) -> Result<(), String> {
    progress(&format!(
      "load {} {}",
      inv.workload.name(),
      inv.target.name()
    ));
    run_go_ycsb(self.rt, &self.plan.config().go_ycsb, inv).await?;
    let path = self.work_dir.file(&inv.file_name());
    let text = fs::read_to_string(&path)
      .map_err(|err| format!("read load measurement {}: {err}", path.display()))?;
    let measurement = Measurement::parse(&text).map_err(|err| err.to_string())?;
    let total = measurement
      .required_total()
      .map_err(|err| err.to_string())?;
    let expected = self.plan.config().record_cnt;
    if total.count != expected {
      return Err(format!(
        "load {} {} inserted {} rows, expected {expected}",
        inv.workload.name(),
        inv.target.name(),
        total.count
      ));
    }
    let error_cnt = measurement.error_li().count();
    if error_cnt > 0 {
      return Err(format!(
        "load {} {} recorded {error_cnt} failed inserts",
        inv.workload.name(),
        inv.target.name()
      ));
    }
    Ok(())
  }

  /// Runs one measured invocation and parses its HDR percentiles.
  async fn run_measured(&self, inv: &Invocation) -> Result<Sample, String> {
    progress(&format!(
      "run {} {}T {}",
      inv.workload.name(),
      inv.thread_cnt,
      inv.target.name()
    ));
    let perf_pid = if self.flame.covers(inv.target) {
      let server_pid = self.server_pid(inv.target).ok_or_else(|| {
        format!(
          "--flamegraph needs a running {} pid; pass --anydbd-pid/--tidb-pid or the matching --anydbd-cmd/--tidb-cmd",
          inv.target.name()
        )
      })?;
      fs::create_dir_all(self.perf_dir)
        .map_err(|err| format!("perf dir {}: {err}", self.perf_dir.display()))?;
      let data_path = self.perf_dir.join(perf_file_name(inv));
      Some(perf_start(self.rt, server_pid, &data_path)?)
    } else {
      None
    };
    let run_result = run_go_ycsb(self.rt, &self.plan.config().go_ycsb, inv).await;
    let stop_result = match perf_pid {
      Some(pid) => perf_stop(self.rt, pid).await,
      None => Ok(()),
    };
    run_result?;
    stop_result?;
    let path = self.work_dir.file(&inv.file_name());
    let text = fs::read_to_string(&path)
      .map_err(|err| format!("read measurement {}: {err}", path.display()))?;
    let measurement = Measurement::parse(&text).map_err(|err| err.to_string())?;
    let config = self.plan.config();
    Sample::from_measurement(
      inv.target,
      inv.workload,
      inv.thread_cnt,
      path.display().to_string(),
      measurement,
    )
    .map(|sample| {
      sample.with_run_param(RunParam {
        record_cnt: config.record_cnt,
        op_cnt: config.op_cnt,
        warmup_s: config.warmup_s,
      })
    })
    .map_err(|err| err.to_string())
  }

  /// Pid of `target`, when the operator named or the runner started one.
  fn server_pid(&self, target: Target) -> Option<u32> {
    self
      .server_pid_li
      .iter()
      .find(|(named, _)| *named == target)
      .map(|(_, pid)| *pid)
  }
}

/// Parses the command line, returning early for `--help` or `--build-go-ycsb`.
fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  if raw_li.iter().any(|arg| arg == "-h" || arg == "--help") {
    return Ok(CliAction::Help);
  }
  let smoke = raw_li.iter().any(|arg| arg == "--smoke");
  let build_only = raw_li.iter().any(|arg| arg == "--build-go-ycsb");
  let mut cli = Cli {
    keep: false,
    out: String::from("target/ycsb-report"),
    work_dir: None,
    workload_li: Workload::LIST.to_vec(),
    server_cmd_li: Vec::new(),
    server_pid_li: Vec::new(),
    flame: FlameMode::Off,
    config: if smoke {
      YcsbConfig::smoke()
    } else {
      YcsbConfig::full()
    },
  };
  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "--build-go-ycsb" | "--smoke" => {}
      "--keep" => cli.keep = true,
      "--out" => cli.out = take_value(&raw_li, &mut idx, arg)?,
      "--work-dir" => cli.work_dir = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?)),
      "--go-ycsb" => cli.config.go_ycsb = PathBuf::from(take_value(&raw_li, &mut idx, arg)?),
      "--workload-dir" => {
        cli.config.workload_dir = PathBuf::from(take_value(&raw_li, &mut idx, arg)?);
      }
      "--workloads" => cli.workload_li = parse_workload_li(&take_value(&raw_li, &mut idx, arg)?)?,
      "--threads" => cli.config.thread_li = parse_thread_li(&take_value(&raw_li, &mut idx, arg)?)?,
      "--recordcount" => {
        cli.config.record_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--operationcount" => {
        cli.config.op_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--warmup" => cli.config.warmup_s = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--host" => cli.config.host = take_value(&raw_li, &mut idx, arg)?,
      "--db" => {
        let val = take_value(&raw_li, &mut idx, arg)?;
        cli.config.anydb_db = val.clone();
        cli.config.tidb_db = val;
      }
      "--user" => {
        let val = take_value(&raw_li, &mut idx, arg)?;
        cli.config.anydb_user = val.clone();
        cli.config.tidb_user = val;
      }
      "--password" => {
        let val = take_value(&raw_li, &mut idx, arg)?;
        cli.config.anydb_password = val.clone();
        cli.config.tidb_password = val;
      }
      "--anydb-db" => cli.config.anydb_db = take_value(&raw_li, &mut idx, arg)?,
      "--anydb-user" => cli.config.anydb_user = take_value(&raw_li, &mut idx, arg)?,
      "--anydb-password" => cli.config.anydb_password = take_value(&raw_li, &mut idx, arg)?,
      "--tidb-db" => cli.config.tidb_db = take_value(&raw_li, &mut idx, arg)?,
      "--tidb-user" => cli.config.tidb_user = take_value(&raw_li, &mut idx, arg)?,
      "--tidb-password" => cli.config.tidb_password = take_value(&raw_li, &mut idx, arg)?,
      "--table" => cli.config.table = take_value(&raw_li, &mut idx, arg)?,
      "--anydb-port" => {
        cli.config.anydb_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--tidb-port" => {
        cli.config.tidb_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--anydbd-cmd" => cli.server_cmd_li.push(ServerCmd {
        target: Target::AnyDb,
        cmd: take_value(&raw_li, &mut idx, arg)?,
      }),
      "--tidb-cmd" => cli.server_cmd_li.push(ServerCmd {
        target: Target::TiDb,
        cmd: take_value(&raw_li, &mut idx, arg)?,
      }),
      "--anydbd-pid" => cli.server_pid_li.push((
        Target::AnyDb,
        parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      )),
      "--tidb-pid" => cli.server_pid_li.push((
        Target::TiDb,
        parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      )),
      "--flamegraph" => {
        let text = take_value(&raw_li, &mut idx, arg)?;
        cli.flame = FlameMode::parse(&text)
          .ok_or_else(|| format!("{arg}: expected off, anydbd, tidb or both, got {text}"))?;
      }
      // Cargo and libtest flags carry no meaning for the runner.
      _ => {}
    }
    idx += 1;
  }
  if build_only {
    let out_bin = if cli.config.go_ycsb.as_os_str().is_empty() {
      PathBuf::from(DEFAULT_GO_YCSB)
    } else {
      cli.config.go_ycsb
    };
    return Ok(CliAction::BuildGoYcsb {
      src_dir: PathBuf::from(DEFAULT_GO_YCSB_SRC),
      out_bin,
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

/// Parses a comma-separated workload list.
fn parse_workload_li(text: &str) -> Result<Vec<Workload>, String> {
  let mut workload_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    workload_li.push(Workload::parse(part).ok_or_else(|| format!("unknown workload {part}"))?);
  }
  if workload_li.is_empty() {
    return Err(String::from("--workloads must name at least one workload"));
  }
  Ok(workload_li)
}

/// Parses a comma-separated thread list.
fn parse_thread_li(text: &str) -> Result<Vec<u32>, String> {
  let mut thread_li = Vec::new();
  for part in text.split(',') {
    let part = part.trim();
    if part.is_empty() {
      continue;
    }
    thread_li.push(parse_u32(part, "--threads")?);
  }
  if thread_li.is_empty() {
    return Err(String::from(
      "--threads must name at least one thread count",
    ));
  }
  Ok(thread_li)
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

/// Confirms the binary and every workload file exist before any process starts.
fn validate_input(plan: &Plan) -> Result<(), String> {
  let config = plan.config();
  if !config.go_ycsb.is_file() {
    return Err(format!(
      "go-ycsb {} not found; build it with `./docker/build_go_ycsb.sh` or `cargo run -p anydb_bench --bin ycsb -- --build-go-ycsb`",
      config.go_ycsb.display()
    ));
  }
  for &workload in plan.workload_li() {
    let path = config.workload_path(workload);
    if !path.is_file() {
      return Err(format!("workload file {} not found", path.display()));
    }
  }
  Ok(())
}

/// Compiles `go-ycsb` from `src_dir` into `out_bin`.
async fn build_go_ycsb(rt: &Runtime, src_dir: &Path, out_bin: &Path) -> Result<(), String> {
  let cwd = env::current_dir().map_err(|err| format!("cwd: {err}"))?;
  let abs_out = if out_bin.is_absolute() {
    out_bin.to_path_buf()
  } else {
    cwd.join(out_bin)
  };
  if let Some(parent) = abs_out.parent()
    && !parent.as_os_str().is_empty()
  {
    fs::create_dir_all(parent).map_err(|err| format!("mkdir {}: {err}", parent.display()))?;
  }
  let arg_li = build_go_ycsb_arg_li(src_dir, &abs_out);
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
  match wait_proc_exit(pid).await {
    Ok(ProcExitStatus::Exited(0)) => {
      progress(&format!("built {}", abs_out.display()));
      Ok(())
    }
    Ok(ProcExitStatus::Exited(code)) => Err(format!("go build exited with {code}")),
    Ok(ProcExitStatus::Signaled(signal)) => Err(format!("go build killed by signal {signal}")),
    Err(err) => Err(format!("go build wait: {err}")),
  }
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

/// Starts a server command as `sh -c "exec ..."`, so the pid is the server.
fn spawn_server(rt: &Runtime, cmd: &str) -> Result<u32, String> {
  let arg_li = [String::from("-c"), format!("exec {cmd}")];
  spawn(
    rt,
    Path::new("sh"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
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
  config: &YcsbConfig,
  out_li: &mut Vec<ServerProc>,
) -> Result<(), String> {
  for cmd in cmd_li {
    let pid = spawn_server(rt, &cmd.cmd)?;
    out_li.push(ServerProc {
      target: cmd.target,
      pid,
    });
    wait_ready(&config.host, config.port(cmd.target), pid).await?;
  }
  Ok(())
}

/// Stops every server this run started.
async fn server_stop(rt: &Runtime, server_li: &[ServerProc]) {
  for server in server_li {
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

/// Runs one `go-ycsb` invocation and requires a clean exit.
async fn run_go_ycsb(rt: &Runtime, program: &Path, inv: &Invocation) -> Result<(), String> {
  let pid = spawn(
    rt,
    program,
    &inv.arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
  )?;
  match wait_proc_exit(pid).await {
    Ok(ProcExitStatus::Exited(0)) => Ok(()),
    Ok(ProcExitStatus::Exited(code)) => Err(format!(
      "go-ycsb {} {} {}T exited with {code}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt
    )),
    Ok(ProcExitStatus::Signaled(signal)) => Err(format!(
      "go-ycsb {} {} {}T was killed by signal {signal}",
      inv.phase.name(),
      inv.workload.name(),
      inv.thread_cnt
    )),
    Err(err) => Err(format!("go-ycsb wait: {err}")),
  }
}

/// Starts `perf record` against one server.
fn perf_start(rt: &Runtime, server_pid: u32, data_path: &Path) -> Result<u32, String> {
  let arg_li = [
    String::from("record"),
    String::from("-F"),
    String::from(PERF_SAMPLE_HZ),
    String::from("-g"),
    String::from("-p"),
    server_pid.to_string(),
    String::from("-o"),
    data_path.to_string_lossy().into_owned(),
  ];
  spawn(
    rt,
    Path::new("perf"),
    &arg_li,
    StdioMode::Null,
    StdioMode::Inherit,
  )
}

/// Interrupts `perf record` and lets it flush its profile.
async fn perf_stop(rt: &Runtime, pid: u32) -> Result<(), String> {
  let _ = rt.driver().proc_kill(pid, ProcSignal::Interrupt);
  match timeout(PERF_STOP_TIMEOUT, wait_proc_exit(pid)).await {
    Ok(Ok(ProcExitStatus::Exited(0))) | Ok(Ok(ProcExitStatus::Signaled(_))) => Ok(()),
    Ok(Ok(ProcExitStatus::Exited(code))) => Err(format!("perf record exited with {code}")),
    Ok(Err(err)) => Err(format!("perf wait: {err}")),
    Err(_) => {
      let _ = rt.driver().proc_kill(pid, ProcSignal::Kill);
      Err(String::from("perf record did not stop"))
    }
  }
}

/// File name of the profile of one measured invocation.
fn perf_file_name(inv: &Invocation) -> String {
  format!(
    "{}-{}-{}t.data",
    inv.target.name(),
    inv.workload.name(),
    inv.thread_cnt
  )
}

/// Runs the whole plan and returns the paired report.
async fn run_all(
  rt: &Runtime,
  plan: &Plan,
  work_dir: &WorkDir,
  flame: FlameMode,
  perf_dir: &Path,
  server_pid_li: &[(Target, u32)],
) -> Result<YcsbReport, String> {
  let ctx = RunCtx {
    rt,
    plan,
    work_dir,
    flame,
    perf_dir,
    server_pid_li,
  };
  let config = plan.config();
  let mut report = YcsbReport::new(config.record_cnt, config.op_cnt, config.warmup_s);
  let parity_err = plan.verify_pair_parity(work_dir.path()).err();
  report.check(
    "plan_config_parity",
    parity_err.is_none(),
    parity_err.map_or_else(
      || {
        format!(
          "record_cnt={}, op_cnt={}, warmup_s={}, thread_li={:?}",
          config.record_cnt, config.op_cnt, config.warmup_s, config.thread_li
        )
      },
      |err| err.to_string(),
    ),
  );
  let mut pending = None;
  for inv in plan.invocation_li(work_dir.path()) {
    match inv.phase {
      Phase::Load => ctx.run_load(&inv).await?,
      Phase::Run => {
        let sample = ctx.run_measured(&inv).await?;
        if flame.covers(inv.target) {
          report.push_flamegraph(perf_dir.join(perf_file_name(&inv)).display().to_string());
        }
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
fn write_report(base: &str, report: &YcsbReport) -> Result<(), String> {
  let json = report.to_json().map_err(|err| err.to_string())?;
  let json_path = format!("{base}.json");
  let md_path = format!("{base}.md");
  write_file(&json_path, json.as_bytes())?;
  write_file(&md_path, report.to_markdown().as_bytes())?;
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
  let _ = writeln!(io::stderr(), "[ycsb] {text}");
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
    CliAction::BuildGoYcsb { src_dir, out_bin } => {
      let rt = RuntimeBuilder::new()
        .build()
        .map_err(|err| format!("runtime: {err}"))?;
      rt.block_on(build_go_ycsb(&rt, &src_dir, &out_bin))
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
  let plan =
    Plan::new(cli.config.clone(), cli.workload_li.clone()).map_err(|err| err.to_string())?;
  validate_input(&plan)?;
  let mut work_dir = match &cli.work_dir {
    Some(path) => WorkDir::at(path.clone()),
    None => WorkDir::create(&env::temp_dir(), "anydb-ycsb"),
  }
  .map_err(|err| err.to_string())?;
  if cli.keep {
    work_dir.keep();
  }

  let mut server_li = Vec::new();
  if let Err(err) = server_start(rt, &cli.server_cmd_li, plan.config(), &mut server_li).await {
    server_stop(rt, &server_li).await;
    return Err(err);
  }
  let mut server_pid_li = cli.server_pid_li.clone();
  for server in &server_li {
    server_pid_li.push((server.target, server.pid));
  }

  let base = report_base(&cli.out);
  let perf_dir = PathBuf::from(format!("{base}.perf"));
  let result = run_all(rt, &plan, &work_dir, cli.flame, &perf_dir, &server_pid_li).await;
  server_stop(rt, &server_li).await;
  let report = result?;
  write_report(&base, &report)?;

  let mut out = io::stdout().lock();
  write!(out, "{}", report.to_markdown()).map_err(|err| format!("stdout: {err}"))?;
  out.flush().map_err(|err| format!("stdout: {err}"))?;

  if cli.keep {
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
    return Err(String::from("go-ycsb comparison assertions failed"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = io::stderr();
      let _ = writeln!(out, "ycsb: {message}");
      ExitCode::FAILURE
    }
  }
}
