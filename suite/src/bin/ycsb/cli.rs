//! Command line grammar of the live `go-ycsb` comparison runner.

use std::{env, path::PathBuf};

use anydb_bench::{
  persistence::PersistenceTier,
  ycsb::{
    Target, Workload, YcsbConfig,
    plan::{DEFAULT_GO_YCSB, DEFAULT_GO_YCSB_SRC},
  },
};

/// Usage message printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: ycsb [OPTIONS]

Compare live anydbd (PostgreSQL wire, 5432) or anydbd-mariadb (MySQL wire, 3306)
against tidb-server (MySQL wire, 14000) using identical go-ycsb v1.0.3 workloads
under identical workload settings.

Options:
  -h, --help                 Show this help message and exit
      --build-go-ycsb        Build ../ref/bench/go_ycsb into --go-ycsb (default bin/go-ycsb)
      --smoke                Use fast smoke sizing (10k rows, 20k ops, 1s warm-up, 8 threads)
      --keep                 Keep the temporary measurement directory on exit
      --out <base>           Output path base for <base>.json and <base>.md (default target/ycsb-report)
      --work-dir <dir>       Explicit non-existent directory for raw go-ycsb outputs
      --build-profile <name> Recorded build profile (perf, release, or debug)
      --go-ycsb <path>       go-ycsb binary path (default bin/go-ycsb)
      --workload-dir <dir>   Workload directory (default ../ref/bench/go_ycsb/workloads)
      --workloads <list>     Comma-separated subset of A,B,C,F (default A,B,C,F)
      --threads <list>       Strictly ascending thread counts in 8..=32 (default 8,16,32)
      --recordcount <n>      Rows loaded per workload
      --operationcount <n>   Measured operations per invocation
      --warmup <sec>         Warm-up seconds excluded from histograms
      --host <host>          Shared server host (default 127.0.0.1)
      --primary <name>       anydbd endpoint compared first (anydbd or anydbd-mariadb)
      --db <name>            Override database name for both targets
      --user <name>          Override login user for both targets
      --password <pass>      Override login password for both targets
      --anydb-port <port>    anydbd wire port (default 5432)
      --mariadb-port <port>  anydbd MariaDB wire port (default 3306)
      --anydb-db <name>      anydbd database name (default anydb)
      --mariadb-db <name>    anydbd MariaDB database name (default anydb)
      --anydb-user <name>    anydbd login user (default anydb)
      --mariadb-user <name>  anydbd MariaDB login user (default anydb)
      --anydb-password <pw>  anydbd login password (default secret)
      --mariadb-password <pw>  anydbd MariaDB login password (default secret)
      --tidb-port <port>     tidb-server wire port (default 14000)
      --tidb-db <name>       tidb-server database name (default test)
      --tidb-user <name>     tidb-server login user (default root)
      --tidb-password <pw>   tidb-server login password (default empty)
      --tidb-baseline <path> Reuse TiDB samples from a paired YCSB JSON report
      --table <name>         Benchmark table name (default usertable)
      --anydbd-cmd <cmd>     Spawn and stop anydbd around the run
      --anydb-mariadb-cmd <cmd>  Spawn and stop the MariaDB anydbd listener
      --tidb-cmd <cmd>       Spawn and stop tidb-server around the run
      --anydbd-pid <pid>     Existing anydbd PID for --flamegraph
      --anydb-mariadb-pid <pid>  Existing MariaDB anydbd PID for --flamegraph
      --tidb-pid <pid>       Existing tidb-server PID for --flamegraph
      --flamegraph <mode>    off, anydbd, tidb, or both (default off)
      --persistence-tier <t> strong_always (default) or ref_everysec
";

/// Server selected by `--flamegraph`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FlameMode {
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
  pub(super) fn covers(self, target: Target) -> bool {
    match self {
      Self::Off => false,
      Self::AnyDb => target.is_anydb(),
      Self::TiDb => target == Target::TiDb,
      Self::Both => true,
    }
  }
}

/// One server command supplied by the operator.
pub(super) struct ServerCmd {
  /// Server started by this command.
  pub(super) target: Target,
  /// Shell command line executed through `sh -c "exec ..."`.
  pub(super) cmd: String,
}

/// One child process owned by the runner.
pub(super) struct ServerProc {
  /// Server of this process.
  pub(super) target: Target,
  /// Operating-system process id.
  pub(super) pid: u32,
}

/// Top-level command action parsed from CLI flags.
pub(super) enum CliAction {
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
pub(super) struct Cli {
  /// Keep the temporary work directory.
  pub(super) keep: bool,
  /// Report path base; `.json` and `.md` are appended.
  pub(super) out: String,
  /// Explicit work directory instead of a random temporary one.
  pub(super) work_dir: Option<PathBuf>,
  /// Optional explicit build profile recorded in report metadata.
  pub(super) build_profile: Option<String>,
  /// Shared workload configuration.
  pub(super) config: YcsbConfig,
  /// Compared workloads.
  pub(super) workload_li: Vec<Workload>,
  /// Server commands to start and stop.
  pub(super) server_cmd_li: Vec<ServerCmd>,
  /// Already running server processes to profile, never stopped by the runner.
  pub(super) server_pid_li: Vec<(Target, u32)>,
  /// Profiling selection.
  pub(super) flame: FlameMode,
  /// Declared durability tier enforced on PG/AnyDB-PG before running.
  pub(super) persistence_tier: PersistenceTier,
}

/// Parses the command line, returning early for `--help` or `--build-go-ycsb`.
pub(super) fn parse_cli() -> Result<CliAction, String> {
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
    build_profile: None,
    workload_li: Workload::LIST.to_vec(),
    server_cmd_li: Vec::new(),
    server_pid_li: Vec::new(),
    flame: FlameMode::Off,
    persistence_tier: PersistenceTier::StrongAlways,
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
      "--build-profile" => cli.build_profile = Some(take_value(&raw_li, &mut idx, arg)?),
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
      "--primary" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        let target = Target::parse(&value)
          .filter(|target| target.is_anydb())
          .ok_or_else(|| format!("{arg}: expected anydbd or anydbd-mariadb, got {value}"))?;
        cli.config.primary = target;
      }
      "--db" => {
        let val = take_value(&raw_li, &mut idx, arg)?;
        cli.config.anydb_db = val.clone();
        cli.config.mariadb_db = val.clone();
        cli.config.tidb_db = val;
      }
      "--user" => {
        let val = take_value(&raw_li, &mut idx, arg)?;
        cli.config.anydb_user = val.clone();
        cli.config.mariadb_user = val.clone();
        cli.config.tidb_user = val;
      }
      "--password" => {
        let val = take_value(&raw_li, &mut idx, arg)?;
        cli.config.anydb_password = val.clone();
        cli.config.mariadb_password = val.clone();
        cli.config.tidb_password = val;
      }
      "--anydb-db" => cli.config.anydb_db = take_value(&raw_li, &mut idx, arg)?,
      "--mariadb-db" => cli.config.mariadb_db = take_value(&raw_li, &mut idx, arg)?,
      "--anydb-user" => cli.config.anydb_user = take_value(&raw_li, &mut idx, arg)?,
      "--mariadb-user" => cli.config.mariadb_user = take_value(&raw_li, &mut idx, arg)?,
      "--anydb-password" => cli.config.anydb_password = take_value(&raw_li, &mut idx, arg)?,
      "--mariadb-password" => cli.config.mariadb_password = take_value(&raw_li, &mut idx, arg)?,
      "--tidb-db" => cli.config.tidb_db = take_value(&raw_li, &mut idx, arg)?,
      "--tidb-user" => cli.config.tidb_user = take_value(&raw_li, &mut idx, arg)?,
      "--tidb-password" => cli.config.tidb_password = take_value(&raw_li, &mut idx, arg)?,
      "--tidb-baseline" => {
        cli.config.tidb_baseline = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?));
      }
      "--table" => cli.config.table = take_value(&raw_li, &mut idx, arg)?,
      "--anydb-port" => {
        cli.config.anydb_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--mariadb-port" => {
        cli.config.mariadb_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--tidb-port" => {
        cli.config.tidb_port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--anydbd-cmd" => cli.server_cmd_li.push(ServerCmd {
        target: Target::AnyDb,
        cmd: take_value(&raw_li, &mut idx, arg)?,
      }),
      "--anydb-mariadb-cmd" => cli.server_cmd_li.push(ServerCmd {
        target: Target::AnyDbMariaDb,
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
      "--anydb-mariadb-pid" => cli.server_pid_li.push((
        Target::AnyDbMariaDb,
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
      "--persistence-tier" => {
        cli.persistence_tier = PersistenceTier::parse(&take_value(&raw_li, &mut idx, arg)?)?;
      }
      _ => {
        return Err(format!(
          "unknown argument {arg}; run --help for the accepted flags"
        ));
      }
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
