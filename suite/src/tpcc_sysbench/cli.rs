//! Command-line parsing for the TPC-C and sysbench comparison runner.

use core::fmt::Display;
use std::{env, path::PathBuf, str::FromStr};

use anydb_bench::{
  persistence::PersistenceTier,
  sysbench::{SysConfig, SysWorkload},
  target::Target,
  tpcc::{DEFAULT_GO_TPC_SRC, TpccConfig},
};

/// Default report base path.
pub(crate) const DEFAULT_OUT: &str = "target/tpcc-sysbench-report";

/// Usage message printed on `-h` / `--help`.
pub(crate) const USAGE: &str = "\
Usage: tpcc_sysbench [OPTIONS]

Compare live anydbd (PostgreSQL wire, 5432) or anydbd-mariadb (MySQL wire, 3306)
against tidb-server (MySQL wire, 14000) using identical go-tpc v1.0.12 TPC-C and
sysbench 1.0.20 OLTP workloads.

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
      --tpcc-tidb-baseline <path>      Reuse TiDB samples from a paired TPC-C JSON report
      --sysbench-tidb-baseline <path>  Reuse TiDB samples from a paired sysbench JSON report
      --anydbd-cmd <cmd>     Spawn and stop anydbd around the run
      --anydb-mariadb-cmd <cmd>  Spawn and stop the MariaDB anydbd listener
      --tidb-cmd <cmd>       Spawn and stop tidb-server around the run
      --persistence-tier <t> strong_always (default) or ref_everysec
";

/// One server command supplied by the operator.
pub(crate) struct ServerCmd {
  /// Server started by this command.
  pub(crate) target: Target,
  /// Shell command line executed through `sh -c "exec ..."`.
  pub(crate) cmd: String,
}

/// Top-level command action parsed from CLI flags.
pub(crate) enum CliAction {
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
pub(crate) struct Cli {
  /// Keep the temporary work directory.
  pub(crate) keep: bool,
  /// Report path base; `.json` and `.md` files are derived from it.
  pub(crate) out: String,
  /// Explicit work directory instead of a random temporary one.
  pub(crate) work_dir: Option<PathBuf>,
  /// Whether the TPC-C section runs.
  pub(crate) run_tpcc: bool,
  /// Whether the sysbench section runs.
  pub(crate) run_sysbench: bool,
  /// Shared TPC-C configuration.
  pub(crate) tpcc: TpccConfig,
  /// Shared sysbench configuration.
  pub(crate) sys: SysConfig,
  /// Compared sysbench workloads.
  pub(crate) sys_workload_li: Vec<SysWorkload>,
  /// Server commands to start and stop.
  pub(crate) server_cmd_li: Vec<ServerCmd>,
  /// Declared durability tier enforced on PG/AnyDB-PG before running.
  pub(crate) persistence_tier: PersistenceTier,
}

impl Cli {
  /// Whether any enabled section needs a live `tidb-server` connection.
  pub(crate) fn needs_live_tidb(&self) -> bool {
    (self.run_tpcc && self.tpcc.tidb_baseline.is_none())
      || (self.run_sysbench && self.sys.tidb_baseline.is_none())
  }
}

/// Parses the command line, returning early for `--help` and build actions.
pub(crate) fn parse_cli() -> Result<CliAction, String> {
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
    persistence_tier: PersistenceTier::StrongAlways,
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
        let warmup_s: u64 = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.warmup_s = warmup_s;
        cli.sys.warmup_s = warmup_s;
      }
      "--time" => {
        let run_s: u64 = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.run_s = run_s;
        cli.sys.run_s = run_s;
      }
      "--load-threads" => {
        let load_thread_cnt: u32 = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.load_thread_cnt = load_thread_cnt;
        cli.sys.load_thread_cnt = load_thread_cnt;
      }
      "--tables" => {
        cli.sys.table_cnt = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--table-size" => {
        cli.sys.table_size = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--sysbench-workloads" => {
        cli.sys_workload_li = parse_sys_workload_li(&take_value(&raw_li, &mut idx, arg)?)?;
      }
      "--host" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.host = value.clone();
        cli.sys.host = value;
      }
      "--primary" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        let target = Target::parse(&value)
          .filter(|target| target.is_anydb())
          .ok_or_else(|| format!("{arg}: expected anydbd or anydbd-mariadb, got {value}"))?;
        cli.tpcc.primary = target;
        cli.sys.primary = target;
      }
      "--db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_db = value.clone();
        cli.tpcc.mariadb_db = value.clone();
        cli.tpcc.tidb_db = value.clone();
        cli.sys.anydb_db = value.clone();
        cli.sys.mariadb_db = value.clone();
        cli.sys.tidb_db = value;
      }
      "--user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_user = value.clone();
        cli.tpcc.mariadb_user = value.clone();
        cli.tpcc.tidb_user = value.clone();
        cli.sys.anydb_user = value.clone();
        cli.sys.mariadb_user = value.clone();
        cli.sys.tidb_user = value;
      }
      "--password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_password = value.clone();
        cli.tpcc.mariadb_password = value.clone();
        cli.tpcc.tidb_password = value.clone();
        cli.sys.anydb_password = value.clone();
        cli.sys.mariadb_password = value.clone();
        cli.sys.tidb_password = value;
      }
      "--anydb-port" => {
        let port: u16 = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.anydb_port = port;
        cli.sys.anydb_port = port;
      }
      "--mariadb-port" => {
        let port: u16 = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.mariadb_port = port;
        cli.sys.mariadb_port = port;
      }
      "--tidb-port" => {
        let port: u16 = parse_value(&take_value(&raw_li, &mut idx, arg)?, arg)?;
        cli.tpcc.tidb_port = port;
        cli.sys.tidb_port = port;
      }
      "--anydb-db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_db = value.clone();
        cli.sys.anydb_db = value;
      }
      "--mariadb-db" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.mariadb_db = value.clone();
        cli.sys.mariadb_db = value;
      }
      "--anydb-user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_user = value.clone();
        cli.sys.anydb_user = value;
      }
      "--mariadb-user" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.mariadb_user = value.clone();
        cli.sys.mariadb_user = value;
      }
      "--anydb-password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.anydb_password = value.clone();
        cli.sys.anydb_password = value;
      }
      "--mariadb-password" => {
        let value = take_value(&raw_li, &mut idx, arg)?;
        cli.tpcc.mariadb_password = value.clone();
        cli.sys.mariadb_password = value;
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
      "--tpcc-tidb-baseline" => {
        cli.tpcc.tidb_baseline = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?));
      }
      "--sysbench-tidb-baseline" => {
        cli.sys.tidb_baseline = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?));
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
      "--persistence-tier" => {
        cli.persistence_tier = PersistenceTier::parse(&take_value(&raw_li, &mut idx, arg)?)?;
      }
      other => return Err(format!("unknown argument {other}")),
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
    value_li.push(parse_value(part, flag)?);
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

/// Parses one scalar value of `T`.
fn parse_value<T>(text: &str, flag: &str) -> Result<T, String>
where
  T: FromStr,
  T::Err: Display,
{
  text.parse().map_err(|err| format!("{flag}: {err}"))
}
