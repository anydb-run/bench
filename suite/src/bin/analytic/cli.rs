//! Command line grammar of the live `analytic` comparator.

use std::{env, path::PathBuf};

use anydb_bench::{
  clickbench::{self, ClickBenchConfig},
  persistence::PersistenceTier,
  tpch::{DEFAULT_GO_TPC_SRC, TpchConfig, parse_query_li as parse_tpch_query_li},
};

/// Default report base path.
pub(super) const DEFAULT_OUT: &str = "target/analytic-report";

/// Usage message printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: analytic [OPTIONS]

Compare live anydbd (PostgreSQL wire, 5432) against tidb-server (MySQL wire, 14000)
on go-tpc TPC-H (22 queries) and ClickBench (43 queries).

Options:
  -h, --help                         Show this help message and exit
      --smoke                        Use fast smoke sizing
      --json                         Print JSON instead of Markdown
      --keep                         Keep the temporary transcript directory
      --out <base>                   Output path base (default target/analytic-report)
      --work-dir <dir>               Explicit non-existent transcript directory
      --build-profile <name>         Recorded build profile (perf, release, or debug)
      --skip-tpch                    Skip the TPC-H section
      --skip-clickbench              Skip the ClickBench section
      --build-go-tpc                 Build ../ref/bench/go_tpc into --go-tpc
      --go-tpc <path>                go-tpc binary (default bin/go-tpc)
      --tpch-sf <n>                  TPC-H scale factor (default 1)
      --tpch-warm-reps <n>           Warm executions per TPC-H query (default 3)
      --skip-check                   Skip the SF1 answer check (marks output check unverified)
      --tpch-no-check                Alias for --skip-check
      --persistence-tier <t>         strong_always (default) or ref_everysec
      --tpch-keep-data               Do not drop the TPC-H tables
      --tpch-reuse-data              Reuse existing TPC-H tables without prepare
      --tpch-tidb-baseline <path>    Reuse TiDB timings from a paired TPC-H JSON report
      --tpch-queries <csv>           Comma-separated subset (e.g. q19,q10,q9)
      --clickbench-rows <n>          Deterministic hits rows per target
      --clickbench-chunk <n>         Rows per ClickBench INSERT
      --clickbench-warm <n>          Warm executions per ClickBench query
      --clickbench-keep-data         Do not drop the ClickBench table
      --clickbench-reuse-data        Reuse existing hits table without reseeding
      --clickbench-tidb-baseline <p> Reuse TiDB timings/checksums from a paired JSON report
      --clickbench-queries <csv>     Comma-separated subset (e.g. Q29,Q24,Q30)
      --timeout <sec>                Connect and query timeout
      --host <host>                  Shared server host (default 127.0.0.1)
      --anydb-port <port>            anydbd wire port (default 5432)
      --tidb-port <port>             tidb-server wire port (default 14000)
      --anydb-db <name>              anydbd database (default anydb)
      --anydb-user <name>            anydbd login user (default anydb)
      --anydb-password <pw>          anydbd login password (default secret)
      --tidb-db <name>               tidb-server database (default test)
      --tidb-user <name>             tidb-server login user (default root)
      --tidb-password <pw>           tidb-server login password (default empty)
";

/// Top-level command action parsed from CLI flags.
pub(super) enum CliAction {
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
pub(super) struct Cli {
  /// Print JSON instead of Markdown.
  pub(super) json: bool,
  /// Keep the temporary directory.
  pub(super) keep: bool,
  /// Report base path.
  pub(super) out: String,
  /// Explicit work directory.
  pub(super) work_dir: Option<PathBuf>,
  /// Optional explicit build profile recorded in report metadata.
  pub(super) build_profile: Option<String>,
  /// Whether `--skip-check` / `--tpch-no-check` was explicitly passed.
  pub(super) skip_check: bool,
  /// Declared durability tier enforced on PG/AnyDB-PG before running.
  pub(super) persistence_tier: PersistenceTier,
  /// Whether the TPC-H section runs.
  pub(super) run_tpch: bool,
  /// Whether the ClickBench section runs.
  pub(super) run_clickbench: bool,
  /// TPC-H configuration.
  pub(super) tpch: TpchConfig,
  /// ClickBench configuration.
  pub(super) clickbench: ClickBenchConfig,
}

impl Cli {
  /// Whether any enabled section needs a live `tidb-server` connection.
  pub(super) fn needs_live_tidb(&self) -> bool {
    (self.run_tpch && self.tpch.tidb_baseline.is_none())
      || (self.run_clickbench && self.clickbench.tidb_baseline.is_none())
  }
}

/// Parses the command line.
pub(super) fn parse_cli() -> Result<CliAction, String> {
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
    build_profile: None,
    skip_check: false,
    persistence_tier: PersistenceTier::StrongAlways,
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
  if raw_li
    .iter()
    .any(|arg| arg == "--skip-check" || arg == "--tpch-no-check")
  {
    cli.skip_check = true;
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
  if raw_li.iter().any(|arg| arg == "--clickbench-reuse-data") {
    cli.clickbench.reuse_data = true;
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
      | "--skip-check"
      | "--tpch-no-check"
      | "--tpch-keep-data"
      | "--tpch-reuse-data"
      | "--clickbench-keep-data"
      | "--clickbench-reuse-data" => {}
      "--out" => cli.out = take_value(&raw_li, &mut idx, arg)?,
      "--work-dir" => cli.work_dir = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?)),
      "--build-profile" => cli.build_profile = Some(take_value(&raw_li, &mut idx, arg)?),
      "--persistence-tier" => {
        cli.persistence_tier = PersistenceTier::parse(&take_value(&raw_li, &mut idx, arg)?)?;
      }
      "--go-tpc" => cli.tpch.go_tpc = PathBuf::from(take_value(&raw_li, &mut idx, arg)?),
      "--tpch-sf" => cli.tpch.scale_factor = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--tpch-warm-reps" => {
        cli.tpch.warm_repeat_cnt = parse_u32(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--tpch-tidb-baseline" => {
        cli.tpch.tidb_baseline = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?));
      }
      "--tpch-queries" => {
        let csv = take_value(&raw_li, &mut idx, arg)?;
        cli.tpch.query_li = parse_tpch_query_li(&csv).map_err(|err| err.to_string())?;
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
      "--clickbench-tidb-baseline" => {
        cli.clickbench.tidb_baseline = Some(PathBuf::from(take_value(&raw_li, &mut idx, arg)?));
      }
      "--clickbench-queries" => {
        let csv = take_value(&raw_li, &mut idx, arg)?;
        cli.clickbench.query_li =
          clickbench::parse_query_li(&csv).map_err(|err| err.to_string())?;
      }
      "--timeout" => {
        cli.clickbench.timeout_s = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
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

fn take_value(raw_li: &[String], idx: &mut usize, flag: &str) -> Result<String, String> {
  *idx += 1;
  raw_li
    .get(*idx)
    .cloned()
    .ok_or_else(|| format!("missing value for {flag}"))
}

fn parse_u64(text: &str, flag: &str) -> Result<u64, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_u32(text: &str, flag: &str) -> Result<u32, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_u16(text: &str, flag: &str) -> Result<u16, String> {
  text.parse().map_err(|err| format!("{flag}: {err}"))
}
