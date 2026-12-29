//! Command line grammar of the mixed-object S3 benchmark runner.

use std::env;

use anydb_bench::s3::{S3BenchConfig, S3RunOpt};

/// Default report base path.
pub(super) const DEFAULT_OUT: &str = "target/s3-report";

/// Usage message printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: s3 [OPTIONS]

Measure mixed-object S3 throughput, first/last byte latency, client saturation
and the O(C*N) versus O(C*W) memory model on one isolated bucket.

Options:
  -h, --help                 Show this help message and exit
      --smoke                Use fast smoke sizing
      --small-1m             Use the one-million small-object ladder sizing
      --tier-boundary        Measure 16 KiB +/- 1 B, 1 MiB +/- 1 B, and 64 KiB pattern contrast
      --json                 Print JSON instead of Markdown
      --out <base>           Output path base for <base>-s3.json and <base>-s3.md
      --host <host>          S3 endpoint host (default 127.0.0.1)
      --port <port>          S3 endpoint port (default 9000)
      --admin-port <port>    Optional anydb-srv admin port for /metrics write-amp capture
      --compare-64k-patterns Enable 64 KiB repeated vs uniform contrast alongside size matrix
      --region <name>        SigV4 signing region (default us-east-1)
      --access-key <name>    SigV4 access key identifier
      --secret-key <secret>  SigV4 secret access key
      --bucket <name>        Isolated bucket prefix (a run nonce is appended)
      --objects <n>          Seeded object count
      --concurrency <csv>    Strictly ascending client concurrency list
      --sizes <csv>          Object sizes in bytes
      --rounds <n>           Warm rounds per group
      --round-secs <n>       Seconds of every round
      --window-bytes <n>     Streaming window budget per in-flight request
      --build-profile <name> Recorded build profile (perf, release, or debug)
      --no-cancel            Skip the cancel-after-first-chunk audit
      --no-cleanup           Keep the isolated bucket after the run
";

/// Top-level command action parsed from CLI flags.
pub(super) enum CliAction {
  /// Print usage and exit zero.
  Help,
  /// Execute the benchmark.
  Run(Box<Cli>),
}

/// Parsed command line.
pub(super) struct Cli {
  /// Print JSON instead of Markdown.
  pub(super) json: bool,
  /// Report base path.
  pub(super) out: String,
  /// Optional explicit build profile recorded in report metadata.
  pub(super) build_profile: Option<String>,
  /// Benchmark configuration.
  pub(super) config: S3BenchConfig,
  /// Optional server telemetry and pattern-contrast options.
  pub(super) opt: S3RunOpt,
}

/// Parses the command line.
pub(super) fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  if raw_li.iter().any(|arg| arg == "-h" || arg == "--help") {
    return Ok(CliAction::Help);
  }
  let smoke = raw_li.iter().any(|arg| arg == "--smoke");
  let small_1m = raw_li.iter().any(|arg| arg == "--small-1m");
  let tier_boundary = raw_li.iter().any(|arg| arg == "--tier-boundary");
  let mode_cnt = usize::from(smoke) + usize::from(small_1m) + usize::from(tier_boundary);
  if mode_cnt > 1 {
    return Err(String::from(
      "--smoke, --small-1m, and --tier-boundary are mutually exclusive",
    ));
  }
  let config = if small_1m {
    S3BenchConfig::small_1m()
  } else if smoke {
    S3BenchConfig::smoke()
  } else if tier_boundary {
    S3BenchConfig::tier_boundary()
  } else {
    S3BenchConfig::full()
  };
  let mut opt = S3RunOpt::for_config(&config);
  if raw_li.iter().any(|arg| arg == "--compare-64k-patterns") {
    opt.compare_64k_patterns = true;
  }
  let mut cli = Cli {
    json: raw_li.iter().any(|arg| arg == "--json"),
    out: String::from(DEFAULT_OUT),
    build_profile: None,
    config,
    opt,
  };
  if raw_li.iter().any(|arg| arg == "--no-cancel") {
    cli.config.cancel = false;
  }
  if raw_li.iter().any(|arg| arg == "--no-cleanup") {
    cli.config.cleanup = false;
  }
  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "--smoke"
      | "--small-1m"
      | "--tier-boundary"
      | "--compare-64k-patterns"
      | "--json"
      | "--no-cancel"
      | "--no-cleanup" => {}
      "--out" => cli.out = take_value(&raw_li, &mut idx, arg)?,
      "--host" => cli.config.host = take_value(&raw_li, &mut idx, arg)?,
      "--port" => cli.config.port = parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--admin-port" => {
        cli.opt.admin_port = Some(parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--region" => cli.config.region = take_value(&raw_li, &mut idx, arg)?,
      "--access-key" => cli.config.access_key = take_value(&raw_li, &mut idx, arg)?,
      "--secret-key" => cli.config.secret_key = take_value(&raw_li, &mut idx, arg)?,
      "--bucket" => cli.config.bucket = take_value(&raw_li, &mut idx, arg)?,
      "--objects" => cli.config.obj_cnt = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--concurrency" => {
        cli.config.concurrency_li = parse_csv(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--sizes" => {
        cli.config.size_li = parse_csv(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--rounds" => cli.config.round_cnt = parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?,
      "--round-secs" => {
        cli.config.round_secs = parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--window-bytes" => {
        cli.config.stream_window_bytes = parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?;
      }
      "--build-profile" => cli.build_profile = Some(take_value(&raw_li, &mut idx, arg)?),
      _ => return Err(format!("unknown argument: {arg}")),
    }
    idx += 1;
  }
  cli.config.validate().map_err(|err| err.to_string())?;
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
  text.trim().parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_u16(text: &str, flag: &str) -> Result<u16, String> {
  text.trim().parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_usize(text: &str, flag: &str) -> Result<usize, String> {
  text.trim().parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_csv(text: &str, flag: &str) -> Result<Vec<usize>, String> {
  let mut out = Vec::new();
  for part in text.split(',') {
    if part.trim().is_empty() {
      return Err(format!("{flag}: empty list entry"));
    }
    out.push(parse_usize(part, flag)?);
  }
  if out.is_empty() {
    return Err(format!("{flag}: empty list"));
  }
  Ok(out)
}
