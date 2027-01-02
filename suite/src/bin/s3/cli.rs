//! Command line grammar of the mixed-object S3 benchmark runner.

use std::env;

use anydb_bench::s3::{AccessDist, S3BenchConfig, S3RunOpt, WorkloadMix};

/// Default report base path.
pub(super) const DEFAULT_OUT: &str = "target/s3-report";

/// Usage message printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: s3 [OPTIONS]

Measure mixed-object S3 throughput, first/last byte latency, client saturation
and the O(C*N) versus O(C*W) memory model on one isolated bucket.

Options:
  -h, --help                 Show this help message and exit
      --smoke                Use fast smoke sizing (16 objects, 1s rounds)
      --quick                Use quick layered sizing (60 objects, 3s rounds, ~105 MiB)
      --tiered               Use default layered sizing (120 objects, 5s rounds, ~210 MiB)
      --full                 Use full baseline sizing (10000 objects, 60s rounds, ~17.5 GiB)
      --small-1m             Use the one-million small-object ladder sizing
      --tier-boundary        Measure 16 KiB +/- 1 B, 1 MiB +/- 1 B, and 64 KiB pattern contrast
      --json                 Print JSON instead of Markdown
      --out <base>           Output path base for <base>-s3.json and <base>-s3.md
      --host <host>          S3 endpoint host (default 127.0.0.1)
      --port <port>          S3 endpoint port (default 9010)
      --target <name>        Optional target label recorded in report metadata (for example rustfs11)
      --admin-port <port>    Optional anydb-srv admin port for /metrics write-amp capture
      --compare-64k-patterns Enable 64 KiB repeated vs uniform contrast alongside size matrix
      --region <name>        SigV4 signing region (default us-east-1)
      --access-key <name>    SigV4 access key identifier
      --secret-key <secret>  SigV4 secret access key
      --bucket <name>        Isolated bucket prefix (a run nonce is appended)
      --objects <n>          Seeded object count
      --concurrency <csv>    Strictly ascending client concurrency list
      --sizes <csv>          Object sizes in bytes
      --mix <csv>            Operation mixes (read_only,read_write_50,write_only)
      --dist <csv>           Key distributions (uniform,hotspot90)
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
  /// Optional explicit target label recorded in report metadata.
  pub(super) target: Option<String>,
  /// Benchmark configuration.
  pub(super) config: S3BenchConfig,
  /// Optional server telemetry and pattern-contrast options.
  pub(super) opt: S3RunOpt,
}

/// Parses the command line sequentially so option values are never treated as flags.
pub(super) fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  let mut help = false;
  let mut smoke = false;
  let mut quick = false;
  let mut tiered = false;
  let mut full = false;
  let mut small_1m = false;
  let mut tier_boundary = false;
  let mut compare_64k_patterns = false;
  let mut json = false;
  let mut no_cancel = false;
  let mut no_cleanup = false;
  let mut out = String::from(DEFAULT_OUT);
  let mut build_profile = None;
  let mut target = None;
  let mut host = None;
  let mut port = None;
  let mut admin_port = None;
  let mut region = None;
  let mut access_key = None;
  let mut secret_key = None;
  let mut bucket = None;
  let mut obj_cnt = None;
  let mut concurrency_li = None;
  let mut size_li = None;
  let mut mix_li = None;
  let mut dist_li = None;
  let mut round_cnt = None;
  let mut round_secs = None;
  let mut stream_window_bytes = None;

  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "-h" | "--help" => {
        help = true;
        break;
      }
      "--smoke" => smoke = true,
      "--quick" => quick = true,
      "--tiered" => tiered = true,
      "--full" => full = true,
      "--small-1m" => small_1m = true,
      "--tier-boundary" => tier_boundary = true,
      "--compare-64k-patterns" => compare_64k_patterns = true,
      "--json" => json = true,
      "--no-cancel" => no_cancel = true,
      "--no-cleanup" => no_cleanup = true,
      "--out" => out = take_value(&raw_li, &mut idx, arg)?,
      "--host" => host = Some(take_value(&raw_li, &mut idx, arg)?),
      "--port" => port = Some(parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--target" => {
        let val = take_value(&raw_li, &mut idx, arg)?;
        let trimmed = val.trim();
        if trimmed.is_empty() {
          return Err(String::from("--target must not be empty"));
        }
        target = Some(trimmed.to_owned());
      }
      "--admin-port" => {
        admin_port = Some(parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--region" => region = Some(take_value(&raw_li, &mut idx, arg)?),
      "--access-key" => access_key = Some(take_value(&raw_li, &mut idx, arg)?),
      "--secret-key" => secret_key = Some(take_value(&raw_li, &mut idx, arg)?),
      "--bucket" => bucket = Some(take_value(&raw_li, &mut idx, arg)?),
      "--objects" => obj_cnt = Some(parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--concurrency" => {
        concurrency_li = Some(parse_csv(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--sizes" => {
        size_li = Some(parse_csv(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--mix" => {
        mix_li = Some(parse_mix_csv(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--dist" => {
        dist_li = Some(parse_dist_csv(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--rounds" => round_cnt = Some(parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--round-secs" => {
        round_secs = Some(parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--window-bytes" => {
        stream_window_bytes = Some(parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--build-profile" => build_profile = Some(take_value(&raw_li, &mut idx, arg)?),
      _ => return Err(format!("unknown argument: {arg}")),
    }
    idx += 1;
  }
  if help {
    return Ok(CliAction::Help);
  }
  let mode_cnt = usize::from(smoke)
    + usize::from(quick)
    + usize::from(tiered)
    + usize::from(full)
    + usize::from(small_1m)
    + usize::from(tier_boundary);
  if mode_cnt > 1 {
    return Err(String::from(
      "--smoke, --quick, --tiered, --full, --small-1m, and --tier-boundary are mutually exclusive",
    ));
  }
  let mut config = if small_1m {
    S3BenchConfig::small_1m()
  } else if smoke {
    S3BenchConfig::smoke()
  } else if quick {
    S3BenchConfig::quick()
  } else if tier_boundary {
    S3BenchConfig::tier_boundary()
  } else if full {
    S3BenchConfig::full()
  } else {
    S3BenchConfig::tiered()
  };
  let mut opt = S3RunOpt::for_config(&config);
  if compare_64k_patterns {
    opt.compare_64k_patterns = true;
  }
  if let Some(port) = admin_port {
    opt.admin_port = Some(port);
  }
  if no_cancel {
    config.cancel = false;
  }
  if no_cleanup {
    config.cleanup = false;
  }
  if let Some(val) = host {
    config.host = val;
  }
  if let Some(val) = port {
    config.port = val;
  }
  if let Some(val) = region {
    config.region = val;
  }
  if let Some(val) = access_key {
    config.access_key = val;
  }
  if let Some(val) = secret_key {
    config.secret_key = val;
  }
  if let Some(val) = bucket {
    config.bucket = val;
  }
  if let Some(val) = obj_cnt {
    config.obj_cnt = val;
  }
  if let Some(val) = concurrency_li {
    config.concurrency_li = val;
  }
  if let Some(val) = size_li {
    config.size_li = val;
  }
  if let Some(val) = mix_li {
    config.mix_li = val;
  }
  if let Some(val) = dist_li {
    config.dist_li = val;
  }
  if let Some(val) = round_cnt {
    config.round_cnt = val;
  }
  if let Some(val) = round_secs {
    config.round_secs = val;
  }
  if let Some(val) = stream_window_bytes {
    config.stream_window_bytes = val;
  }
  config.validate().map_err(|err| err.to_string())?;
  Ok(CliAction::Run(Box::new(Cli {
    json,
    out,
    build_profile,
    target,
    config,
    opt,
  })))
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

fn parse_mix_csv(text: &str, flag: &str) -> Result<Vec<WorkloadMix>, String> {
  let mut out = Vec::new();
  for part in text.split(',') {
    let Some(mix) = WorkloadMix::parse(part) else {
      return Err(format!(
        "{flag}: unknown mix '{}' (expected read_only, read_write_50, or write_only)",
        part.trim()
      ));
    };
    if !out.contains(&mix) {
      out.push(mix);
    }
  }
  if out.is_empty() {
    return Err(format!("{flag}: empty list"));
  }
  Ok(out)
}

fn parse_dist_csv(text: &str, flag: &str) -> Result<Vec<AccessDist>, String> {
  let mut out = Vec::new();
  for part in text.split(',') {
    let Some(dist) = AccessDist::parse(part) else {
      return Err(format!(
        "{flag}: unknown dist '{}' (expected uniform or hotspot90)",
        part.trim()
      ));
    };
    if !out.contains(&dist) {
      out.push(dist);
    }
  }
  if out.is_empty() {
    return Err(format!("{flag}: empty list"));
  }
  Ok(out)
}
