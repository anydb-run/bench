//! Harness entrypoint for `cargo bench -p anydb_bench`.
//!
//! ```text
//! cargo bench -p anydb_bench -- --smoke
//! cargo bench -p anydb_bench -- --json
//! cargo bench -p anydb_bench -- --idle-1m
//! ANYDB_BENCH_OUT=target/bench-baseline cargo bench -p anydb_bench
//! ANYDB_BENCH_SMOKE=1 cargo bench -p anydb_bench
//! ```
//!
//! Cargo appends `--bench` and an optional name filter; unknown flags are
//! ignored so the harness stays callable from `cargo bench` and from CI.

use std::{
  env,
  fs::File,
  io::{self, BufWriter, Write},
  process::ExitCode,
};

use anydb_bench::{BenchReport, Scale, idle, idle_remote::RemoteIdleCfg, live, run_all};
use hio::{MockRuntime, RuntimeBuilder};

/// Output selection for standard output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
  /// Markdown tables.
  Markdown,
  /// Pretty JSON.
  Json,
}

/// Parsed command line.
struct Cli {
  /// Fast smoke sizes.
  smoke: bool,
  /// Run only the one-million-idle-connection dehydration dimension.
  idle_1m: bool,
  /// Force the real-socket idle benchmark (rejects mock fallback).
  idle_real: bool,
  /// Explicitly run the deterministic mock UDS idle dehydration path.
  idle_mock: bool,
  /// Optional override for parked idle connection count.
  idle_conn: Option<usize>,
  /// Remote PG endpoints (`host:port,...`) for multi-host idle benchmarks.
  idle_target: Vec<String>,
  /// Hold duration in seconds before waking remote idle connections.
  idle_sustain_secs: u64,
  /// Number of remote idle benchmark rounds.
  idle_rounds: u32,
  /// Use the live endpoint instead of the mock cluster.
  live: bool,
  /// Standard-output format.
  format: Format,
  /// Output base path.
  out: Option<String>,
}

/// Parses the known flags and ignores cargo's own arguments.
fn parse_cli() -> Result<Cli, String> {
  let idle_conn = match env::var("ANYDB_BENCH_IDLE_CONN") {
    Ok(raw) if !raw.trim().is_empty() => {
      let parsed = raw
        .trim()
        .parse::<usize>()
        .map_err(|_| format!("invalid ANYDB_BENCH_IDLE_CONN: {raw}"))?;
      Some(parsed)
    }
    _ => None,
  };
  let idle_target = match env::var("ANYDB_BENCH_IDLE_TARGET") {
    Ok(raw) if !raw.trim().is_empty() => vec![raw],
    _ => Vec::new(),
  };
  let idle_sustain_secs = match env::var("ANYDB_BENCH_IDLE_SUSTAIN_SECS") {
    Ok(raw) if !raw.trim().is_empty() => raw
      .trim()
      .parse::<u64>()
      .map_err(|_| format!("invalid ANYDB_BENCH_IDLE_SUSTAIN_SECS: {raw}"))?,
    _ => 0,
  };
  let idle_rounds = match env::var("ANYDB_BENCH_IDLE_ROUNDS") {
    Ok(raw) if !raw.trim().is_empty() => raw
      .trim()
      .parse::<u32>()
      .map_err(|_| format!("invalid ANYDB_BENCH_IDLE_ROUNDS: {raw}"))?,
    _ => 1,
  };
  let mut cli = Cli {
    smoke: env::var("ANYDB_BENCH_SMOKE").is_ok_and(|value| value == "1"),
    idle_1m: false,
    idle_real: env::var("ANYDB_BENCH_IDLE_REAL").is_ok_and(|value| value == "1"),
    idle_mock: false,
    idle_conn,
    idle_target,
    idle_sustain_secs,
    idle_rounds,
    live: env::var("ANYDB_BENCH_LIVE").is_ok_and(|value| value == "1"),
    format: Format::Markdown,
    out: env::var("ANYDB_BENCH_OUT").ok(),
  };
  let mut args = env::args_os().skip(1);
  while let Some(arg_os) = args.next() {
    let Some(arg) = arg_os.to_str() else {
      continue;
    };
    if let Some(val) = arg.strip_prefix("--idle-conn=") {
      let parsed = val
        .trim()
        .parse::<usize>()
        .map_err(|_| format!("invalid --idle-conn value: {val}"))?;
      cli.idle_conn = Some(parsed);
      continue;
    }
    if let Some(val) = arg.strip_prefix("--idle-target=") {
      if !val.trim().is_empty() {
        cli.idle_target.push(val.to_owned());
      }
      continue;
    }
    if let Some(val) = arg.strip_prefix("--idle-sustain-secs=") {
      cli.idle_sustain_secs = val
        .trim()
        .parse::<u64>()
        .map_err(|_| format!("invalid --idle-sustain-secs value: {val}"))?;
      continue;
    }
    if let Some(val) = arg.strip_prefix("--idle-rounds=") {
      cli.idle_rounds = val
        .trim()
        .parse::<u32>()
        .map_err(|_| format!("invalid --idle-rounds value: {val}"))?;
      continue;
    }
    match arg {
      "--smoke" => cli.smoke = true,
      "--idle-1m" => cli.idle_1m = true,
      "--idle-real" => cli.idle_real = true,
      "--idle-mock" => cli.idle_mock = true,
      "--idle-conn" => {
        let Some(next) = args.next() else {
          return Err(String::from("--idle-conn requires a numeric value"));
        };
        let raw = next.to_string_lossy();
        let parsed = raw
          .trim()
          .parse::<usize>()
          .map_err(|_| format!("invalid --idle-conn value: {raw}"))?;
        cli.idle_conn = Some(parsed);
      }
      "--idle-target" => {
        let Some(next) = args.next() else {
          return Err(String::from("--idle-target requires host:port[,...]"));
        };
        let raw = next.to_string_lossy();
        if !raw.trim().is_empty() {
          cli.idle_target.push(raw.into_owned());
        }
      }
      "--idle-sustain-secs" => {
        let Some(next) = args.next() else {
          return Err(String::from("--idle-sustain-secs requires a numeric value"));
        };
        let raw = next.to_string_lossy();
        cli.idle_sustain_secs = raw
          .trim()
          .parse::<u64>()
          .map_err(|_| format!("invalid --idle-sustain-secs value: {raw}"))?;
      }
      "--idle-rounds" => {
        let Some(next) = args.next() else {
          return Err(String::from("--idle-rounds requires a numeric value"));
        };
        let raw = next.to_string_lossy();
        cli.idle_rounds = raw
          .trim()
          .parse::<u32>()
          .map_err(|_| format!("invalid --idle-rounds value: {raw}"))?;
      }
      "--live" => cli.live = true,
      "--json" => cli.format = Format::Json,
      "--md" | "--markdown" => cli.format = Format::Markdown,
      // Cargo and libtest flags carry no meaning for a custom harness.
      "--bench" | "--profile" | "--test" | "--nocapture" | "--list" | "--ignored" => {}
      _ => {}
    }
  }
  if cli.idle_real && cli.idle_mock {
    return Err(String::from(
      "--idle-real and --idle-mock are mutually exclusive",
    ));
  }
  if !cli.idle_target.is_empty() && cli.idle_mock {
    return Err(String::from(
      "--idle-target and --idle-mock are mutually exclusive",
    ));
  }
  if cli.idle_rounds == 0 {
    return Err(String::from("--idle-rounds must be >= 1"));
  }
  Ok(cli)
}

/// Writes one file and reports the path.
fn write_file(path: &str, data: &[u8]) -> io::Result<()> {
  let file = File::create(path)?;
  let mut out = BufWriter::new(file);
  out.write_all(data)?;
  out.flush()
}

/// Persists JSON and Markdown next to `base` and returns both paths.
fn persist(base: &str, report: &BenchReport) -> io::Result<(String, String)> {
  let (json_path, md_path) = if let Some(stem) = base.strip_suffix(".json") {
    (format!("{stem}.json"), format!("{stem}.md"))
  } else if let Some(stem) = base.strip_suffix(".md") {
    (format!("{stem}.json"), format!("{stem}.md"))
  } else {
    (format!("{base}.json"), format!("{base}.md"))
  };
  let json = report
    .to_json()
    .map_err(|err| io::Error::other(err.to_string()))?;
  write_file(&json_path, json.as_bytes())?;
  write_file(&md_path, report.to_markdown().as_bytes())?;
  Ok((json_path, md_path))
}

/// Runs the harness.
fn real_main() -> Result<(), String> {
  let cli = parse_cli()?;
  let mut scale = if cli.idle_1m {
    Scale::idle_1m()
  } else if cli.smoke {
    Scale::smoke()
  } else {
    Scale::full()
  };
  if let Some(conn_cnt) = cli.idle_conn {
    scale = scale.with_idle_conn_cnt(conn_cnt);
  }
  let report = if cli.live {
    let endpoint = env::var("ANYDB_BENCH_ENDPOINT").unwrap_or_default();
    let rt = RuntimeBuilder::new()
      .build()
      .map_err(|err| format!("runtime: {err}"))?;
    let mut report = BenchReport::new("anydb live benchmark suite", "live", true);
    rt.block_on(Box::pin(live::run(&mut report, scale, &endpoint)))
      .map_err(|err| format!("live benchmark: {err}"))?;
    report
  } else if !cli.idle_target.is_empty() {
    let remote_cfg = RemoteIdleCfg::from_env(
      scale.idle_conn_cnt,
      &cli.idle_target,
      cli.idle_sustain_secs,
      cli.idle_rounds,
    )
    .map_err(|err| format!("remote idle config: {err}"))?;
    let mut report = BenchReport::new("anydb remote idle benchmark", "idle-remote", false);
    let _ = idle::run_remote_explicit(&mut report, &remote_cfg)
      .map_err(|err| format!("remote idle benchmark: {err}"))?;
    report
  } else if cli.idle_real {
    let mut report = BenchReport::new("anydb real idle benchmark", "idle-real", false);
    let _ = idle::run_real_explicit(&mut report, scale)
      .map_err(|err| format!("real idle benchmark: {err}"))?;
    report
  } else if cli.idle_mock {
    #[cfg(feature = "idle-mock")]
    {
      let mut report =
        BenchReport::new("anydb mock idle dehydration benchmark", "idle-mock", false);
      let _ = idle::run_mock_explicit(&mut report, scale)
        .map_err(|err| format!("mock idle benchmark: {err}"))?;
      report
    }
    #[cfg(not(feature = "idle-mock"))]
    {
      return Err(String::from(
        "--idle-mock requires compiling with `--features idle-mock`",
      ));
    }
  } else if cli.idle_1m {
    let mut report = BenchReport::new("anydb 1M idle dehydration benchmark", "idle-1m", false);
    let _ = idle::run(&mut report, scale).map_err(|err| format!("idle benchmark: {err}"))?;
    report
  } else {
    let rt = MockRuntime::new().map_err(|err| format!("mock runtime: {err}"))?;
    rt.block_on(Box::pin(run_all(scale, cli.smoke)))
      .map_err(|err| format!("benchmark: {err}"))?
  };
  let stdout = io::stdout();
  let mut out = BufWriter::new(stdout.lock());
  match cli.format {
    Format::Json => {
      let json = report.to_json().map_err(|err| err.to_string())?;
      writeln!(out, "{json}").map_err(|err| format!("stdout: {err}"))?;
    }
    Format::Markdown => {
      write!(out, "{}", report.to_markdown()).map_err(|err| format!("stdout: {err}"))?;
    }
  }
  out.flush().map_err(|err| format!("stdout: {err}"))?;
  if let Some(base) = cli.out.as_deref() {
    let (json_path, md_path) =
      persist(base, &report).map_err(|err| format!("write {base}: {err}"))?;
    let mut err_out = BufWriter::new(io::stderr());
    let _ = writeln!(err_out, "wrote {json_path} and {md_path}");
  }
  if !report.passed() {
    let mut err_out = BufWriter::new(io::stderr());
    for check in &report.check_li {
      if !check.passed {
        let _ = writeln!(err_out, "FAIL {}: {}", check.name, check.detail);
      }
    }
    return Err(String::from("benchmark assertions failed"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = BufWriter::new(io::stderr());
      let _ = writeln!(out, "anydb_bench: {message}");
      let _ = out.flush();
      ExitCode::FAILURE
    }
  }
}
