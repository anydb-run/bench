//! Live mixed-object S3 benchmark runner.
//!
//! ```text
//! cargo run -p anydb_bench --bin s3 -- --smoke
//! cargo run -p anydb_bench --bin s3 -- --out target/s3-report
//! cargo run -p anydb_bench --bin s3 -- --host 127.0.0.1 --port 9010 --region us-east-1
//! ```
//!
//! The runner creates an isolated bucket on the endpoint, seeds the
//! deterministic object set, measures the `(size, distribution, mix,
//! concurrency)` matrix with cold and warm rounds, audits the
//! cancel-after-first-chunk paths and releases only the resources it created.
//! Files `<out>-s3.{json,md}` are written next to the standard-output report.

#[path = "s3/cli.rs"]
mod cli;

use std::{
  io::{self, BufWriter, Write},
  process::ExitCode,
};

use anydb_bench::{
  env_check::EnvInfo,
  proc_util,
  s3::{self, report::persist_files},
};
use cli::{CliAction, USAGE, parse_cli};
use hio::RuntimeBuilder;

fn progress(message: &str) {
  proc_util::progress(None, message);
}

/// Writes the JSON and Markdown reports next to `out`.
fn persist(out: &str, json: &str, markdown: &str) -> Result<(String, String), String> {
  persist_files(out, json, markdown).map_err(|err| err.to_string())
}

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
    CliAction::Run(cli) => *cli,
  };
  let rt = RuntimeBuilder::new()
    .build()
    .map_err(|err| format!("runtime: {err}"))?;
  let env_info = rt.block_on(Box::pin(EnvInfo::run_preflight(
    &rt,
    cli.build_profile.as_deref(),
    None,
  )));
  progress(&env_info.summary_line());
  for warn in &env_info.warning_li {
    progress(&format!("WARN {warn}"));
  }
  env_info.ensure_ready().map_err(|err| err.to_string())?;
  progress(&format!(
    "s3 objects={} sizes={} concurrency={} round_cnt={} round_secs={} window_bytes={}",
    cli.config.obj_cnt,
    cli.config.size_li.len(),
    cli.config.concurrency_li.len(),
    cli.config.round_cnt,
    cli.config.round_secs,
    cli.config.stream_window_bytes
  ));
  let mut report = rt
    .block_on(Box::pin(s3::run_with_opt(&cli.config, &cli.opt)))
    .map_err(|err| err.to_string())?;
  report.target = cli.target;
  progress(&format!(
    "s3 bucket={} seeded={} groups={} valid={} ryow={} cancel={} cleanup={}",
    report.bucket,
    report.seeded_obj_cnt,
    report.group_li.len(),
    report.valid_group_cnt(),
    report.ryow_passed,
    report.cancel.is_ok(),
    report.cleanup.clean
  ));
  if let Some(err) = &report.cleanup.cleanup_err {
    progress(&format!("WARN cleanup failed: {err}"));
  }
  let json = report.to_json().map_err(|err| err.to_string())?;
  let mut markdown = report.to_markdown();
  env_info.write_markdown(&mut markdown);
  let (json_path, md_path) = persist(&cli.out, &json, &markdown)?;
  progress(&format!("wrote {json_path} and {md_path}"));
  let mut stdout = BufWriter::new(io::stdout().lock());
  if cli.json {
    writeln!(stdout, "{json}").map_err(|err| format!("stdout: {err}"))?;
  } else {
    stdout
      .write_all(markdown.as_bytes())
      .map_err(|err| format!("stdout: {err}"))?;
  }
  stdout.flush().map_err(|err| format!("stdout: {err}"))?;
  if !report.passed() {
    if let Some(err) = &report.cleanup.cleanup_err {
      return Err(format!("s3 benchmark assertions failed (cleanup: {err})"));
    }
    return Err(String::from("s3 benchmark assertions failed"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = BufWriter::new(io::stderr());
      let _ = writeln!(out, "s3: {message}");
      let _ = out.flush();
      ExitCode::FAILURE
    }
  }
}
