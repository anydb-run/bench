//! Live SMTP throughput and TLS handshake benchmark runner.
//!
//! Files `<out>-mail.{json,md}` are written next to the standard-output report.

#[path = "mail_smtp/cli.rs"]
mod cli;

use std::{
  io::{self, BufWriter, Write},
  process::ExitCode,
};

use anydb_bench::{env_check::EnvInfo, mail_smtp, proc_util};
use cli::{CliAction, USAGE, parse_cli};
use hio::RuntimeBuilder;

fn progress(message: &str) {
  proc_util::progress(None, message);
}

/// Writes the JSON and Markdown reports next to `out`.
fn persist(out: &str, json: &str, markdown: &str) -> Result<(String, String), String> {
  let stem = proc_util::report_base(out);
  let json_path = format!("{stem}-mail.json");
  let md_path = format!("{stem}-mail.md");
  proc_util::write_file(&json_path, json.as_bytes())?;
  proc_util::write_file(&md_path, markdown.as_bytes())?;
  Ok((json_path, md_path))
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
    "mail_smtp host={} roles={} msg_bytes={} concurrency={} round_cnt={} round_secs={}",
    cli.config.host,
    cli.config.role_li.len(),
    cli.config.msg_bytes,
    cli.config.concurrency_li.len(),
    cli.config.round_cnt,
    cli.config.round_secs
  ));
  let report = rt
    .block_on(Box::pin(mail_smtp::run(&cli.config)))
    .map_err(|err| err.to_string())?;
  progress(&format!(
    "mail_smtp groups={} passed={}",
    report.group_li.len(),
    report.passed()
  ));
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
    return Err(String::from("mail_smtp benchmark assertions failed"));
  }
  Ok(())
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(message) => {
      let mut out = BufWriter::new(io::stderr());
      let _ = writeln!(out, "mail_smtp: {message}");
      let _ = out.flush();
      ExitCode::FAILURE
    }
  }
}
