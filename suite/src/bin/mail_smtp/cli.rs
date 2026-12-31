//! Command line grammar of the live SMTP benchmark runner.

use std::env;

use anydb_bench::mail_smtp::{MailSmtpConfig, SmtpRole};

/// Default report base path.
pub(super) const DEFAULT_OUT: &str = "target/mail-report";

/// Usage message printed on `-h` / `--help`.
pub(super) const USAGE: &str = "\
Usage: mail_smtp [OPTIONS]

Measure SMTP throughput and TLS handshake latency across inbound_25,
submit_465 (implicit TLS), and submit_587 (STARTTLS).

Options:
  -h, --help                 Show this help message and exit
      --smoke                Use fast smoke sizing
      --json                 Print JSON instead of Markdown
      --out <base>           Output path base for <base>-mail.json and <base>-mail.md
      --host <host>          SMTP server host (default 127.0.0.1)
      --port-25 <port>       Inbound plaintext port (default 25)
      --port-465 <port>      Implicit-TLS submission port (default 465)
      --port-587 <port>      STARTTLS submission port (default 587)
      --roles <csv>          Roles: inbound_25,submit_465,submit_587
      --msg-bytes <n>        Message payload size in bytes
      --concurrency <csv>    Strictly ascending client concurrency list
      --rounds <n>           Measured rounds per group
      --round-secs <n>       Seconds per round
      --from <addr>          Envelope sender address
      --to <addr>            Envelope recipient address
      --auth-user <user>     Optional AUTH PLAIN username for submission ports
      --auth-pass <pass>     Optional AUTH PLAIN password for submission ports
      --tls-insecure         Skip TLS certificate verification
      --build-profile <name> Recorded build profile (perf, release, or debug)
";

/// Top-level action parsed from CLI flags.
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
  /// Optional build profile recorded in metadata.
  pub(super) build_profile: Option<String>,
  /// Benchmark configuration.
  pub(super) config: MailSmtpConfig,
}

/// Parses command line arguments sequentially so option values are never treated as flags.
pub(super) fn parse_cli() -> Result<CliAction, String> {
  let raw_li: Vec<String> = env::args().skip(1).collect();
  let mut help = false;
  let mut smoke = false;
  let mut json = false;
  let mut tls_insecure = false;
  let mut out = String::from(DEFAULT_OUT);
  let mut build_profile = None;
  let mut host = None;
  let mut port_25 = None;
  let mut port_465 = None;
  let mut port_587 = None;
  let mut role_li = None;
  let mut msg_bytes = None;
  let mut concurrency_li = None;
  let mut round_cnt = None;
  let mut round_secs = None;
  let mut from = None;
  let mut to = None;
  let mut auth_user = None;
  let mut auth_pass = None;

  let mut idx = 0;
  while idx < raw_li.len() {
    let arg = raw_li[idx].as_str();
    match arg {
      "-h" | "--help" => {
        help = true;
        break;
      }
      "--smoke" => smoke = true,
      "--json" => json = true,
      "--tls-insecure" => tls_insecure = true,
      "--out" => out = take_value(&raw_li, &mut idx, arg)?,
      "--host" => host = Some(take_value(&raw_li, &mut idx, arg)?),
      "--port-25" => port_25 = Some(parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--port-465" => port_465 = Some(parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--port-587" => port_587 = Some(parse_u16(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--roles" => role_li = Some(parse_roles(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--msg-bytes" => msg_bytes = Some(parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--concurrency" => {
        concurrency_li = Some(parse_usize_csv(&take_value(&raw_li, &mut idx, arg)?, arg)?);
      }
      "--rounds" => round_cnt = Some(parse_usize(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--round-secs" => round_secs = Some(parse_u64(&take_value(&raw_li, &mut idx, arg)?, arg)?),
      "--from" => from = Some(take_value(&raw_li, &mut idx, arg)?),
      "--to" => to = Some(take_value(&raw_li, &mut idx, arg)?),
      "--auth-user" => auth_user = Some(take_value(&raw_li, &mut idx, arg)?),
      "--auth-pass" => auth_pass = Some(take_value(&raw_li, &mut idx, arg)?),
      "--build-profile" => build_profile = Some(take_value(&raw_li, &mut idx, arg)?),
      _ => return Err(format!("unknown argument: {arg}")),
    }
    idx += 1;
  }
  if help {
    return Ok(CliAction::Help);
  }
  let mut config = if smoke {
    MailSmtpConfig::smoke()
  } else {
    MailSmtpConfig::full()
  };
  config.tls_insecure = tls_insecure;
  if let Some(val) = host {
    config.host = val;
  }
  if let Some(val) = port_25 {
    config.port_25 = val;
  }
  if let Some(val) = port_465 {
    config.port_465 = val;
  }
  if let Some(val) = port_587 {
    config.port_587 = val;
  }
  if let Some(val) = role_li {
    config.role_li = val;
  }
  if let Some(val) = msg_bytes {
    config.msg_bytes = val;
  }
  if let Some(val) = concurrency_li {
    config.concurrency_li = val;
  }
  if let Some(val) = round_cnt {
    config.round_cnt = val;
  }
  if let Some(val) = round_secs {
    config.round_secs = val;
  }
  if let Some(val) = from {
    config.from = val;
  }
  if let Some(val) = to {
    config.to = val;
  }
  config.auth_user = auth_user;
  config.auth_pass = auth_pass;
  config.validate().map_err(|err| err.to_string())?;
  Ok(CliAction::Run(Box::new(Cli {
    json,
    out,
    build_profile,
    config,
  })))
}

fn take_value(raw_li: &[String], idx: &mut usize, flag: &str) -> Result<String, String> {
  *idx += 1;
  raw_li
    .get(*idx)
    .cloned()
    .ok_or_else(|| format!("missing value for {flag}"))
}

fn parse_u16(text: &str, flag: &str) -> Result<u16, String> {
  text.trim().parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_u64(text: &str, flag: &str) -> Result<u64, String> {
  text.trim().parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_usize(text: &str, flag: &str) -> Result<usize, String> {
  text.trim().parse().map_err(|err| format!("{flag}: {err}"))
}

fn parse_usize_csv(text: &str, flag: &str) -> Result<Vec<usize>, String> {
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

fn parse_roles(text: &str, flag: &str) -> Result<Vec<SmtpRole>, String> {
  let mut out = Vec::new();
  for part in text.split(',') {
    let trimmed = part.trim();
    if trimmed.is_empty() {
      return Err(format!("{flag}: empty list entry"));
    }
    let role = SmtpRole::parse(trimmed).ok_or_else(|| format!("{flag}: unknown role {trimmed}"))?;
    out.push(role);
  }
  if out.is_empty() {
    return Err(format!("{flag}: empty list"));
  }
  Ok(out)
}
