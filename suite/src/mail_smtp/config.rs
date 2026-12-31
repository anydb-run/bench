//! Workload configuration for the live SMTP benchmark.

use std::fmt;

use crate::error::{Error, Result};

/// Default target SMTP host.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default inbound MX port (plaintext).
pub const DEFAULT_PORT_25: u16 = 25;
/// Default implicit-TLS submission port.
pub const DEFAULT_PORT_465: u16 = 465;
/// Default `STARTTLS` submission port.
pub const DEFAULT_PORT_587: u16 = 587;
/// Default full-run message body size in bytes (16 KiB).
pub const FULL_MSG_BYTES: usize = 16 * 1024;
/// Default smoke-run message body size in bytes (1 KiB).
pub const SMOKE_MSG_BYTES: usize = 1024;
/// Default full-run concurrency ladder.
pub const FULL_CONCURRENCY_LI: [usize; 3] = [1, 8, 32];
/// Default smoke-run concurrency ladder.
pub const SMOKE_CONCURRENCY_LI: [usize; 2] = [1, 4];
/// Default full-run round count per group.
pub const FULL_ROUND_CNT: usize = 3;
/// Default smoke-run round count per group.
pub const SMOKE_ROUND_CNT: usize = 1;
/// Default full-run duration per round in seconds.
pub const FULL_ROUND_SECS: u64 = 15;
/// Default smoke-run duration per round in seconds.
pub const SMOKE_ROUND_SECS: u64 = 1;
/// Default envelope sender address.
pub const DEFAULT_FROM: &str = "bench-from@example.test";
/// Default envelope recipient address.
pub const DEFAULT_TO: &str = "bench-to@example.test";

/// SMTP listener role exercised by one benchmark group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SmtpRole {
  /// Plaintext inbound MX on port 25.
  Inbound25,
  /// Implicit-TLS submission on port 465.
  Submit465,
  /// Explicit `STARTTLS` submission on port 587.
  Submit587,
}

impl SmtpRole {
  /// Canonical role label used in CLI flags and JSON reports.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Inbound25 => "inbound_25",
      Self::Submit465 => "submit_465",
      Self::Submit587 => "submit_587",
    }
  }

  /// Parses a role label from CLI input.
  #[must_use]
  pub fn parse(text: &str) -> Option<Self> {
    match text.trim() {
      "inbound_25" => Some(Self::Inbound25),
      "submit_465" => Some(Self::Submit465),
      "submit_587" => Some(Self::Submit587),
      _ => None,
    }
  }

  /// Whether this role performs a TLS handshake.
  #[must_use]
  pub const fn uses_tls(self) -> bool {
    matches!(self, Self::Submit465 | Self::Submit587)
  }
}

/// Complete configuration for one `mail_smtp` benchmark run.
#[derive(Clone, PartialEq, Eq)]
pub struct MailSmtpConfig {
  /// Mode label (`full` or `smoke`).
  pub mode: String,
  /// Target SMTP server host or IP address.
  pub host: String,
  /// Port for [`SmtpRole::Inbound25`].
  pub port_25: u16,
  /// Port for [`SmtpRole::Submit465`].
  pub port_465: u16,
  /// Port for [`SmtpRole::Submit587`].
  pub port_587: u16,
  /// Roles swept during the benchmark.
  pub role_li: Vec<SmtpRole>,
  /// Deterministic message payload size in bytes.
  pub msg_bytes: usize,
  /// Strictly ascending client concurrency levels.
  pub concurrency_li: Vec<usize>,
  /// Measured rounds per `(role, concurrency)` group.
  pub round_cnt: usize,
  /// Duration of each round in seconds.
  pub round_secs: u64,
  /// Envelope sender address.
  pub from: String,
  /// Envelope recipient address.
  pub to: String,
  /// Optional username for `AUTH PLAIN` on submission roles.
  pub auth_user: Option<String>,
  /// Optional password for `AUTH PLAIN` on submission roles.
  pub auth_pass: Option<String>,
  /// Whether to skip TLS certificate verification.
  pub tls_insecure: bool,
}

impl fmt::Debug for MailSmtpConfig {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let redacted_pass = self.auth_pass.as_ref().map(|_| "<redacted>");
    f.debug_struct("MailSmtpConfig")
      .field("mode", &self.mode)
      .field("host", &self.host)
      .field("port_25", &self.port_25)
      .field("port_465", &self.port_465)
      .field("port_587", &self.port_587)
      .field("role_li", &self.role_li)
      .field("msg_bytes", &self.msg_bytes)
      .field("concurrency_li", &self.concurrency_li)
      .field("round_cnt", &self.round_cnt)
      .field("round_secs", &self.round_secs)
      .field("from", &self.from)
      .field("to", &self.to)
      .field("auth_user", &self.auth_user)
      .field("auth_pass", &redacted_pass)
      .field("tls_insecure", &self.tls_insecure)
      .finish()
  }
}

impl MailSmtpConfig {
  /// Full benchmark preset.
  #[must_use]
  pub fn full() -> Self {
    Self {
      mode: String::from("full"),
      host: String::from(DEFAULT_HOST),
      port_25: DEFAULT_PORT_25,
      port_465: DEFAULT_PORT_465,
      port_587: DEFAULT_PORT_587,
      role_li: vec![
        SmtpRole::Inbound25,
        SmtpRole::Submit465,
        SmtpRole::Submit587,
      ],
      msg_bytes: FULL_MSG_BYTES,
      concurrency_li: FULL_CONCURRENCY_LI.to_vec(),
      round_cnt: FULL_ROUND_CNT,
      round_secs: FULL_ROUND_SECS,
      from: String::from(DEFAULT_FROM),
      to: String::from(DEFAULT_TO),
      auth_user: None,
      auth_pass: None,
      tls_insecure: false,
    }
  }

  /// Fast smoke preset for verification runs.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
      mode: String::from("smoke"),
      host: String::from(DEFAULT_HOST),
      port_25: DEFAULT_PORT_25,
      port_465: DEFAULT_PORT_465,
      port_587: DEFAULT_PORT_587,
      role_li: vec![
        SmtpRole::Inbound25,
        SmtpRole::Submit465,
        SmtpRole::Submit587,
      ],
      msg_bytes: SMOKE_MSG_BYTES,
      concurrency_li: SMOKE_CONCURRENCY_LI.to_vec(),
      round_cnt: SMOKE_ROUND_CNT,
      round_secs: SMOKE_ROUND_SECS,
      from: String::from(DEFAULT_FROM),
      to: String::from(DEFAULT_TO),
      auth_user: None,
      auth_pass: None,
      tls_insecure: false,
    }
  }

  /// Target port configured for `role`.
  #[must_use]
  pub const fn port_for(&self, role: SmtpRole) -> u16 {
    match role {
      SmtpRole::Inbound25 => self.port_25,
      SmtpRole::Submit465 => self.port_465,
      SmtpRole::Submit587 => self.port_587,
    }
  }

  /// Total number of `(role, concurrency)` groups expected in the report.
  #[must_use]
  pub fn expected_group_cnt(&self) -> usize {
    self.role_li.len() * self.concurrency_li.len()
  }

  /// Whether `AUTH PLAIN` credentials are configured.
  #[must_use]
  pub const fn has_auth(&self) -> bool {
    self.auth_user.is_some() && self.auth_pass.is_some()
  }

  /// Whether any enabled role requires TLS.
  #[must_use]
  pub fn needs_tls(&self) -> bool {
    self.role_li.iter().any(|role| role.uses_tls())
  }

  /// Validates the configuration before opening any socket.
  ///
  /// # Errors
  ///
  /// Returns [`Error::Input`] naming the first invalid parameter.
  pub fn validate(&self) -> Result<()> {
    if self.host.trim().is_empty() {
      return Err(input_err("host must not be empty"));
    }
    if self.role_li.is_empty() {
      return Err(input_err("role_li must not be empty"));
    }
    for &role in &self.role_li {
      if self.port_for(role) == 0 {
        return Err(input_err(format!(
          "port for {} must be positive",
          role.name()
        )));
      }
    }
    if self.msg_bytes == 0 {
      return Err(input_err("msg_bytes must be positive"));
    }
    if self.concurrency_li.is_empty() {
      return Err(input_err("concurrency_li must not be empty"));
    }
    if self.concurrency_li.contains(&0) {
      return Err(input_err("concurrency_li entries must be positive"));
    }
    if self
      .concurrency_li
      .windows(2)
      .any(|pair| pair[0] >= pair[1])
    {
      return Err(input_err("concurrency_li must be strictly ascending"));
    }
    if self.round_cnt == 0 {
      return Err(input_err("round_cnt must be positive"));
    }
    if self.round_secs == 0 {
      return Err(input_err("round_secs must be positive"));
    }
    validate_addr("from", &self.from)?;
    validate_addr("to", &self.to)?;
    if self.auth_user.is_some() != self.auth_pass.is_some() {
      return Err(input_err("auth_user and auth_pass must be set together"));
    }
    Ok(())
  }
}

/// Validates a single SMTP envelope address against control characters.
fn validate_addr(label: &str, value: &str) -> Result<()> {
  let trimmed = value.trim();
  if trimmed.is_empty() {
    return Err(input_err(format!("{label} must not be empty")));
  }
  if trimmed
    .bytes()
    .any(|byte| matches!(byte, b'\r' | b'\n' | b'<' | b'>'))
  {
    return Err(input_err(format!("{label} contains forbidden character")));
  }
  Ok(())
}

/// Builds one configuration input error.
fn input_err(message: impl Into<String>) -> Error {
  Error::Input(message.into())
}
