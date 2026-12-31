//! Minimal async SMTP client supporting plaintext, implicit TLS, and `STARTTLS`.

use std::time::{Duration, Instant};

use hio::{
  buf::{AsyncReadRent, LocalBufMut, WriteRentExt},
  cert::client::{ClientVerifyMode, tls_connector},
  current_net_core,
  tcp::{TcpStream, connect_host},
  time::timeout,
  tls::{TlsConnector, TlsStream},
};

use crate::{
  error::{Error, Result},
  mail_smtp::config::{MailSmtpConfig, SmtpRole},
};

/// Per-session timeout guarding every SMTP transaction.
const SESSION_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum bytes read per socket syscall.
const READ_CHUNK_BYTES: usize = 4096;
/// Maximum bytes allowed in a single SMTP reply line.
const MAX_LINE_BYTES: usize = 64 * 1024;
/// Maximum bytes sent per write call during `DATA`.
const WRITE_CHUNK_BYTES: usize = 64 * 1024;
/// Standard Base64 alphabet for `AUTH PLAIN`.
const B64_TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Timing and byte count captured from one completed SMTP send transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SendSample {
  /// End-to-end transaction latency in nanoseconds.
  pub lat_ns: u64,
  /// TLS handshake latency in nanoseconds for TLS-enabled roles.
  pub tls_ns: Option<u64>,
  /// Payload bytes transmitted in the message body.
  pub bytes: u64,
}

/// Builds a shared `TlsConnector` respecting `tls_insecure`.
///
/// # Errors
///
/// Returns [`Error::Wire`] when system trust roots or TLS setup fail.
pub fn build_tls_connector(tls_insecure: bool) -> Result<TlsConnector> {
  let mode = if tls_insecure {
    ClientVerifyMode::NoVerify
  } else {
    ClientVerifyMode::VerifyFull
  };
  tls_connector(mode, current_net_core().shared_pool())
    .map_err(|err| Error::Wire(format!("smtp tls connector: {err}")))
}

/// Executes one complete SMTP delivery according to `role`.
///
/// # Errors
///
/// Returns a transport, TLS, timeout, or SMTP status error.
pub async fn send_one(
  config: &MailSmtpConfig,
  role: SmtpRole,
  connector: Option<&TlsConnector>,
  payload: &[u8],
) -> Result<SendSample> {
  timeout(
    SESSION_TIMEOUT,
    send_one_inner(config, role, connector, payload),
  )
  .await
  .map_err(|_| Error::Wire(format!("smtp {} timed out", role.name())))?
}

/// Inner SMTP state machine executed under [`SESSION_TIMEOUT`].
async fn send_one_inner(
  config: &MailSmtpConfig,
  role: SmtpRole,
  connector: Option<&TlsConnector>,
  payload: &[u8],
) -> Result<SendSample> {
  let start = Instant::now();
  let port = config.port_for(role);
  let mut client = SmtpClient::connect(&config.host, port).await?;
  let mut tls_ns = None;

  match role {
    SmtpRole::Inbound25 => {
      client.expect_reply(220, "greeting").await?;
      client.ehlo().await?;
    }
    SmtpRole::Submit465 => {
      let tls =
        connector.ok_or_else(|| Error::Wire(String::from("submit_465 requires tls connector")))?;
      tls_ns = Some(client.upgrade_tls(tls, &config.host).await?);
      client.expect_reply(220, "greeting").await?;
      client.ehlo().await?;
      maybe_auth(&mut client, config).await?;
    }
    SmtpRole::Submit587 => {
      let tls =
        connector.ok_or_else(|| Error::Wire(String::from("submit_587 requires tls connector")))?;
      client.expect_reply(220, "greeting").await?;
      client.ehlo().await?;
      client.cmd_expect(b"STARTTLS\r\n", 220, "STARTTLS").await?;
      tls_ns = Some(client.upgrade_tls(tls, &config.host).await?);
      client.ehlo().await?;
      maybe_auth(&mut client, config).await?;
    }
  }

  let mail_from = format!("MAIL FROM:<{}>\r\n", config.from.trim());
  client
    .cmd_expect(mail_from.as_bytes(), 250, "MAIL FROM")
    .await?;
  let rcpt_to = format!("RCPT TO:<{}>\r\n", config.to.trim());
  client
    .cmd_expect(rcpt_to.as_bytes(), 250, "RCPT TO")
    .await?;
  client.cmd_expect(b"DATA\r\n", 354, "DATA").await?;
  let stuffed = dot_stuff(payload);
  client.write_raw(&stuffed).await?;
  client.write_raw(data_terminator(&stuffed)).await?;
  client.expect_reply(250, "DATA end").await?;
  let _ = client.cmd_expect(b"QUIT\r\n", 221, "QUIT").await;

  let lat_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
  Ok(SendSample {
    lat_ns: lat_ns.max(1),
    tls_ns,
    bytes: config.msg_bytes as u64,
  })
}

/// Sends `AUTH PLAIN` when both username and password are configured.
async fn maybe_auth(client: &mut SmtpClient, config: &MailSmtpConfig) -> Result<()> {
  let (Some(user), Some(pass)) = (config.auth_user.as_deref(), config.auth_pass.as_deref()) else {
    return Ok(());
  };
  let mut raw = Vec::with_capacity(user.len() + pass.len() + 2);
  raw.push(0);
  raw.extend_from_slice(user.as_bytes());
  raw.push(0);
  raw.extend_from_slice(pass.as_bytes());
  let cmd = format!("AUTH PLAIN {}\r\n", base64_encode(&raw));
  client.cmd_expect(cmd.as_bytes(), 235, "AUTH PLAIN").await
}

/// Escapes leading periods per RFC 5321 section 4.5.2 transparency rules.
#[must_use]
pub fn dot_stuff(raw: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(raw.len());
  let mut at_line_start = true;
  let mut prev_cr = false;
  for &byte in raw {
    if at_line_start && byte == b'.' {
      out.push(b'.');
    }
    out.push(byte);
    at_line_start = prev_cr && byte == b'\n';
    prev_cr = byte == b'\r';
  }
  out
}

/// Returns the RFC 5321 end-of-data sequence for an already dot-stuffed body.
#[must_use]
pub fn data_terminator(stuffed: &[u8]) -> &'static [u8] {
  if stuffed.ends_with(b"\r\n") {
    b".\r\n"
  } else {
    b"\r\n.\r\n"
  }
}

/// Builds a deterministic CRLF-delimited RFC 5322 message of `msg_bytes` bytes.
#[must_use]
pub fn build_message_payload(from: &str, to: &str, msg_bytes: usize) -> Vec<u8> {
  let header = format!(
    "From: <{}>\r\nTo: <{}>\r\nSubject: anydb mail_smtp benchmark\r\n\r\n",
    from.trim(),
    to.trim()
  );
  if msg_bytes <= header.len() {
    let mut out = header.as_bytes()[..msg_bytes].to_vec();
    // Avoid leaving a lone trailing CR when truncation splits a CRLF pair.
    while out.last() == Some(&b'\r') {
      out.pop();
    }
    return out;
  }
  let mut out = Vec::with_capacity(msg_bytes);
  out.extend_from_slice(header.as_bytes());
  let mut col = 0_usize;
  while out.len() < msg_bytes {
    let rem = msg_bytes - out.len();
    if col >= 72 && rem >= 2 {
      out.extend_from_slice(b"\r\n");
      col = 0;
    } else {
      out.push(b'a' + (col % 26) as u8);
      col += 1;
    }
  }
  out
}

/// Active transport backing one [`SmtpClient`].
enum SmtpIo {
  Plain(TcpStream),
  Tls(TlsStream<TcpStream>),
}

/// Minimal buffered SMTP client over `hio` TCP and TLS streams.
struct SmtpClient {
  io: Option<SmtpIo>,
  buf: Vec<u8>,
  pos: usize,
}

impl SmtpClient {
  /// Connects a plaintext TCP stream to `host:port`.
  async fn connect(host: &str, port: u16) -> Result<Self> {
    let tcp = connect_host(host, port).await.map_err(Error::Io)?;
    Ok(Self {
      io: Some(SmtpIo::Plain(tcp)),
      buf: Vec::with_capacity(READ_CHUNK_BYTES),
      pos: 0,
    })
  }

  /// Upgrades plaintext TCP to TLS, rejecting buffered plaintext bytes (RFC 3207).
  async fn upgrade_tls(&mut self, connector: &TlsConnector, sni: &str) -> Result<u64> {
    if self.pos < self.buf.len() {
      return Err(Error::Wire(String::from(
        "unexpected buffered plaintext bytes before TLS upgrade",
      )));
    }
    let Some(SmtpIo::Plain(tcp)) = self.io.take() else {
      return Err(Error::Wire(String::from(
        "expected plaintext stream before TLS upgrade",
      )));
    };
    let start = Instant::now();
    let tls = connector
      .connect(sni, tcp)
      .await
      .map_err(|err| Error::Wire(format!("smtp tls handshake: {err}")))?;
    let elapsed_ns = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
    self.buf.clear();
    self.pos = 0;
    self.io = Some(SmtpIo::Tls(tls));
    Ok(elapsed_ns.max(1))
  }

  /// Writes `data` in bounded chunks across the active transport.
  async fn write_raw(&mut self, data: &[u8]) -> Result<()> {
    for chunk in data.chunks(WRITE_CHUNK_BYTES) {
      let mut tx = LocalBufMut::with_cap(chunk.len());
      tx.put_slice(chunk);
      let frozen = tx.freeze();
      let io = self
        .io
        .as_mut()
        .ok_or_else(|| Error::Wire(String::from("smtp stream closed")))?;
      let res = match io {
        SmtpIo::Plain(tcp) => tcp.write_all(frozen).await.0,
        SmtpIo::Tls(tls) => tls.write_all(frozen).await.0,
      };
      res.map_err(Error::Io)?;
    }
    Ok(())
  }

  /// Reads one LF-terminated reply line bounded by [`MAX_LINE_BYTES`].
  async fn read_line(&mut self) -> Result<String> {
    loop {
      let unread = &self.buf[self.pos..];
      if let Some(rel) = unread.iter().position(|&b| b == b'\n') {
        let len = rel + 1;
        if len > MAX_LINE_BYTES {
          return Err(Error::Wire(format!(
            "smtp reply line exceeds {MAX_LINE_BYTES} bytes"
          )));
        }
        let line = String::from_utf8(unread[..len].to_vec())
          .map_err(|err| Error::Wire(format!("smtp non-utf8 reply: {err}")))?;
        self.pos += len;
        if self.pos == self.buf.len() {
          self.buf.clear();
          self.pos = 0;
        }
        return Ok(line);
      }
      if unread.len() >= MAX_LINE_BYTES {
        return Err(Error::Wire(format!(
          "smtp reply line exceeds {MAX_LINE_BYTES} bytes"
        )));
      }
      if self.pos > 0 {
        self.buf.drain(..self.pos);
        self.pos = 0;
      }
      let rx = LocalBufMut::with_cap(READ_CHUNK_BYTES);
      let io = self
        .io
        .as_mut()
        .ok_or_else(|| Error::Wire(String::from("smtp stream closed")))?;
      let (res, out) = match io {
        SmtpIo::Plain(tcp) => tcp.read(rx).await,
        SmtpIo::Tls(tls) => tls.read(rx).await,
      };
      let n = res.map_err(Error::Io)?;
      if n == 0 {
        return Err(Error::Wire(String::from(
          "unexpected EOF waiting for SMTP reply",
        )));
      }
      self.buf.extend_from_slice(&out.as_slice()[..n]);
    }
  }

  /// Reads a single- or multi-line reply and returns its numeric status code.
  async fn read_reply(&mut self) -> Result<u16> {
    let mut first_code: Option<u16> = None;
    loop {
      let line = self.read_line().await?;
      let (code, more) = parse_reply_line(&line)
        .ok_or_else(|| Error::Wire(format!("malformed smtp reply: {}", line.trim_end())))?;
      if let Some(prev) = first_code {
        if code != prev {
          return Err(Error::Wire(format!(
            "inconsistent multiline smtp reply code: expected {prev}, got {code}"
          )));
        }
      } else {
        first_code = Some(code);
      }
      if !more {
        return Ok(code);
      }
    }
  }

  /// Reads a reply and verifies it equals `expected`.
  async fn expect_reply(&mut self, expected: u16, stage: &str) -> Result<()> {
    let got = self.read_reply().await?;
    if got != expected {
      return Err(Error::Wire(format!(
        "smtp {stage}: expected {expected}, got {got}"
      )));
    }
    Ok(())
  }

  /// Sends one command line and asserts the reply code equals `expected`.
  async fn cmd_expect(&mut self, cmd: &[u8], expected: u16, stage: &str) -> Result<()> {
    self.write_raw(cmd).await?;
    self.expect_reply(expected, stage).await
  }

  /// Sends `EHLO bench.local` and requires reply `250`.
  async fn ehlo(&mut self) -> Result<()> {
    self.cmd_expect(b"EHLO bench.local\r\n", 250, "EHLO").await
  }
}

/// Parses an SMTP reply line into `(code, has_more)`.
fn parse_reply_line(line: &str) -> Option<(u16, bool)> {
  let bytes = line.as_bytes();
  if bytes.len() < 3 || !bytes[..3].iter().all(u8::is_ascii_digit) {
    return None;
  }
  let code =
    u16::from(bytes[0] - b'0') * 100 + u16::from(bytes[1] - b'0') * 10 + u16::from(bytes[2] - b'0');
  let more = match bytes.get(3).copied() {
    Some(b'-') => true,
    Some(b' ' | b'\r' | b'\n') | None => false,
    Some(_) => return None,
  };
  Some((code, more))
}

/// Encodes `input` as standard Base64 with `=` padding.
fn base64_encode(input: &[u8]) -> String {
  let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
  for chunk in input.chunks(3) {
    let b0 = u32::from(chunk[0]);
    let b1 = u32::from(chunk.get(1).copied().unwrap_or(0));
    let b2 = u32::from(chunk.get(2).copied().unwrap_or(0));
    let triple = (b0 << 16) | (b1 << 8) | b2;
    out.push(B64_TABLE[((triple >> 18) & 0x3f) as usize] as char);
    out.push(B64_TABLE[((triple >> 12) & 0x3f) as usize] as char);
    if chunk.len() > 1 {
      out.push(B64_TABLE[((triple >> 6) & 0x3f) as usize] as char);
    } else {
      out.push('=');
    }
    if chunk.len() > 2 {
      out.push(B64_TABLE[(triple & 0x3f) as usize] as char);
    } else {
      out.push('=');
    }
  }
  out
}
