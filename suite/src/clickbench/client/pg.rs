//! Minimal blocking PostgreSQL v3 simple-query client.
//!
//! The benchmark only needs sequential text queries, so this client skips the
//! extended protocol, TLS and pipelining. It supports trust, cleartext, MD5 and
//! SCRAM-SHA-256 authentication, matching the live `anydbd` bootstrap.

use core::str::from_utf8;
use std::{
  io::{Read, Write},
  net::{Shutdown, TcpStream},
  time::Duration,
};

use anydb_pg_proto::{ClientExchange, SCRAM_SHA_256, md5_password};

use crate::{
  clickbench::client::{ClientCfg, ColumnDesc, QueryOut, pg_type_name, proto},
  error::{Error, Result},
  proc_util,
};

/// One authenticated PostgreSQL connection.
#[derive(Debug)]
pub struct PgClient {
  /// Framed transport.
  stream: TcpStream,
  /// Login role, reused by MD5 authentication.
  user: String,
  /// Login password.
  password: String,
}

impl PgClient {
  /// Dials and authenticates against `cfg`.
  ///
  /// # Errors
  ///
  /// Returns a network, protocol or authentication failure.
  pub fn connect(cfg: &ClientCfg) -> Result<Self> {
    let stream = proc_util::connect_tcp(
      cfg.host.as_str(),
      cfg.port,
      Duration::from_secs(cfg.timeout_s),
    )
    .map_err(Error::Net)?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(cfg.timeout_s)))?;
    stream.set_write_timeout(Some(Duration::from_secs(cfg.timeout_s)))?;
    let mut client = Self {
      stream,
      user: cfg.user.clone(),
      password: cfg.password.clone(),
    };
    client.startup(cfg)?;
    client.authenticate()?;
    Ok(client)
  }

  /// Runs one simple-query statement and collects every row.
  ///
  /// # Errors
  ///
  /// Returns a network or server error.
  pub fn query(&mut self, sql: &str) -> Result<QueryOut> {
    let mut body = Vec::with_capacity(sql.len() + 1);
    body.extend_from_slice(sql.as_bytes());
    body.push(0);
    self.write_frame(b'Q', &body)?;
    self.stream.flush()?;

    let mut column_li = Vec::new();
    let mut row_li = Vec::new();
    let mut tag = String::from("OK");
    let mut server_error = None;
    loop {
      let (message_tag, message) = self.read_frame()?;
      match message_tag {
        b'T' => {
          column_li = proto::pg_row_description(&message)?
            .into_iter()
            .map(|column| ColumnDesc {
              name: column.name,
              type_code: column.type_oid,
              type_name: pg_type_name(column.type_oid),
            })
            .collect();
        }
        b'D' => row_li.push(proto::pg_data_row(&message)?),
        b'C' => tag = cstr(&message),
        b'E' => {
          if server_error.is_none() {
            server_error = Some(proto::pg_error(&message));
          }
        }
        b'Z' => break,
        _ => {}
      }
    }
    if let Some((sqlstate, message)) = server_error {
      return Err(Error::Wire(format!("{sqlstate}: {message}")));
    }
    Ok(QueryOut {
      column_li,
      row_li,
      tag,
    })
  }

  /// Runs one statement and discards its rows.
  ///
  /// # Errors
  ///
  /// Returns a network or server error.
  pub fn execute(&mut self, sql: &str) -> Result<QueryOut> {
    self.query(sql)
  }

  /// Sends `Terminate` and closes the transport.
  pub fn close(&mut self) {
    let _ = self.write_frame(b'X', &[]);
    let _ = self.stream.flush();
    let _ = self.stream.shutdown(Shutdown::Both);
  }

  /// Sends the startup packet.
  fn startup(&mut self, cfg: &ClientCfg) -> Result<()> {
    let mut body = Vec::with_capacity(96);
    body.extend_from_slice(&196_608_i32.to_be_bytes());
    for (key, value) in [
      ("user", cfg.user.as_str()),
      ("database", cfg.db.as_str()),
      ("application_name", "anydb_bench"),
      ("client_encoding", "UTF8"),
    ] {
      body.extend_from_slice(key.as_bytes());
      body.push(0);
      body.extend_from_slice(value.as_bytes());
      body.push(0);
    }
    body.push(0);
    let len =
      i32::try_from(body.len() + 4).map_err(|err| Error::Wire(format!("startup packet: {err}")))?;
    self.stream.write_all(&len.to_be_bytes())?;
    self.stream.write_all(&body)?;
    self.stream.flush()?;
    Ok(())
  }

  /// Completes authentication and drains the startup parameters.
  fn authenticate(&mut self) -> Result<()> {
    let mut exchange: Option<ClientExchange> = None;
    let mut authenticated = false;
    loop {
      let (tag, body) = self.read_frame()?;
      match tag {
        b'R' => {
          self.handle_auth(&body, &mut exchange, &mut authenticated)?;
        }
        b'E' => {
          let (sqlstate, message) = proto::pg_error(&body);
          return Err(Error::Wire(format!("{sqlstate}: {message}")));
        }
        b'Z' => break,
        _ => {}
      }
    }
    if authenticated {
      Ok(())
    } else {
      Err(Error::Wire(String::from(
        "PostgreSQL server finished startup without AuthenticationOk",
      )))
    }
  }

  /// Handles one authentication request.
  fn handle_auth(
    &mut self,
    body: &[u8],
    exchange: &mut Option<ClientExchange>,
    authenticated: &mut bool,
  ) -> Result<()> {
    if body.len() < 4 {
      return Err(Error::Wire(String::from("truncated authentication frame")));
    }
    let code = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
    match code {
      0 => {
        *authenticated = true;
        Ok(())
      }
      3 => {
        let password = self.password.clone();
        self.send_password(password.as_bytes())
      }
      5 => {
        if body.len() < 8 {
          return Err(Error::Wire(String::from("truncated MD5 salt")));
        }
        let salt = [body[4], body[5], body[6], body[7]];
        let hashed = md5_password(self.password.as_bytes(), &self.user, salt);
        self.send_password(hashed.as_bytes())
      }
      10 => {
        let method_li = cstr_li(&body[4..]);
        if !method_li.iter().any(|method| method == SCRAM_SHA_256) {
          return Err(Error::Wire(String::from(
            "server offered no SCRAM-SHA-256 mechanism",
          )));
        }
        let client = ClientExchange::new(&self.user, &self.password)
          .map_err(|err| Error::Wire(format!("SCRAM: {err}")))?;
        let first = client.first();
        let mut message = Vec::with_capacity(SCRAM_SHA_256.len() + first.len() + 6);
        message.extend_from_slice(SCRAM_SHA_256.as_bytes());
        message.push(0);
        let len =
          i32::try_from(first.len()).map_err(|err| Error::Wire(format!("SASL initial: {err}")))?;
        message.extend_from_slice(&len.to_be_bytes());
        message.extend_from_slice(first.as_bytes());
        *exchange = Some(client);
        self.write_frame(b'p', &message)?;
        self.stream.flush()?;
        Ok(())
      }
      11 => {
        let server_first =
          from_utf8(&body[4..]).map_err(|err| Error::Wire(format!("SCRAM server-first: {err}")))?;
        let client = exchange
          .as_mut()
          .ok_or_else(|| Error::Wire(String::from("unexpected SASL continuation")))?;
        let final_message = client
          .final_message(server_first)
          .map_err(|err| Error::Wire(format!("SCRAM: {err}")))?;
        self.write_frame(b'p', final_message.as_bytes())?;
        self.stream.flush()?;
        Ok(())
      }
      12 => {
        let server_final =
          from_utf8(&body[4..]).map_err(|err| Error::Wire(format!("SCRAM server-final: {err}")))?;
        let client: &mut ClientExchange = exchange
          .as_mut()
          .ok_or_else(|| Error::Wire(String::from("unexpected SASL completion")))?;
        client
          .verify_server_final(server_final)
          .map_err(|err| Error::Wire(format!("SCRAM: {err}")))
      }
      other => Err(Error::Wire(format!(
        "unsupported PostgreSQL authentication code {other}"
      ))),
    }
  }

  /// Sends a password response frame.
  fn send_password(&mut self, password: &[u8]) -> Result<()> {
    let mut body = Vec::with_capacity(password.len() + 1);
    body.extend_from_slice(password);
    body.push(0);
    self.write_frame(b'p', &body)?;
    self.stream.flush()?;
    Ok(())
  }

  /// Writes one tagged frontend frame.
  ///
  /// # Errors
  ///
  /// Returns a wire or I/O error if the frame exceeds `i32::MAX` or writing fails.
  pub fn write_frame(&mut self, tag: u8, body: &[u8]) -> Result<()> {
    let len =
      i32::try_from(body.len() + 4).map_err(|err| Error::Wire(format!("frame length: {err}")))?;
    self.stream.write_all(&[tag])?;
    self.stream.write_all(&len.to_be_bytes())?;
    self.stream.write_all(body)?;
    Ok(())
  }

  /// Writes pre-framed frontend bytes directly to the transport.
  ///
  /// # Errors
  ///
  /// Returns an I/O error if writing to the socket fails.
  pub fn write_raw(&mut self, raw: &[u8]) -> Result<()> {
    self.stream.write_all(raw)?;
    Ok(())
  }

  /// Flushes buffered frontend writes to the transport.
  ///
  /// # Errors
  ///
  /// Returns an I/O error if flushing fails.
  pub fn flush(&mut self) -> Result<()> {
    self.stream.flush()?;
    Ok(())
  }

  /// Reads one tagged backend frame into `body`, reusing its buffer capacity.
  ///
  /// # Errors
  ///
  /// Returns a wire or I/O error for truncated or oversized frames.
  pub fn read_frame_into(&mut self, body: &mut Vec<u8>) -> Result<u8> {
    let mut head = [0_u8; 5];
    self.stream.read_exact(&mut head)?;
    let len = i32::from_be_bytes([head[1], head[2], head[3], head[4]]);
    if len < 4 {
      return Err(Error::Wire(format!(
        "invalid PostgreSQL frame length {len}"
      )));
    }
    let body_len =
      usize::try_from(len - 4).map_err(|err| Error::Wire(format!("frame length: {err}")))?;
    if body_len > proto::MAX_FRAME_LEN {
      return Err(Error::Wire(format!(
        "PostgreSQL frame of {body_len} bytes exceeds the limit"
      )));
    }
    body.resize(body_len, 0);
    self.stream.read_exact(body)?;
    Ok(head[0])
  }

  /// Reads one tagged backend frame.
  ///
  /// # Errors
  ///
  /// Returns a wire or I/O error for truncated or oversized frames.
  pub fn read_frame(&mut self) -> Result<(u8, Vec<u8>)> {
    let mut body = Vec::new();
    let tag = self.read_frame_into(&mut body)?;
    Ok((tag, body))
  }
}

impl Drop for PgClient {
  fn drop(&mut self) {
    self.close();
  }
}

/// Reads a null-terminated string from `input`.
fn cstr(input: &[u8]) -> String {
  let end = input
    .iter()
    .position(|byte| *byte == 0)
    .unwrap_or(input.len());
  String::from_utf8_lossy(&input[..end]).into_owned()
}

/// Splits a buffer into null-terminated strings.
fn cstr_li(input: &[u8]) -> Vec<String> {
  let mut out = Vec::new();
  let mut start = 0;
  for (index, byte) in input.iter().enumerate() {
    if *byte == 0 {
      out.push(String::from_utf8_lossy(&input[start..index]).into_owned());
      start = index + 1;
    }
  }
  if start < input.len() {
    out.push(String::from_utf8_lossy(&input[start..]).into_owned());
  }
  out
}
