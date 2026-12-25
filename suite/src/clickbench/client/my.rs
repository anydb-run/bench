//! Minimal blocking MySQL text-protocol client.
//!
//! The comparator uses it for `tidb-server` (and later for the MariaDB wire
//! endpoint). It supports the empty-password `root` bootstrap used by the
//! benchmark cluster and rejects password authentication with a clear error
//! instead of sending a malformed scramble.

use std::{
  io::{Read, Write},
  net::{Shutdown, TcpStream},
  time::Duration,
};

use crate::{
  clickbench::client::{
    ClientCfg, ColumnDesc, QueryOut, my_type_name,
    proto::{
      self, MY_CLIENT_CAPABILITY, MY_CLIENT_CONNECT_WITH_DB, MY_CLIENT_PLUGIN_AUTH,
      MY_CLIENT_PROTOCOL_41, MY_CLIENT_SECURE_CONNECTION,
    },
  },
  error::{Error, Result},
  proc_util,
};

/// Largest payload one MySQL protocol frame carries; longer packets are split.
pub const MYSQL_PAYLOAD_MAX: usize = 0x00FF_FFFF;

/// Maximum packet size advertised in the handshake response.
const MAX_PACKET_SIZE: u32 = 64 << 20;

/// One authenticated MySQL connection.
#[derive(Debug)]
pub struct MyClient {
  /// Framed transport.
  stream: TcpStream,
}

impl MyClient {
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
    let mut client = Self { stream };
    client.handshake(cfg)?;
    Ok(client)
  }

  /// Runs one `COM_QUERY` statement and collects every text row.
  ///
  /// # Errors
  ///
  /// Returns a network or server error.
  pub fn query(&mut self, sql: &str) -> Result<QueryOut> {
    let mut payload = Vec::with_capacity(sql.len() + 1);
    payload.push(0x03);
    payload.extend_from_slice(sql.as_bytes());
    self.write_packet(&payload, 0)?;
    self.stream.flush()?;

    let (_, first) = self.read_packet()?;
    match first.first() {
      Some(0x00) => Ok(QueryOut {
        column_li: Vec::new(),
        row_li: Vec::new(),
        tag: String::from("OK"),
      }),
      Some(0xff) => {
        let (code, sqlstate, message) = proto::my_error(&first);
        Err(Error::Wire(format!("{code} {sqlstate}: {message}")))
      }
      Some(_) => self.read_result_set(&first),
      None => Err(Error::Wire(String::from("empty MySQL response"))),
    }
  }

  /// Runs one statement and discards its rows.
  ///
  /// # Errors
  ///
  /// Returns a network or server error.
  pub fn execute(&mut self, sql: &str) -> Result<QueryOut> {
    self.query(sql)
  }

  /// Closes the transport.
  pub fn close(&mut self) {
    let _ = self.stream.shutdown(Shutdown::Both);
  }

  /// Reads the column definitions and rows of one result set.
  fn read_result_set(&mut self, first: &[u8]) -> Result<QueryOut> {
    let mut pos = 0;
    let column_cnt = proto::my_lenenc_int(first, &mut pos)?
      .ok_or_else(|| Error::Wire(String::from("MySQL result set has no column count")))?;
    let column_cnt = usize::try_from(column_cnt)
      .map_err(|err| Error::Wire(format!("MySQL column count: {err}")))?;
    let mut column_li = Vec::with_capacity(column_cnt);
    loop {
      let (_, payload) = self.read_packet()?;
      if proto::my_eof(&payload) {
        break;
      }
      if payload.first() == Some(&0xff) {
        let (code, sqlstate, message) = proto::my_error(&payload);
        return Err(Error::Wire(format!("{code} {sqlstate}: {message}")));
      }
      let column = proto::my_column_desc(&payload)?;
      column_li.push(ColumnDesc {
        name: column.name,
        type_code: u32::from(column.column_type),
        type_name: my_type_name(column.column_type),
      });
    }
    let mut row_li = Vec::new();
    loop {
      let (_, payload) = self.read_packet()?;
      if proto::my_eof(&payload) {
        break;
      }
      if payload.first() == Some(&0xff) {
        let (code, sqlstate, message) = proto::my_error(&payload);
        return Err(Error::Wire(format!("{code} {sqlstate}: {message}")));
      }
      row_li.push(proto::my_row(&payload, column_cnt)?);
    }
    Ok(QueryOut {
      column_li,
      row_li,
      tag: String::from("OK"),
    })
  }

  /// Performs the initial handshake and authentication.
  fn handshake(&mut self, cfg: &ClientCfg) -> Result<()> {
    let (seq, payload) = self.read_packet()?;
    let handshake = proto::my_handshake(&payload)?;
    let capability = MY_CLIENT_CAPABILITY & handshake.capability;
    if capability & (MY_CLIENT_PROTOCOL_41 | MY_CLIENT_SECURE_CONNECTION)
      != (MY_CLIENT_PROTOCOL_41 | MY_CLIENT_SECURE_CONNECTION)
    {
      return Err(Error::Wire(String::from(
        "MySQL server does not support protocol 4.1 secure connections",
      )));
    }
    let plugin = if handshake.plugin.is_empty() {
      "mysql_native_password"
    } else {
      handshake.plugin.as_str()
    };
    let auth = auth_response(cfg, plugin, &handshake.salt)?;
    let response = handshake_response(cfg, capability, plugin, &auth);
    self.write_packet(&response, seq.wrapping_add(1))?;
    self.stream.flush()?;
    self.finish_auth(cfg)?;
    Ok(())
  }

  /// Drains authentication packets until `OK`.
  fn finish_auth(&mut self, cfg: &ClientCfg) -> Result<()> {
    loop {
      let (seq, payload) = self.read_packet()?;
      match payload.first() {
        Some(0x00) => return Ok(()),
        Some(0xff) => {
          let (code, sqlstate, message) = proto::my_error(&payload);
          return Err(Error::Wire(format!("{code} {sqlstate}: {message}")));
        }
        Some(0xfe) => {
          let mut pos = 1;
          let plugin = cstr(&payload, &mut pos);
          let salt = payload[pos..].to_vec();
          let auth = auth_response(cfg, &plugin, &salt)?;
          self.write_packet(&auth, seq.wrapping_add(1))?;
          self.stream.flush()?;
        }
        Some(0x01) => {
          let data = &payload[1..];
          match data.first() {
            // Fast authentication succeeded; the next packet is the OK.
            Some(0x03) => {}
            // Full authentication with the empty benchmark password.
            Some(0x04) => {
              self.write_packet(&[0], seq.wrapping_add(1))?;
              self.stream.flush()?;
            }
            _ => {
              return Err(Error::Wire(String::from(
                "unsupported MySQL authentication continuation",
              )));
            }
          }
        }
        _ => {
          return Err(Error::Wire(String::from(
            "unexpected MySQL authentication packet",
          )));
        }
      }
    }
  }

  /// Writes one logical packet, splitting it into protocol frames.
  ///
  /// The sequence number runs across the split frames, and a payload that is an
  /// exact multiple of [`MYSQL_PAYLOAD_MAX`] is followed by an empty terminator
  /// frame so the peer knows the packet ended.
  fn write_packet(&mut self, payload: &[u8], seq: u8) -> Result<()> {
    let mut seq = seq;
    let mut rest = payload;
    loop {
      let chunk_len = rest.len().min(MYSQL_PAYLOAD_MAX);
      let (chunk, tail) = rest.split_at(chunk_len);
      self
        .stream
        .write_all(&(chunk_len as u32).to_le_bytes()[..3])?;
      self.stream.write_all(&[seq])?;
      self.stream.write_all(chunk)?;
      seq = seq.wrapping_add(1);
      rest = tail;
      if chunk_len < MYSQL_PAYLOAD_MAX {
        return Ok(());
      }
    }
  }

  /// Reads one logical packet and returns `(last_seq, payload)`.
  ///
  /// A full frame announces a continuation, so the payload is assembled until a
  /// shorter frame arrives; the last sequence number is the one the next write
  /// must follow.
  fn read_packet(&mut self) -> Result<(u8, Vec<u8>)> {
    Self::read_packet_from(&mut self.stream)
  }

  /// Reads one logical packet from `reader` and returns `(last_seq, payload)`.
  ///
  /// A full frame announces a continuation, so the payload is assembled until a
  /// shorter frame arrives; the last sequence number is the one the next write
  /// must follow.
  ///
  /// # Errors
  ///
  /// Returns an I/O failure or [`Error::Wire`] if the assembled payload length
  /// overflows or exceeds [`proto::MAX_FRAME_LEN`].
  pub fn read_packet_from(reader: &mut impl Read) -> Result<(u8, Vec<u8>)> {
    let mut payload = Vec::new();
    loop {
      let mut head = [0_u8; 4];
      reader.read_exact(&mut head)?;
      let len = usize::from(head[0]) | (usize::from(head[1]) << 8) | (usize::from(head[2]) << 16);
      let start = payload.len();
      let next_len = start
        .checked_add(len)
        .ok_or_else(|| Error::Wire(String::from("MySQL packet length overflow")))?;
      if next_len > proto::MAX_FRAME_LEN {
        return Err(Error::Wire(format!(
          "MySQL packet of {next_len} bytes exceeds the {} byte limit",
          proto::MAX_FRAME_LEN
        )));
      }
      payload.resize(next_len, 0);
      reader.read_exact(&mut payload[start..])?;
      if len < MYSQL_PAYLOAD_MAX {
        return Ok((head[3], payload));
      }
    }
  }
}

impl Drop for MyClient {
  fn drop(&mut self) {
    self.close();
  }
}

/// Builds the `HandshakeResponse41` payload.
fn handshake_response(cfg: &ClientCfg, capability: u32, plugin: &str, auth: &[u8]) -> Vec<u8> {
  let mut out = Vec::with_capacity(64 + cfg.user.len() + cfg.db.len() + auth.len());
  out.extend_from_slice(&capability.to_le_bytes());
  out.extend_from_slice(&MAX_PACKET_SIZE.to_le_bytes());
  out.push(45);
  out.extend_from_slice(&[0_u8; 23]);
  out.extend_from_slice(cfg.user.as_bytes());
  out.push(0);
  out.push(u8::try_from(auth.len()).unwrap_or(u8::MAX));
  out.extend_from_slice(auth);
  if capability & MY_CLIENT_CONNECT_WITH_DB != 0 {
    out.extend_from_slice(cfg.db.as_bytes());
    out.push(0);
  }
  if capability & MY_CLIENT_PLUGIN_AUTH != 0 {
    out.extend_from_slice(plugin.as_bytes());
    out.push(0);
  }
  out
}

/// Computes the authentication response for the requested plugin.
fn auth_response(cfg: &ClientCfg, plugin: &str, salt: &[u8]) -> Result<Vec<u8>> {
  if cfg.password.is_empty() {
    return Ok(Vec::new());
  }
  let _ = salt;
  let plugin = if plugin.is_empty() { "unknown" } else { plugin };
  Err(Error::Wire(format!(
    "password authentication with the {plugin} plugin is not implemented; use an empty root password"
  )))
}

/// Reads a null-terminated string and advances `pos`.
fn cstr(input: &[u8], pos: &mut usize) -> String {
  let start = *pos;
  while *pos < input.len() && input[*pos] != 0 {
    *pos += 1;
  }
  let text = String::from_utf8_lossy(&input[start..*pos]).into_owned();
  if *pos < input.len() {
    *pos += 1;
  }
  text
}
