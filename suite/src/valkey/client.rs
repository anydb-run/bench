//! Blocking RESP2 client used by the container invariants.
//!
//! The benchmark binaries drive servers through external processes, so the
//! invariant client stays synchronous and owns one socket. Requests are encoded
//! with the production `anydb_valkey_proto` framing and replies are decoded
//! with its streaming decoder, so the harness cannot drift from the wire
//! dialect the server implements. One blocking `BLPOP` is written without
//! waiting for its reply, which lets a second connection wake the parked
//! consumer without any client-side polling.

use core::str::from_utf8;
use std::{
  io::{Read, Write},
  net::{TcpStream, ToSocketAddrs},
  time::Duration,
};

use anydb_valkey_proto::{Error as AnydbValkeyProtoError, RespDecoder, RespFrame};

use crate::error::{Error, Result};

/// Read buffer growth per syscall.
const READ_CHUNK_BYTE: usize = 16 * 1024;
/// Ceiling of one accumulated reply; container scans stay far below it.
const MAX_REPLY_BYTE: usize = 16 * 1024 * 1024;
/// Status reply of a successful `AUTH`.
const OK: &[u8] = b"OK";

/// One owned RESP2 reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Resp {
  /// Simple status string.
  Status(Vec<u8>),
  /// Error string without the leading `-`.
  Error(String),
  /// Signed integer.
  Int(i64),
  /// Bulk string, or a null bulk string.
  Bulk(Option<Vec<u8>>),
  /// Array, or a null array.
  Array(Option<Vec<Resp>>),
  /// RESP3 null.
  Null,
}

impl Resp {
  /// Bulk payload, when the reply is a non-null bulk string.
  #[must_use]
  pub fn bulk(&self) -> Option<&[u8]> {
    match self {
      Self::Bulk(Some(raw)) => Some(raw),
      _ => None,
    }
  }

  /// Integer payload, when the reply is an integer.
  #[must_use]
  pub const fn int(&self) -> Option<i64> {
    match self {
      Self::Int(raw) => Some(*raw),
      _ => None,
    }
  }

  /// Array elements, when the reply is a non-null array.
  #[must_use]
  pub fn array(&self) -> Option<&[Self]> {
    match self {
      Self::Array(Some(item_li)) => Some(item_li),
      _ => None,
    }
  }

  /// UTF-8 text of a status or bulk reply.
  #[must_use]
  pub fn text(&self) -> Option<&str> {
    match self {
      Self::Status(raw) | Self::Bulk(Some(raw)) => from_utf8(raw).ok(),
      _ => None,
    }
  }

  /// Whether the reply is the `OK` status.
  #[must_use]
  pub fn is_ok(&self) -> bool {
    matches!(self, Self::Status(raw) if raw == OK)
  }
}

/// One synchronous RESP2 connection.
#[derive(Debug)]
pub struct Client {
  stream: TcpStream,
  read_buf: Vec<u8>,
  read_pos: usize,
}

impl Client {
  /// Connects and authenticates when a password is configured.
  ///
  /// # Errors
  ///
  /// Returns a wire error for an unresolvable address, a refused or timed-out
  /// connection, or a rejected password.
  pub fn new(host: &str, port: u16, password: &str, timeout: Duration) -> Result<Self> {
    let addr_li: Vec<_> = (host, port)
      .to_socket_addrs()
      .map_err(|err| Error::Wire(format!("resolve {host}:{port}: {err}")))?
      .collect();
    let stream = addr_li
      .into_iter()
      .find_map(|addr| TcpStream::connect_timeout(&addr, timeout).ok())
      .ok_or_else(|| Error::Wire(format!("connect {host}:{port} timed out")))?;
    stream
      .set_read_timeout(Some(timeout))
      .map_err(|err| Error::Wire(format!("set read timeout: {err}")))?;
    stream
      .set_write_timeout(Some(timeout))
      .map_err(|err| Error::Wire(format!("set write timeout: {err}")))?;
    stream
      .set_nodelay(true)
      .map_err(|err| Error::Wire(format!("set nodelay: {err}")))?;
    let mut client = Self {
      stream,
      read_buf: Vec::new(),
      read_pos: 0,
    };
    if !password.is_empty() {
      let reply = client.cmd(&[b"AUTH", password.as_bytes()])?;
      if !reply.is_ok() {
        return Err(Error::Wire(String::from("AUTH was rejected")));
      }
    }
    Ok(client)
  }

  /// Sends one command and waits for its reply.
  ///
  /// # Errors
  ///
  /// Returns a wire error for an I/O failure or an error reply.
  pub fn cmd(&mut self, arg_li: &[&[u8]]) -> Result<Resp> {
    self.send(arg_li)?;
    self.recv()
  }

  /// Sends one command without waiting for its reply.
  ///
  /// # Errors
  ///
  /// Returns a wire error for an I/O failure.
  pub fn send(&mut self, arg_li: &[&[u8]]) -> Result<()> {
    let raw = encode_command(arg_li);
    self
      .stream
      .write_all(&raw)
      .map_err(|err| Error::Wire(format!("write request: {err}")))
  }

  /// Sends one owned command without waiting for its reply.
  ///
  /// # Errors
  ///
  /// Returns a wire error for an I/O failure.
  pub fn send_owned(&mut self, arg_li: &[Vec<u8>]) -> Result<()> {
    let view_li: Vec<&[u8]> = arg_li.iter().map(Vec::as_slice).collect();
    self.send(&view_li)
  }

  /// Reads one reply.
  ///
  /// # Errors
  ///
  /// Returns a wire error for an I/O failure, a truncated or oversized reply,
  /// or a RESP3-only frame on the RESP2 connection.
  pub fn recv(&mut self) -> Result<Resp> {
    loop {
      let mut decoder = RespDecoder::new(&self.read_buf[self.read_pos..]);
      match decoder.next_frame() {
        Ok(Some(frame)) => {
          let reply = owned(frame)?;
          self.read_pos += decoder.position();
          if self.read_pos == self.read_buf.len() {
            self.read_buf.clear();
            self.read_pos = 0;
          }
          return Ok(reply);
        }
        Ok(None) => {
          self.read_more()?;
        }
        Err(AnydbValkeyProtoError::Incomplete) => {
          self.read_more()?;
        }
        Err(err) => return Err(Error::Wire(format!("decode reply: {err}"))),
      }
    }
  }

  /// Sends a bounded batch and consumes every reply.
  ///
  /// The batch is the unit of memory: requests are written first, so a batch
  /// larger than the socket buffer still pipelines without holding replies.
  ///
  /// # Errors
  ///
  /// Returns a wire error for an I/O failure or an error reply.
  pub fn run_batch(&mut self, request_li: &[Vec<Vec<u8>>]) -> Result<()> {
    for request in request_li {
      self.send_owned(request)?;
    }
    for _ in 0..request_li.len() {
      let reply = self.recv()?;
      if let Resp::Error(text) = reply {
        return Err(Error::Wire(text));
      }
    }
    Ok(())
  }

  /// Reads `PING` and requires `PONG`.
  ///
  /// # Errors
  ///
  /// Returns a wire error for a rejected or unexpected reply.
  pub fn ping(&mut self) -> Result<()> {
    let reply = self.cmd(&[b"PING"])?;
    if reply.text() == Some("PONG") {
      Ok(())
    } else {
      Err(Error::Wire(format!("unexpected PING reply {reply:?}")))
    }
  }

  /// Reads more bytes into the reply buffer.
  fn read_more(&mut self) -> Result<()> {
    if self.read_buf.len().saturating_sub(self.read_pos) >= MAX_REPLY_BYTE {
      return Err(Error::Wire(String::from("RESP reply exceeds the size cap")));
    }
    if self.read_pos > 0 {
      self.read_buf.drain(..self.read_pos).for_each(drop);
      self.read_pos = 0;
    }
    let mut chunk = [0_u8; READ_CHUNK_BYTE];
    let read = self
      .stream
      .read(&mut chunk)
      .map_err(|err| Error::Wire(format!("read reply: {err}")))?;
    if read == 0 {
      return Err(Error::Wire(String::from(
        "server closed the connection mid-reply",
      )));
    }
    self.read_buf.extend_from_slice(&chunk[..read]);
    Ok(())
  }
}

/// Encodes one command as a RESP2 array of bulk strings.
#[must_use]
pub fn encode_command(arg_li: &[&[u8]]) -> Vec<u8> {
  let mut out = Vec::with_capacity(32 + arg_li.iter().map(|arg| arg.len() + 16).sum::<usize>());
  out.push(b'*');
  put_usize(arg_li.len(), &mut out);
  out.extend_from_slice(b"\r\n");
  for arg in arg_li {
    out.push(b'$');
    put_usize(arg.len(), &mut out);
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
  out
}

/// Writes one decimal length without allocating.
fn put_usize(raw: usize, out: &mut Vec<u8>) {
  let mut buf = [0_u8; 20];
  let mut idx = buf.len();
  let mut rest = raw;
  loop {
    idx -= 1;
    buf[idx] = b'0' + (rest % 10) as u8;
    rest /= 10;
    if rest == 0 {
      break;
    }
  }
  out.extend_from_slice(&buf[idx..]);
}

/// Converts one borrowed frame into an owned reply.
fn owned(frame: RespFrame<'_>) -> Result<Resp> {
  match frame {
    RespFrame::Simple(raw) => Ok(Resp::Status(raw.to_vec())),
    RespFrame::Error(raw) => Ok(Resp::Error(String::from_utf8_lossy(raw).into_owned())),
    RespFrame::Integer(raw) => Ok(Resp::Int(raw)),
    RespFrame::Bulk(Some(raw)) => Ok(Resp::Bulk(Some(raw.to_vec()))),
    RespFrame::Bulk(None) => Ok(Resp::Bulk(None)),
    RespFrame::Array(Some(item_li)) => {
      let mut out_li = Vec::with_capacity(item_li.len());
      for item in item_li {
        out_li.push(owned(item)?);
      }
      Ok(Resp::Array(Some(out_li)))
    }
    RespFrame::Array(None) => Ok(Resp::Array(None)),
    RespFrame::Null => Ok(Resp::Null),
    other => Err(Error::Wire(format!(
      "unexpected RESP3 frame on a RESP2 connection: {other:?}"
    ))),
  }
}
