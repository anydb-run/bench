//! HTTP/1.1 response framing and small protocol helpers of the S3 client.

use std::time::{Instant, SystemTime, UNIX_EPOCH};

use hio::{
  buf::{LocalBuf, LocalBufMut, WriteRentExt},
  tcp::TcpStream,
};
use hio_trait::AsyncReadRent;

use crate::{
  error::{Error, Result},
  s3::{
    client::OpRecord,
    sigv4::{StreamDigest, verify_payload_chunk_pattern},
    tier_amp::PayloadPattern,
  },
};

/// Receive buffer size of one socket read.
const READ_BUF_BYTE: usize = 64 * 1024;
/// Largest accepted response head.
const MAX_HEAD_BYTE: usize = 16 * 1024;
/// Largest accepted undecoded chunk stream.
const MAX_RAW_CHUNK_BYTE: usize = 128 * 1024 * 1024;
/// Uppercase hex digits of query encoding.
const HEX_DIGIT: &[u8; 16] = b"0123456789ABCDEF";

/// Per-request read configuration of [`finish_exchange`].
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct ReadCfg {
  /// Payload seed to verify every received byte against.
  pub(super) verify_seed: Option<u64>,
  /// Payload pattern expected when `verify_seed` is set.
  pub(super) verify_pattern: PayloadPattern,
  /// Object offset of the first received body byte.
  pub(super) base_offset: u64,
  /// Stop reading once this many body bytes arrived.
  pub(super) stop_after_byte: Option<u64>,
  /// Collect the decoded body for XML or error parsing.
  pub(super) collect: bool,
  /// Skip the body entirely (`HEAD` responses).
  pub(super) skip_body: bool,
}

impl ReadCfg {
  /// Configuration of a small collected response.
  pub(super) fn default_collect() -> Self {
    Self {
      collect: true,
      ..Self::default()
    }
  }
}

/// Parsed response head plus the bytes already read past it.
struct ResponseHead {
  /// Status code.
  status: u16,
  /// Declared body length.
  content_length: Option<u64>,
  /// Whether the body uses chunked transfer encoding.
  chunked: bool,
  /// Whether the peer requested closing the connection after this response.
  connection_close: bool,
  /// `Content-Range` header.
  content_range: Option<String>,
  /// Bytes read after the head terminator.
  leftover: Vec<u8>,
}

/// Body framing of one response.
enum BodyMode {
  /// Fixed number of body bytes.
  Fixed(u64),
  /// Chunked transfer encoding.
  Chunked,
  /// Body ends at connection close.
  Eof,
}

/// Streaming body accumulator.
struct BodySink {
  /// Payload seed to verify every received byte against.
  verify_seed: Option<u64>,
  /// Payload pattern expected when `verify_seed` is set.
  verify_pattern: PayloadPattern,
  /// Object offset of the first received body byte.
  base_offset: u64,
  /// Whether every byte so far matched the generator.
  verify_ok: bool,
  /// Running stream digest.
  digest: StreamDigest,
  /// Collected decoded body.
  collected: Vec<u8>,
  /// Whether the decoded body is retained.
  collect: bool,
  /// Nanoseconds from issue to the first body byte.
  first_byte_ns: Option<u64>,
  /// Request issue time.
  start: Instant,
  /// Stop reading once this many body bytes arrived.
  stop_after_byte: Option<u64>,
  /// Whether the caller requested an early stop.
  stopped: bool,
  /// Decoded body bytes so far.
  offset: u64,
}

impl BodySink {
  /// Builds one sink from a read configuration.
  fn new(start: Instant, cfg: &ReadCfg) -> Self {
    Self {
      verify_seed: cfg.verify_seed,
      verify_pattern: cfg.verify_pattern,
      base_offset: cfg.base_offset,
      verify_ok: true,
      digest: StreamDigest::new(),
      collected: Vec::new(),
      collect: cfg.collect,
      first_byte_ns: None,
      start,
      stop_after_byte: cfg.stop_after_byte,
      stopped: false,
      offset: 0,
    }
  }

  /// Consumes one decoded body chunk.
  fn push(&mut self, chunk: &[u8]) {
    if chunk.is_empty() {
      return;
    }
    if self.first_byte_ns.is_none() {
      self.first_byte_ns = Some(self.start.elapsed().as_nanos() as u64);
    }
    if let Some(seed) = self.verify_seed
      && self.verify_ok
      && !verify_payload_chunk_pattern(
        self.verify_pattern,
        seed,
        self.base_offset.saturating_add(self.offset),
        chunk,
      )
    {
      self.verify_ok = false;
    }
    self.digest.update(chunk);
    if self.collect {
      self.collected.extend_from_slice(chunk);
    }
    self.offset = self.offset.saturating_add(chunk.len() as u64);
    if let Some(limit) = self.stop_after_byte
      && self.offset >= limit
    {
      self.stopped = true;
    }
  }
}

/// Complete decoded response of one exchange.
pub(super) struct Reply {
  /// Status code.
  pub(super) status: u16,
  /// Declared body length.
  pub(super) content_length: Option<u64>,
  /// `Content-Range` header.
  pub(super) content_range: Option<String>,
  /// Collected decoded body.
  pub(super) body: Vec<u8>,
  /// Nanoseconds from issue to the first body byte.
  pub(super) first_byte_ns: Option<u64>,
  /// Nanoseconds from issue to the end of the response.
  pub(super) last_byte_ns: u64,
  /// Decoded body bytes.
  pub(super) decoded_byte: u64,
  /// Whether every body byte matched the generator.
  pub(super) verify_ok: bool,
  /// Stream digest of the decoded body.
  pub(super) digest: u64,
  /// Whether the caller requested an early stop.
  pub(super) terminated: bool,
  /// Whether the peer requested closing the connection after this response.
  pub(super) connection_close: bool,
}

/// Result of one chunk frame decode step.
enum ChunkStep {
  /// One data frame was decoded into the output buffer.
  Data,
  /// The zero-length terminal frame was consumed.
  Terminal,
  /// The buffered bytes do not hold a complete frame yet.
  NeedMore,
}

/// Writes every byte of `bytes` to `stream`.
pub(super) async fn write_bytes(stream: &mut TcpStream, bytes: Vec<u8>) -> Result<()> {
  let (res, _buf) = stream.write_all(LocalBuf::from_vec(bytes)).await;
  res.map_err(Error::Io)
}

/// Reads the response head and body of an open stream.
pub(super) async fn finish_exchange(
  stream: &mut TcpStream,
  cfg: &ReadCfg,
  start: Instant,
) -> Result<Reply> {
  let head = read_head(stream).await?;
  let mut sink = BodySink::new(start, cfg);
  let terminated = if cfg.skip_body {
    false
  } else {
    let mode = if head.chunked {
      BodyMode::Chunked
    } else if let Some(len) = head.content_length {
      BodyMode::Fixed(len)
    } else {
      BodyMode::Eof
    };
    read_body(stream, head.leftover, mode, &mut sink).await?
  };
  let last_byte_ns = start.elapsed().as_nanos() as u64;
  let BodySink {
    verify_ok,
    digest,
    collected,
    first_byte_ns,
    offset,
    ..
  } = sink;
  Ok(Reply {
    status: head.status,
    content_length: head.content_length,
    content_range: head.content_range,
    body: collected,
    first_byte_ns,
    last_byte_ns,
    decoded_byte: offset,
    verify_ok,
    digest: digest.digest(),
    terminated,
    connection_close: head.connection_close,
  })
}

/// Reads one HTTP response head.
async fn read_head(stream: &mut TcpStream) -> Result<ResponseHead> {
  let mut raw: Vec<u8> = Vec::with_capacity(1024);
  let head_end = loop {
    if let Some(pos) = find_sub(&raw, b"\r\n\r\n") {
      break pos;
    }
    if raw.len() > MAX_HEAD_BYTE {
      return Err(Error::Wire(String::from("s3 response head too large")));
    }
    let buf = LocalBufMut::with_cap(READ_BUF_BYTE);
    let (res, buf) = stream.read(buf).await;
    let n = res.map_err(Error::Io)?;
    if n == 0 {
      return Err(Error::Wire(String::from(
        "s3 connection closed before the response head",
      )));
    }
    raw.extend_from_slice(&buf.as_slice()[..n]);
  };
  let head_text = String::from_utf8_lossy(&raw[..head_end]).into_owned();
  let mut line_li = head_text.split("\r\n");
  let status_line = line_li.next().unwrap_or("");
  let status = status_line
    .split_whitespace()
    .nth(1)
    .and_then(|code| code.parse::<u16>().ok())
    .ok_or_else(|| Error::Wire(format!("malformed s3 status line: {status_line}")))?;
  let mut content_length = None;
  let mut chunked = false;
  let mut connection_close = false;
  let mut content_range = None;
  for line in line_li {
    let Some((name, value)) = line.split_once(':') else {
      continue;
    };
    let name = name.trim().to_ascii_lowercase();
    let value = value.trim();
    match name.as_str() {
      "content-length" => {
        content_length = Some(
          value
            .parse::<u64>()
            .map_err(|_| Error::Wire(format!("malformed s3 content-length: {value}")))?,
        );
      }
      "transfer-encoding" => chunked = value.to_ascii_lowercase().contains("chunked"),
      "connection" => {
        connection_close = value
          .split(',')
          .any(|token| token.trim().eq_ignore_ascii_case("close"));
      }
      "content-range" => content_range = Some(value.to_owned()),
      _ => {}
    }
  }
  Ok(ResponseHead {
    status,
    content_length,
    chunked,
    connection_close,
    content_range,
    leftover: raw[head_end + 4..].to_vec(),
  })
}

/// Reads the response body with the framing named by `mode`.
async fn read_body(
  stream: &mut TcpStream,
  pending: Vec<u8>,
  mode: BodyMode,
  sink: &mut BodySink,
) -> Result<bool> {
  match mode {
    BodyMode::Fixed(total) => {
      read_fixed_body(stream, pending, total, sink).await?;
      Ok(false)
    }
    BodyMode::Chunked => read_chunked_body(stream, pending, sink).await,
    BodyMode::Eof => {
      read_eof_body(stream, pending, sink).await?;
      Ok(false)
    }
  }
}

/// Reads a fixed-length body.
async fn read_fixed_body(
  stream: &mut TcpStream,
  pending: Vec<u8>,
  total: u64,
  sink: &mut BodySink,
) -> Result<()> {
  let mut remaining = total;
  if !pending.is_empty() {
    // Bytes already read past the head belong to the body prefix; anything
    // beyond the declared length is protocol garbage and is dropped.
    let take = pending.len().min(remaining as usize);
    sink.push(&pending[..take]);
    remaining -= take as u64;
  }
  while remaining > 0 && !sink.stopped {
    let cap = (remaining as usize).clamp(1, READ_BUF_BYTE);
    let buf = LocalBufMut::with_cap(cap);
    let (res, buf) = stream.read(buf).await;
    let n = res.map_err(Error::Io)?;
    if n == 0 {
      return Err(Error::Wire(format!(
        "s3 response body truncated: {remaining} bytes remaining"
      )));
    }
    let take = n.min(remaining as usize);
    sink.push(&buf.as_slice()[..take]);
    remaining -= take as u64;
  }
  Ok(())
}

/// Reads a body terminated by connection close.
async fn read_eof_body(
  stream: &mut TcpStream,
  pending: Vec<u8>,
  sink: &mut BodySink,
) -> Result<()> {
  if !pending.is_empty() {
    sink.push(&pending);
  }
  while !sink.stopped {
    let buf = LocalBufMut::with_cap(READ_BUF_BYTE);
    let (res, buf) = stream.read(buf).await;
    let n = res.map_err(Error::Io)?;
    if n == 0 {
      break;
    }
    sink.push(&buf.as_slice()[..n]);
  }
  Ok(())
}

/// Reads a chunked body and reports whether the terminal frame was decoded.
async fn read_chunked_body(
  stream: &mut TcpStream,
  pending: Vec<u8>,
  sink: &mut BodySink,
) -> Result<bool> {
  let mut raw = pending;
  let mut out: Vec<u8> = Vec::new();
  loop {
    match decode_one_chunk(&mut raw, &mut out)? {
      ChunkStep::Data => {
        sink.push(&out);
        out.clear();
        if sink.stopped {
          // The caller closed early, so the terminal frame is never reached.
          return Ok(false);
        }
      }
      ChunkStep::Terminal => return Ok(true),
      ChunkStep::NeedMore => {
        let buf = LocalBufMut::with_cap(READ_BUF_BYTE);
        let (res, buf) = stream.read(buf).await;
        let n = res.map_err(Error::Io)?;
        if n == 0 {
          return Ok(false);
        }
        raw.extend_from_slice(&buf.as_slice()[..n]);
        if raw.len() > MAX_RAW_CHUNK_BYTE {
          return Err(Error::Wire(String::from("s3 chunk stream too large")));
        }
      }
    }
  }
}

/// Decodes one chunk frame at the front of `raw` into `out`.
fn decode_one_chunk(raw: &mut Vec<u8>, out: &mut Vec<u8>) -> Result<ChunkStep> {
  let Some(line_end) = find_sub(raw, b"\r\n") else {
    return Ok(ChunkStep::NeedMore);
  };
  let size_text = String::from_utf8_lossy(&raw[..line_end]).into_owned();
  let hex_part = size_text.split(';').next().unwrap_or("").trim();
  let size = usize::from_str_radix(hex_part, 16)
    .map_err(|_| Error::Wire(format!("malformed s3 chunk size: {hex_part}")))?;
  if size == 0 {
    // The terminal frame is `0\r\n\r\n`; a split tail stays buffered.
    if raw.len() < line_end + 4 {
      return Ok(ChunkStep::NeedMore);
    }
    raw.drain(..line_end + 4);
    return Ok(ChunkStep::Terminal);
  }
  let data_start = line_end + 2;
  if raw.len() < data_start + size + 2 {
    return Ok(ChunkStep::NeedMore);
  }
  out.extend_from_slice(&raw[data_start..data_start + size]);
  raw.drain(..data_start + size + 2);
  Ok(ChunkStep::Data)
}

/// Builds one record from a completed exchange.
pub(super) fn make_record(
  reply: &Reply,
  req_id: u64,
  op: &'static str,
  bytes: u64,
  digest_ok: bool,
  cancelled: bool,
) -> OpRecord {
  OpRecord {
    req_id,
    op,
    first_byte_ns: reply.first_byte_ns.unwrap_or(reply.last_byte_ns),
    last_byte_ns: reply.last_byte_ns,
    bytes,
    cancelled,
    digest_ok,
    status: reply.status,
  }
}

/// Builds the timeout error of one operation.
pub(super) fn timeout_err(op: &str) -> Error {
  Error::Wire(format!("s3 {op} timed out"))
}

/// Current Unix time in seconds.
pub(super) fn unix_secs_now() -> i64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| dur.as_secs() as i64)
    .unwrap_or(0)
}

/// Position of `needle` inside `haystack`.
fn find_sub(haystack: &[u8], needle: &[u8]) -> Option<usize> {
  if needle.is_empty() || haystack.len() < needle.len() {
    return None;
  }
  haystack
    .windows(needle.len())
    .position(|window| window == needle)
}

/// Percent-encodes one query parameter value.
pub(super) fn encode_query_value(raw: &str) -> String {
  let mut out = String::with_capacity(raw.len());
  for &byte in raw.as_bytes() {
    if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
      out.push(byte as char);
    } else {
      out.push('%');
      out.push(HEX_DIGIT[(byte >> 4) as usize] as char);
      out.push(HEX_DIGIT[(byte & 0x0f) as usize] as char);
    }
  }
  out
}

/// Value of the first `<tag>...</tag>` of `xml`.
pub(super) fn xml_tag(xml: &str, tag: &str) -> Option<String> {
  let open = format!("<{tag}>");
  let close = format!("</{tag}>");
  let start = xml.find(&open)? + open.len();
  let end = xml[start..].find(&close)? + start;
  Some(xml[start..end].to_owned())
}

/// Values of every `<tag>...</tag>` of `xml`.
pub(super) fn xml_tag_values(xml: &str, tag: &str) -> Vec<String> {
  let open = format!("<{tag}>");
  let close = format!("</{tag}>");
  let mut out = Vec::new();
  let mut rest = xml;
  while let Some(start) = rest.find(&open) {
    let after = &rest[start + open.len()..];
    let Some(end) = after.find(&close) else {
      break;
    };
    out.push(after[..end].to_owned());
    rest = &after[end + close.len()..];
  }
  out
}
