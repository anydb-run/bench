//! Async per-core HTTP/1.1 S3 client with SigV4 header signing.
//!
//! Every operation opens one loopback stream, signs the request head, streams
//! the body in `O(window)` chunks and verifies the response in `O(1)` memory.
//! The client speaks just the operations the mixed-object benchmark needs and
//! keeps the early-close paths that mirror the gateway stream regression tests.

mod transport;

use std::{
  fmt::Write as _,
  future::Future,
  net::{SocketAddr, ToSocketAddrs},
  time::{Duration, Instant},
};

use hio::{current_net_core, tcp::TcpStream, time::timeout};
use transport::{
  ReadCfg, Reply, encode_query_value, finish_exchange, make_record, timeout_err, write_bytes,
  xml_tag, xml_tag_values,
};

use crate::{
  error::{Error, Result},
  s3::{
    STREAM_CHUNK_BYTE,
    sigv4::{
      SignInput, UNSIGNED_PAYLOAD, canonical_query, expected_digest_pattern, fill_payload_chunk,
      fill_payload_chunk_pattern, sha256_hex, sign_headers,
    },
    tier_amp::PayloadPattern,
  },
};

/// Default request timeout of one client operation.
pub const REQUEST_TIMEOUT: Duration = Duration::from_secs(120);
/// Largest declared length of an aborted upload.
const ABORT_PREFIX_BYTE: usize = 64 * 1024;

/// Half-open byte range of a ranged read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ByteRange {
  /// First byte offset.
  pub start: u64,
  /// Last byte offset, inclusive.
  pub end: u64,
}

/// One recorded request of the benchmark.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct OpRecord {
  /// Monotonic request number of the owning client.
  pub req_id: u64,
  /// Operation name.
  pub op: &'static str,
  /// Nanoseconds from issue to the first response body byte.
  pub first_byte_ns: u64,
  /// Nanoseconds from issue to the last response byte (or early close).
  pub last_byte_ns: u64,
  /// Payload bytes sent or received.
  pub bytes: u64,
  /// Whether the client closed the connection before the operation completed.
  pub cancelled: bool,
  /// Whether the response payload matched the deterministic generator.
  pub digest_ok: bool,
  /// HTTP status code, or zero when no response was read.
  pub status: u16,
}

/// Result of one `HEAD` request.
#[derive(Debug, Clone, PartialEq)]
pub struct HeadOutcome {
  /// Recorded request.
  pub record: OpRecord,
  /// Declared object length.
  pub content_length: Option<u64>,
}

/// Result of one `ListObjectsV2` request.
#[derive(Debug, Clone, PartialEq)]
pub struct ListOutcome {
  /// Recorded request.
  pub record: OpRecord,
  /// Keys of this page, in server order.
  pub key_li: Vec<String>,
  /// Whether the server reported another page.
  pub truncated: bool,
  /// Continuation token of the next page.
  pub next_token: Option<String>,
}

/// Result of a ranged read that closed after the first body chunk.
#[derive(Debug, Clone, PartialEq)]
pub struct RangeAbortOutcome {
  /// Recorded request.
  pub record: OpRecord,
  /// Whether the client stopped before any terminal chunk arrived.
  pub terminal_chunk_absent: bool,
  /// `Content-Range` header of the partial response.
  pub content_range: Option<String>,
  /// Decoded body bytes received before the client closed the socket.
  pub decoded_byte: u64,
}

/// Whether `status` is a 2xx success.
#[must_use]
pub fn is_success(status: u16) -> bool {
  (200..300).contains(&status)
}

/// Resolves a `host:port` endpoint, supporting both IP literals and DNS hostnames.
///
/// # Errors
///
/// Returns an input error when `host` is empty or fails address resolution.
pub(crate) fn resolve_socket_addr(host: &str, port: u16) -> Result<(SocketAddr, String)> {
  let trimmed = host.trim();
  if trimmed.is_empty() {
    return Err(Error::Input(String::from(
      "s3 endpoint host must not be empty",
    )));
  }
  let bracketed = trimmed.starts_with('[') && trimmed.ends_with(']');
  let host_header = if bracketed || !trimmed.contains(':') {
    format!("{trimmed}:{port}")
  } else {
    format!("[{trimmed}]:{port}")
  };
  if let Ok(addr) = host_header.parse::<SocketAddr>() {
    return Ok((addr, host_header));
  }
  let lookup_host = if bracketed {
    &trimmed[1..trimmed.len() - 1]
  } else {
    trimmed
  };
  let mut addrs = (lookup_host, port)
    .to_socket_addrs()
    .map_err(|err| Error::Input(format!("s3 endpoint {host_header}: {err}")))?;
  let addr = addrs
    .next()
    .ok_or_else(|| Error::Input(format!("s3 endpoint {host_header}: no resolved addresses")))?;
  Ok((addr, host_header))
}

/// Async loopback S3 client bound to one bucket.
pub struct S3Client {
  /// Resolved endpoint address.
  addr: SocketAddr,
  /// `host:port` value of the `Host` header and the signature.
  host: String,
  /// Signing region.
  region: String,
  /// Access key identifier.
  access_key: String,
  /// Secret access key.
  secret_key: String,
  /// Bucket every operation addresses.
  bucket: String,
  /// Timeout of one request.
  timeout: Duration,
  /// Whether to request and reuse HTTP/1.1 keep-alive connections.
  keep_alive: bool,
  /// Cached keep-alive stream ready for the next request.
  conn: Option<TcpStream>,
  /// Next request number.
  next_req_id: u64,
}

impl S3Client {
  /// Builds a client for one endpoint and bucket.
  ///
  /// # Errors
  ///
  /// Returns an input error when `host:port` cannot be resolved.
  pub fn new(
    host: &str,
    port: u16,
    bucket: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
  ) -> Result<Self> {
    let (addr, host_header) = resolve_socket_addr(host, port)?;
    Ok(Self {
      addr,
      host: host_header,
      region: region.to_owned(),
      access_key: access_key.to_owned(),
      secret_key: secret_key.to_owned(),
      bucket: bucket.to_owned(),
      timeout: REQUEST_TIMEOUT,
      keep_alive: true,
      conn: None,
      next_req_id: 0,
    })
  }

  /// Replaces the request timeout.
  #[must_use]
  pub fn with_timeout(mut self, timeout: Duration) -> Self {
    self.timeout = timeout;
    self
  }

  /// Configures HTTP/1.1 keep-alive connection reuse.
  #[must_use]
  pub fn with_keep_alive(mut self, keep_alive: bool) -> Self {
    self.keep_alive = keep_alive;
    if !keep_alive {
      self.conn = None;
    }
    self
  }

  /// Whether HTTP/1.1 keep-alive connection reuse is enabled.
  #[must_use]
  pub const fn keep_alive(&self) -> bool {
    self.keep_alive
  }

  /// Bucket this client addresses.
  #[must_use]
  pub fn bucket(&self) -> &str {
    &self.bucket
  }

  /// Resolved endpoint address.
  #[must_use]
  pub fn addr(&self) -> SocketAddr {
    self.addr
  }

  /// Creates the bound bucket.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn create_bucket(&mut self) -> Result<OpRecord> {
    let path = self.bucket_path();
    timed_with(
      self.timeout,
      "create_bucket",
      self.empty_op("PUT", path, "create_bucket"),
    )
    .await
  }

  /// Deletes the bound bucket.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn delete_bucket(&mut self) -> Result<OpRecord> {
    let path = self.bucket_path();
    timed_with(
      self.timeout,
      "delete_bucket",
      self.empty_op("DELETE", path, "delete_bucket"),
    )
    .await
  }

  /// Lists one page of object keys.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn list_objects_v2(&mut self, continuation: Option<&str>) -> Result<ListOutcome> {
    let req_id = self.take_id();
    let path = self.bucket_path();
    let query = match continuation {
      Some(token) => format!(
        "continuation-token={}&list-type=2",
        encode_query_value(token)
      ),
      None => String::from("list-type=2"),
    };
    let head = self.head_bytes("GET", &path, &query, &[], &sha256_hex(b""));
    let cfg = ReadCfg::default_collect();
    let reply = timed_with(
      self.timeout,
      "list_objects_v2",
      self.exchange_streamed(head, &cfg, 0, 0, |_, _| {}),
    )
    .await?;
    let xml = String::from_utf8_lossy(&reply.body).into_owned();
    Ok(ListOutcome {
      record: make_record(
        &reply,
        req_id,
        "list_objects_v2",
        0,
        is_success(reply.status),
        false,
      ),
      key_li: xml_tag_values(&xml, "Key"),
      truncated: xml_tag(&xml, "IsTruncated")
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("true")),
      next_token: xml_tag(&xml, "NextContinuationToken"),
    })
  }

  /// Streams one object with an unsigned payload in `O(window)` memory.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn put_object_streamed(
    &mut self,
    key: &str,
    size: usize,
    seed: u64,
    window: usize,
  ) -> Result<OpRecord> {
    self
      .put_object_streamed_pattern(key, size, seed, window, PayloadPattern::Uniform)
      .await
  }

  /// Uploads one object from a single `O(N)` buffer.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn put_object_buffered(
    &mut self,
    key: &str,
    size: usize,
    seed: u64,
  ) -> Result<OpRecord> {
    let req_id = self.take_id();
    let path = self.object_path(key);
    let mut body = vec![0_u8; size];
    fill_payload_chunk(seed, 0, &mut body);
    let payload_sha = sha256_hex(&body);
    drop(body);
    let len_text = size.to_string();
    let head = self.head_bytes(
      "PUT",
      &path,
      "",
      &[("content-length", len_text.as_str())],
      &payload_sha,
    );
    let cfg = ReadCfg::default_collect();
    let reply = timed_with(
      self.timeout,
      "put_object_buffered",
      self.exchange_streamed(head, &cfg, size, size, |_, buf| {
        fill_payload_chunk(seed, 0, buf)
      }),
    )
    .await?;
    let ok = is_success(reply.status);
    let bytes = if ok { size as u64 } else { 0 };
    Ok(make_record(
      &reply,
      req_id,
      "put_buffered",
      bytes,
      ok,
      false,
    ))
  }

  /// Reads one object, verifying every byte and the stream digest.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn get_object_streamed(
    &mut self,
    key: &str,
    expected_byte: usize,
    seed: u64,
  ) -> Result<OpRecord> {
    self
      .get_object_streamed_pattern(key, expected_byte, seed, PayloadPattern::Uniform)
      .await
  }

  /// Streams one object body using the given [`PayloadPattern`].
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn put_object_streamed_pattern(
    &mut self,
    key: &str,
    size: usize,
    seed: u64,
    window: usize,
    pattern: PayloadPattern,
  ) -> Result<OpRecord> {
    let req_id = self.take_id();
    let path = self.object_path(key);
    let len_text = size.to_string();
    let head = self.head_bytes(
      "PUT",
      &path,
      "",
      &[("content-length", len_text.as_str())],
      UNSIGNED_PAYLOAD,
    );
    let chunk_byte = window.clamp(1, STREAM_CHUNK_BYTE);
    let cfg = ReadCfg::default_collect();
    let reply = timed_with(
      self.timeout,
      "put_object_streamed_pattern",
      self.exchange_streamed(head, &cfg, size, chunk_byte, |offset, buf| {
        fill_payload_chunk_pattern(pattern, seed, offset as u64, buf);
      }),
    )
    .await?;
    let ok = is_success(reply.status);
    let bytes = if ok { size as u64 } else { 0 };
    Ok(make_record(&reply, req_id, "put_stream", bytes, ok, false))
  }

  /// Reads one object body and verifies it against the expected [`PayloadPattern`].
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn get_object_streamed_pattern(
    &mut self,
    key: &str,
    expected_byte: usize,
    seed: u64,
    pattern: PayloadPattern,
  ) -> Result<OpRecord> {
    let req_id = self.take_id();
    let path = self.object_path(key);
    let head = self.head_bytes("GET", &path, "", &[], &sha256_hex(b""));
    let cfg = ReadCfg {
      verify_seed: Some(seed),
      verify_pattern: pattern,
      ..ReadCfg::default()
    };
    let reply = timed_with(
      self.timeout,
      "get_object_streamed_pattern",
      self.exchange_streamed(head, &cfg, 0, 0, |_, _| {}),
    )
    .await?;
    let digest_ok = is_success(reply.status)
      && reply.verify_ok
      && reply.decoded_byte == expected_byte as u64
      && reply.digest == expected_digest_pattern(pattern, seed, expected_byte as u64);
    let bytes = if digest_ok { reply.decoded_byte } else { 0 };
    Ok(make_record(
      &reply,
      req_id,
      "get_stream",
      bytes,
      digest_ok,
      false,
    ))
  }

  /// Reads object metadata.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn head_object(&mut self, key: &str) -> Result<HeadOutcome> {
    let req_id = self.take_id();
    let path = self.object_path(key);
    let head = self.head_bytes("HEAD", &path, "", &[], &sha256_hex(b""));
    let cfg = ReadCfg {
      skip_body: true,
      ..ReadCfg::default()
    };
    let reply = timed_with(
      self.timeout,
      "head_object",
      self.exchange_streamed(head, &cfg, 0, 0, |_, _| {}),
    )
    .await?;
    Ok(HeadOutcome {
      record: make_record(
        &reply,
        req_id,
        "head_object",
        0,
        is_success(reply.status),
        false,
      ),
      content_length: reply.content_length,
    })
  }

  /// Deletes one object.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn delete_object(&mut self, key: &str) -> Result<OpRecord> {
    let path = self.object_path(key);
    timed_with(
      self.timeout,
      "delete_object",
      self.empty_op("DELETE", path, "delete_object"),
    )
    .await
  }

  /// Sends a ranged read and closes the socket after the first body chunk.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn get_range_aborted_after_first_chunk(
    &mut self,
    key: &str,
    range: ByteRange,
    seed: u64,
  ) -> Result<RangeAbortOutcome> {
    let req_id = self.take_id();
    let path = self.object_path(key);
    let range_text = format!("bytes={}-{}", range.start, range.end);
    let head = self.head_bytes(
      "GET",
      &path,
      "",
      &[("range", range_text.as_str())],
      &sha256_hex(b""),
    );
    let cfg = ReadCfg {
      verify_seed: Some(seed),
      base_offset: range.start,
      stop_after_byte: Some(1),
      ..ReadCfg::default()
    };
    let reply = timed_with(self.timeout, "get_range_aborted_after_first_chunk", async {
      let start = Instant::now();
      let mut stream = self.open().await?;
      write_bytes(&mut stream, head).await?;
      // Closing after the first body chunk stops before any terminal chunk arrives.
      finish_exchange(&mut stream, &cfg, start).await
    })
    .await?;
    let digest_ok = matches!(reply.status, 200 | 206) && reply.verify_ok && reply.decoded_byte > 0;
    let record = make_record(
      &reply,
      req_id,
      "get_range_abort",
      reply.decoded_byte,
      digest_ok,
      true,
    );
    Ok(RangeAbortOutcome {
      record,
      terminal_chunk_absent: !reply.terminated,
      content_range: reply.content_range.clone(),
      decoded_byte: reply.decoded_byte,
    })
  }

  /// Sends an upload head and first chunk, then closes the socket early.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn put_aborted_after_first_chunk(
    &mut self,
    key: &str,
    size: usize,
    seed: u64,
  ) -> Result<OpRecord> {
    let req_id = self.take_id();
    let path = self.object_path(key);
    let len_text = size.to_string();
    let head = self.head_bytes(
      "PUT",
      &path,
      "",
      &[("content-length", len_text.as_str())],
      UNSIGNED_PAYLOAD,
    );
    let first_byte = if size <= 1 {
      0
    } else {
      (size / 2).min(ABORT_PREFIX_BYTE)
    };
    timed_with(self.timeout, "put_aborted_after_first_chunk", async {
      let start = Instant::now();
      let mut stream = self.open().await?;
      write_bytes(&mut stream, head).await?;
      if first_byte > 0 {
        let mut tmp = vec![0_u8; first_byte];
        fill_payload_chunk(seed, 0, &mut tmp);
        write_bytes(&mut stream, tmp).await?;
      }
      // Closing early proves the server discards partial uploads.
      drop(stream);
      Ok(OpRecord {
        req_id,
        op: "put_abort",
        first_byte_ns: 0,
        last_byte_ns: start.elapsed().as_nanos() as u64,
        bytes: first_byte as u64,
        cancelled: true,
        digest_ok: false,
        status: 0,
      })
    })
    .await
  }

  /// Allocates the next request number.
  fn take_id(&mut self) -> u64 {
    self.next_req_id = self.next_req_id.saturating_add(1);
    self.next_req_id
  }

  /// Path of the bound bucket.
  fn bucket_path(&self) -> String {
    format!("/{}", self.bucket)
  }

  /// Path of one object of the bound bucket.
  fn object_path(&self, key: &str) -> String {
    format!("/{}/{key}", self.bucket)
  }

  /// Builds one signed HTTP request head.
  fn head_bytes(
    &self,
    method: &str,
    path: &str,
    query: &str,
    extra_li: &[(&str, &str)],
    payload_sha: &str,
  ) -> Vec<u8> {
    let wire_query = if query.contains('=') {
      canonical_query(query)
    } else {
      query.to_owned()
    };
    let signed = sign_headers(&SignInput {
      method,
      host: &self.host,
      path,
      query: &wire_query,
      access_key: &self.access_key,
      secret: self.secret_key.as_bytes(),
      region: &self.region,
      now_secs: transport::unix_secs_now(),
      payload_sha256: payload_sha,
    });
    let q = if wire_query.is_empty() { "" } else { "?" };
    let conn = if self.keep_alive {
      "keep-alive"
    } else {
      "close"
    };
    let mut out = format!(
      "{method} {path}{q}{wire_query} HTTP/1.1\r\nHost: {}\r\nx-amz-date: {}\r\nx-amz-content-sha256: {}\r\nAuthorization: {}\r\n",
      self.host, signed.amz_date, signed.content_sha256, signed.authorization
    );
    for (name, value) in extra_li {
      let _ = write!(out, "{name}: {value}\r\n");
    }
    let _ = write!(out, "Connection: {conn}\r\n\r\n");
    out.into_bytes()
  }

  /// Connects one stream to the endpoint.
  async fn open(&self) -> Result<TcpStream> {
    let core = current_net_core();
    match timeout(self.timeout, TcpStream::connect(core, self.addr)).await {
      Ok(Ok(stream)) => {
        let _ = stream.set_nodelay(true);
        Ok(stream)
      }
      Ok(Err(err)) => Err(Error::Io(err)),
      Err(_) => Err(Error::Wire(format!("s3 connect {} timed out", self.addr))),
    }
  }

  /// Acquires a cached keep-alive stream or opens a fresh one.
  async fn take_stream(&mut self) -> Result<(TcpStream, bool)> {
    if self.keep_alive
      && let Some(stream) = self.conn.take()
    {
      return Ok((stream, true));
    }
    Ok((self.open().await?, false))
  }

  /// Returns `stream` to the keep-alive slot when the HTTP exchange ended cleanly.
  fn return_stream(&mut self, stream: TcpStream, cfg: &ReadCfg, reply: &Reply) {
    let bounded = cfg.skip_body
      || reply.terminated
      || reply
        .content_length
        .is_some_and(|len| reply.decoded_byte == len);
    if self.keep_alive
      && !reply.connection_close
      && cfg.stop_after_byte.is_none()
      && reply.status > 0
      && reply.status < 500
      && bounded
    {
      self.conn = Some(stream);
    }
  }

  /// Executes a request with an optional streamed upload chunk generator, retrying once on a stale socket.
  async fn exchange_streamed<F>(
    &mut self,
    head: Vec<u8>,
    cfg: &ReadCfg,
    size: usize,
    chunk_byte: usize,
    mut write_chunk: F,
  ) -> Result<Reply>
  where
    F: FnMut(usize, &mut [u8]),
  {
    let mut tmp = (size > 0 && chunk_byte > 0).then(|| vec![0_u8; chunk_byte]);
    for attempt in 0..2 {
      let start = Instant::now();
      let (mut stream, reused) = self.take_stream().await?;
      let io_res = async {
        write_bytes(&mut stream, head.clone()).await?;
        if let Some(buf) = tmp.as_mut() {
          let mut offset = 0_usize;
          while offset < size {
            let take = chunk_byte.min(size - offset);
            write_chunk(offset, &mut buf[..take]);
            write_bytes(&mut stream, buf[..take].to_vec()).await?;
            offset += take;
          }
        }
        finish_exchange(&mut stream, cfg, start).await
      }
      .await;
      match io_res {
        Ok(reply) => {
          self.return_stream(stream, cfg, &reply);
          return Ok(reply);
        }
        Err(err) if reused && attempt == 0 && is_retryable_conn_err(&err) => continue,
        Err(err) => return Err(err),
      }
    }
    Err(Error::Wire(String::from("s3 connection retry exhausted")))
  }

  /// Sends an empty-body request (`PUT` bucket, `DELETE` bucket/object).
  async fn empty_op(&mut self, method: &str, path: String, op: &'static str) -> Result<OpRecord> {
    let req_id = self.take_id();
    let head = self.head_bytes(method, &path, "", &[], &sha256_hex(b""));
    let cfg = ReadCfg::default_collect();
    let reply = self.exchange_streamed(head, &cfg, 0, 0, |_, _| {}).await?;
    let ok = is_success(reply.status);
    Ok(make_record(&reply, req_id, op, 0, ok, false))
  }
}

/// Bounds `fut` by `limit`.
async fn timed_with<T>(
  limit: Duration,
  op: &str,
  fut: impl Future<Output = Result<T>>,
) -> Result<T> {
  timeout(limit, fut).await.map_err(|_| timeout_err(op))?
}

/// Whether a reused keep-alive socket failed because the peer closed it.
fn is_retryable_conn_err(err: &Error) -> bool {
  matches!(err, Error::Io(_))
    || matches!(err, Error::Wire(msg) if msg.contains("closed before the response head"))
}
