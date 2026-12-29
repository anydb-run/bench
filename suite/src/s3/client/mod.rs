//! Async per-core HTTP/1.1 S3 client with SigV4 header signing.
//!
//! Every operation opens one loopback stream, signs the request head, streams
//! the body in `O(window)` chunks and verifies the response in `O(1)` memory.
//! The client speaks just the operations the mixed-object benchmark needs and
//! keeps the early-close paths that mirror the gateway stream regression tests.

mod transport;

use std::{
  net::SocketAddr,
  time::{Duration, Instant},
};

use hio::{current_net_core, tcp::TcpStream, time::timeout};
use transport::{
  ReadCfg, encode_query_value, finish_exchange, make_record, timeout_err, write_bytes, xml_tag,
  xml_tag_values,
};

use crate::{
  error::{Error, Result},
  s3::{
    STREAM_CHUNK_BYTE,
    sigv4::{
      SignInput, UNSIGNED_PAYLOAD, expected_digest_pattern, fill_payload_chunk,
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
  /// Next request number.
  next_req_id: u64,
}

impl S3Client {
  /// Builds a client for one endpoint and bucket.
  ///
  /// # Errors
  ///
  /// Returns an input error when `host:port` is not a socket address.
  pub fn new(
    host: &str,
    port: u16,
    bucket: &str,
    region: &str,
    access_key: &str,
    secret_key: &str,
  ) -> Result<Self> {
    let host_header = format!("{host}:{port}");
    let addr = host_header
      .parse::<SocketAddr>()
      .map_err(|err| Error::Input(format!("s3 endpoint {host_header}: {err}")))?;
    Ok(Self {
      addr,
      host: host_header,
      region: region.to_owned(),
      access_key: access_key.to_owned(),
      secret_key: secret_key.to_owned(),
      bucket: bucket.to_owned(),
      timeout: REQUEST_TIMEOUT,
      next_req_id: 0,
    })
  }

  /// Replaces the request timeout.
  #[must_use]
  pub fn with_timeout(mut self, timeout: Duration) -> Self {
    self.timeout = timeout;
    self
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
    let limit = self.timeout;
    timeout(limit, self.create_bucket_inner())
      .await
      .map_err(|_| timeout_err("create_bucket"))?
  }

  /// Deletes the bound bucket.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn delete_bucket(&mut self) -> Result<OpRecord> {
    let limit = self.timeout;
    timeout(limit, self.delete_bucket_inner())
      .await
      .map_err(|_| timeout_err("delete_bucket"))?
  }

  /// Lists one page of object keys.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn list_objects_v2(&mut self, continuation: Option<&str>) -> Result<ListOutcome> {
    let limit = self.timeout;
    timeout(limit, self.list_objects_v2_inner(continuation))
      .await
      .map_err(|_| timeout_err("list_objects_v2"))?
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
    let limit = self.timeout;
    timeout(
      limit,
      self.put_streamed_inner(key, size, seed, window, PayloadPattern::Uniform),
    )
    .await
    .map_err(|_| timeout_err("put_object_streamed"))?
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
    let limit = self.timeout;
    timeout(limit, self.put_buffered_inner(key, size, seed))
      .await
      .map_err(|_| timeout_err("put_object_buffered"))?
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
    let limit = self.timeout;
    timeout(
      limit,
      self.get_streamed_inner(key, expected_byte, seed, PayloadPattern::Uniform),
    )
    .await
    .map_err(|_| timeout_err("get_object_streamed"))?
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
    let limit = self.timeout;
    timeout(
      limit,
      self.put_streamed_inner(key, size, seed, window, pattern),
    )
    .await
    .map_err(|_| timeout_err("put_object_streamed_pattern"))?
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
    let limit = self.timeout;
    timeout(
      limit,
      self.get_streamed_inner(key, expected_byte, seed, pattern),
    )
    .await
    .map_err(|_| timeout_err("get_object_streamed_pattern"))?
  }

  /// Reads object metadata.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn head_object(&mut self, key: &str) -> Result<HeadOutcome> {
    let limit = self.timeout;
    timeout(limit, self.head_inner(key))
      .await
      .map_err(|_| timeout_err("head_object"))?
  }

  /// Deletes one object.
  ///
  /// # Errors
  ///
  /// Returns a transport or protocol failure.
  pub async fn delete_object(&mut self, key: &str) -> Result<OpRecord> {
    let limit = self.timeout;
    timeout(limit, self.delete_inner(key))
      .await
      .map_err(|_| timeout_err("delete_object"))?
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
    let limit = self.timeout;
    timeout(limit, self.range_abort_inner(key, range, seed))
      .await
      .map_err(|_| timeout_err("get_range_aborted_after_first_chunk"))?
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
    let limit = self.timeout;
    timeout(limit, self.put_abort_inner(key, size, seed))
      .await
      .map_err(|_| timeout_err("put_aborted_after_first_chunk"))?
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
    let signed = sign_headers(&SignInput {
      method,
      host: &self.host,
      path,
      query,
      access_key: &self.access_key,
      secret: self.secret_key.as_bytes(),
      region: &self.region,
      now_secs: transport::unix_secs_now(),
      payload_sha256: payload_sha,
    });
    let mut out = Vec::with_capacity(512);
    out.extend_from_slice(method.as_bytes());
    out.push(b' ');
    out.extend_from_slice(path.as_bytes());
    if !query.is_empty() {
      out.push(b'?');
      out.extend_from_slice(query.as_bytes());
    }
    out.extend_from_slice(b" HTTP/1.1\r\nHost: ");
    out.extend_from_slice(self.host.as_bytes());
    out.extend_from_slice(b"\r\nx-amz-date: ");
    out.extend_from_slice(signed.amz_date.as_bytes());
    out.extend_from_slice(b"\r\nx-amz-content-sha256: ");
    out.extend_from_slice(signed.content_sha256.as_bytes());
    out.extend_from_slice(b"\r\nAuthorization: ");
    out.extend_from_slice(signed.authorization.as_bytes());
    out.extend_from_slice(b"\r\n");
    for (name, value) in extra_li {
      out.extend_from_slice(name.as_bytes());
      out.extend_from_slice(b": ");
      out.extend_from_slice(value.as_bytes());
      out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"Connection: close\r\n\r\n");
    out
  }

  /// Connects one stream to the endpoint.
  async fn open(&self) -> Result<TcpStream> {
    let core = current_net_core();
    match timeout(self.timeout, TcpStream::connect(core, self.addr)).await {
      Ok(Ok(stream)) => Ok(stream),
      Ok(Err(err)) => Err(Error::Io(err)),
      Err(_) => Err(Error::Wire(format!("s3 connect {} timed out", self.addr))),
    }
  }

  /// Sends the empty-payload bucket creation.
  async fn create_bucket_inner(&mut self) -> Result<OpRecord> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.bucket_path();
    let head = self.head_bytes("PUT", &path, "", &[], &sha256_hex(b""));
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let cfg = ReadCfg::default_collect();
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let ok = is_success(reply.status);
    Ok(make_record(&reply, req_id, "create_bucket", 0, ok, false))
  }

  /// Sends the bucket deletion.
  async fn delete_bucket_inner(&mut self) -> Result<OpRecord> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.bucket_path();
    let head = self.head_bytes("DELETE", &path, "", &[], &sha256_hex(b""));
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let cfg = ReadCfg::default_collect();
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let ok = is_success(reply.status);
    Ok(make_record(&reply, req_id, "delete_bucket", 0, ok, false))
  }

  /// Sends one page request and parses the list XML.
  async fn list_objects_v2_inner(&mut self, continuation: Option<&str>) -> Result<ListOutcome> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.bucket_path();
    let query = match continuation {
      Some(token) => format!(
        "list-type=2&continuation-token={}",
        encode_query_value(token)
      ),
      None => String::from("list-type=2"),
    };
    let head = self.head_bytes("GET", &path, &query, &[], &sha256_hex(b""));
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let cfg = ReadCfg::default_collect();
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let xml = String::from_utf8_lossy(&reply.body).into_owned();
    let key_li = xml_tag_values(&xml, "Key");
    let truncated =
      xml_tag(&xml, "IsTruncated").is_some_and(|value| value.trim().eq_ignore_ascii_case("true"));
    let next_token = xml_tag(&xml, "NextContinuationToken");
    let ok = is_success(reply.status);
    Ok(ListOutcome {
      record: make_record(&reply, req_id, "list_objects_v2", 0, ok, false),
      key_li,
      truncated,
      next_token,
    })
  }

  /// Streams one upload body in window-sized writes.
  async fn put_streamed_inner(
    &mut self,
    key: &str,
    size: usize,
    seed: u64,
    window: usize,
    pattern: PayloadPattern,
  ) -> Result<OpRecord> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.object_path(key);
    let len_text = size.to_string();
    let head = self.head_bytes(
      "PUT",
      &path,
      "",
      &[("content-length", len_text.as_str())],
      UNSIGNED_PAYLOAD,
    );
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let chunk_byte = window.clamp(1, STREAM_CHUNK_BYTE);
    let mut tmp = vec![0_u8; chunk_byte];
    let mut offset = 0_usize;
    while offset < size {
      let take = chunk_byte.min(size - offset);
      fill_payload_chunk_pattern(pattern, seed, offset as u64, &mut tmp[..take]);
      write_bytes(&mut stream, tmp[..take].to_vec()).await?;
      offset += take;
    }
    let cfg = ReadCfg::default_collect();
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let ok = is_success(reply.status);
    Ok(make_record(
      &reply,
      req_id,
      "put_stream",
      size as u64,
      ok,
      false,
    ))
  }

  /// Uploads one body from a single hashable buffer.
  async fn put_buffered_inner(&mut self, key: &str, size: usize, seed: u64) -> Result<OpRecord> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.object_path(key);
    let mut body = vec![0_u8; size];
    fill_payload_chunk(seed, 0, &mut body);
    let payload_sha = sha256_hex(&body);
    let len_text = size.to_string();
    let head = self.head_bytes(
      "PUT",
      &path,
      "",
      &[("content-length", len_text.as_str())],
      &payload_sha,
    );
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    write_bytes(&mut stream, body).await?;
    let cfg = ReadCfg::default_collect();
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let ok = is_success(reply.status);
    Ok(make_record(
      &reply,
      req_id,
      "put_buffered",
      size as u64,
      ok,
      false,
    ))
  }

  /// Reads one object and compares it against the deterministic generator.
  async fn get_streamed_inner(
    &mut self,
    key: &str,
    expected_byte: usize,
    seed: u64,
    pattern: PayloadPattern,
  ) -> Result<OpRecord> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.object_path(key);
    let head = self.head_bytes("GET", &path, "", &[], &sha256_hex(b""));
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let cfg = ReadCfg {
      verify_seed: Some(seed),
      verify_pattern: pattern,
      ..ReadCfg::default()
    };
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let digest_ok = is_success(reply.status)
      && reply.verify_ok
      && reply.decoded_byte == expected_byte as u64
      && reply.digest == expected_digest_pattern(pattern, seed, expected_byte as u64);
    Ok(make_record(
      &reply,
      req_id,
      "get_stream",
      reply.decoded_byte,
      digest_ok,
      false,
    ))
  }

  /// Reads one object head.
  async fn head_inner(&mut self, key: &str) -> Result<HeadOutcome> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.object_path(key);
    let head = self.head_bytes("HEAD", &path, "", &[], &sha256_hex(b""));
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let cfg = ReadCfg {
      skip_body: true,
      ..ReadCfg::default()
    };
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let ok = is_success(reply.status);
    let content_length = reply.content_length;
    Ok(HeadOutcome {
      record: make_record(&reply, req_id, "head_object", 0, ok, false),
      content_length,
    })
  }

  /// Deletes one object.
  async fn delete_inner(&mut self, key: &str) -> Result<OpRecord> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.object_path(key);
    let head = self.head_bytes("DELETE", &path, "", &[], &sha256_hex(b""));
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let cfg = ReadCfg::default_collect();
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    let ok = is_success(reply.status);
    Ok(make_record(&reply, req_id, "delete_object", 0, ok, false))
  }

  /// Reads a range and closes the socket after the first body chunk.
  async fn range_abort_inner(
    &mut self,
    key: &str,
    range: ByteRange,
    seed: u64,
  ) -> Result<RangeAbortOutcome> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.object_path(key);
    let range_text = format!("bytes={}-{}", range.start, range.end);
    let head = self.head_bytes(
      "GET",
      &path,
      "",
      &[("range", range_text.as_str())],
      &sha256_hex(b""),
    );
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let cfg = ReadCfg {
      verify_seed: Some(seed),
      base_offset: range.start,
      stop_after_byte: Some(1),
      ..ReadCfg::default()
    };
    let reply = finish_exchange(&mut stream, &cfg, start).await?;
    // The socket closes before the body finishes, so the client never observes
    // an acknowledged terminal chunk and no half object can stay visible.
    drop(stream);
    let terminal_chunk_absent = !reply.terminated;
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
      terminal_chunk_absent,
      content_range: reply.content_range.clone(),
      decoded_byte: reply.decoded_byte,
    })
  }

  /// Writes one upload head and first chunk, then closes the socket early.
  async fn put_abort_inner(&mut self, key: &str, size: usize, seed: u64) -> Result<OpRecord> {
    let req_id = self.take_id();
    let start = Instant::now();
    let path = self.object_path(key);
    let len_text = size.to_string();
    let head = self.head_bytes(
      "PUT",
      &path,
      "",
      &[("content-length", len_text.as_str())],
      UNSIGNED_PAYLOAD,
    );
    let mut stream = self.open().await?;
    write_bytes(&mut stream, head).await?;
    let first_byte = if size <= 1 {
      0
    } else {
      (size / 2).min(ABORT_PREFIX_BYTE)
    };
    if first_byte > 0 {
      let mut tmp = vec![0_u8; first_byte];
      fill_payload_chunk(seed, 0, &mut tmp);
      write_bytes(&mut stream, tmp).await?;
    }
    // Closing the socket before the declared body completes proves that the
    // server discards the partial upload instead of publishing a half object.
    drop(stream);
    let elapsed_ns = start.elapsed().as_nanos() as u64;
    Ok(OpRecord {
      req_id,
      op: "put_abort",
      first_byte_ns: 0,
      last_byte_ns: elapsed_ns,
      bytes: first_byte as u64,
      cancelled: true,
      digest_ok: false,
      status: 0,
    })
  }
}
