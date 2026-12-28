//! Loopback mock S3 server for the mixed-object S3 benchmark tests.
//!
//! The server owns one in-memory bucket, answers `CreateBucket`,
//! `ListObjectsV2`, `PutObject`, `GetObject` (with `Range`), `HeadObject` and
//! `DeleteObject`, frames every object body with chunked transfer encoding and
//! discards an upload whose declared body never arrived. The shutdown sentinel
//! stops the accept loop so the owning core returns cleanly.

use std::{
  io::Write as IoWrite,
  net::{Ipv4Addr, TcpStream as StdTcpStream},
};

use hio::{
  buf::{LocalBuf, LocalBufMut, WriteRentExt},
  tcp::{TcpListener, TcpStream},
};
use hio_trait::AsyncReadRent;

/// Chunk size of every chunked mock response.
const MOCK_CHUNK_BYTE: usize = 16 * 1024;
/// Keys per mock list page.
const MOCK_LIST_PAGE: usize = 4;
/// Largest accepted mock request head.
const MOCK_HEAD_MAX: usize = 64 * 1024;
/// Read buffer size of the mock server.
const MOCK_READ_BUF_BYTE: usize = 64 * 1024;

/// In-memory object store of the loopback mock S3 server.
#[derive(Default)]
struct MockStore {
  /// Currently created bucket.
  bucket: Option<String>,
  /// Sorted object list of the bucket.
  obj_li: Vec<(String, Vec<u8>)>,
}

impl MockStore {
  /// Looks up one object of the bound bucket.
  fn get(&self, key: &str) -> Option<&[u8]> {
    let pos = self
      .obj_li
      .binary_search_by(|(name, _)| name.as_str().cmp(key))
      .ok()?;
    Some(self.obj_li[pos].1.as_slice())
  }

  /// Stores one object, replacing an existing key.
  fn put(&mut self, key: String, data: Vec<u8>) {
    match self
      .obj_li
      .binary_search_by(|(name, _)| name.as_str().cmp(key.as_str()))
    {
      Ok(pos) => self.obj_li[pos].1 = data,
      Err(pos) => self.obj_li.insert(pos, (key, data)),
    }
  }

  /// Removes one object and reports whether it existed.
  fn delete(&mut self, key: &str) -> bool {
    match self
      .obj_li
      .binary_search_by(|(name, _)| name.as_str().cmp(key))
    {
      Ok(pos) => {
        self.obj_li.remove(pos);
        true
      }
      Err(_) => false,
    }
  }

  /// Builds the `ListObjectsV2` XML page starting at `token`.
  fn list_xml(&self, bucket: &str, token: Option<&str>) -> String {
    let start = token
      .and_then(|raw| raw.parse::<usize>().ok())
      .unwrap_or(0)
      .min(self.obj_li.len());
    let end = (start + MOCK_LIST_PAGE).min(self.obj_li.len());
    let truncated = end < self.obj_li.len();
    let mut xml = String::from("<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult>");
    xml.push_str(&format!("<Name>{bucket}</Name>"));
    xml.push_str(&format!("<IsTruncated>{truncated}</IsTruncated>"));
    if truncated {
      xml.push_str(&format!(
        "<NextContinuationToken>{end}</NextContinuationToken>"
      ));
    }
    for (key, _) in &self.obj_li[start..end] {
      xml.push_str(&format!("<Contents><Key>{key}</Key></Contents>"));
    }
    xml.push_str("</ListBucketResult>");
    xml
  }
}

/// One parsed mock request.
struct MockRequest {
  /// HTTP method.
  method: String,
  /// Request path without the query string.
  path: String,
  /// Raw query string.
  query: String,
  /// Lowercase header pairs.
  header_li: Vec<(String, String)>,
  /// Request body bytes.
  body: Vec<u8>,
  /// Whether the whole declared body arrived.
  complete: bool,
}

impl MockRequest {
  /// First value of header `name`.
  fn header(&self, name: &str) -> Option<&str> {
    self
      .header_li
      .iter()
      .find(|(key, _)| key == name)
      .map(|(_, value)| value.as_str())
  }
}

/// Result of reading one mocked request.
enum ReadOutcome {
  /// A complete request head, with a body when one was declared.
  Request(MockRequest),
  /// The peer closed before sending anything.
  Closed,
}

/// Response body of one mock reply.
enum MockBody {
  /// No body at all.
  Empty,
  /// Body framed by `Content-Length`.
  Fixed(Vec<u8>),
  /// Body framed by chunked transfer encoding.
  Chunked(Vec<u8>),
}

/// One mock reply.
struct MockReply {
  /// Status code.
  status: u16,
  /// Extra response headers.
  head_li: Vec<(&'static str, String)>,
  /// Response body.
  body: MockBody,
}

impl MockReply {
  /// Empty 2xx reply.
  fn empty(status: u16) -> Self {
    Self {
      status,
      head_li: Vec::new(),
      body: MockBody::Empty,
    }
  }

  /// Fixed-length reply.
  fn fixed(status: u16, body: Vec<u8>) -> Self {
    Self {
      status,
      head_li: Vec::new(),
      body: MockBody::Fixed(body),
    }
  }

  /// XML error reply.
  fn error(status: u16, code: &str) -> Self {
    Self::fixed(
      status,
      format!("<Error><Code>{code}</Code></Error>").into_bytes(),
    )
  }
}

/// Serves mock S3 requests until the shutdown sentinel arrives.
pub(crate) async fn serve(listener: TcpListener) -> Result<(), String> {
  let mut store = MockStore::default();
  loop {
    let (mut stream, _peer) = listener.accept().await.map_err(|err| err.to_string())?;
    let request = match read_request(&mut stream).await? {
      ReadOutcome::Request(request) => request,
      ReadOutcome::Closed => continue,
    };
    if !request.complete {
      // The client closed an upload before its declared body arrived, so the
      // half object is discarded and no response is sent.
      continue;
    }
    let shutdown = request.path == "/__shutdown__";
    let reply = dispatch(&mut store, &request);
    let _ = write_reply(&mut stream, &reply).await;
    if shutdown {
      return Ok(());
    }
  }
}

/// Sends the mock server shutdown sentinel.
pub(crate) fn send_shutdown(port: u16) {
  if let Ok(mut stream) = StdTcpStream::connect((Ipv4Addr::LOCALHOST, port)) {
    let _ = stream
      .write_all(b"GET /__shutdown__ HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
  }
}

/// Reads one request head and its declared body.
async fn read_request(stream: &mut TcpStream) -> Result<ReadOutcome, String> {
  let mut raw: Vec<u8> = Vec::new();
  let head_end = loop {
    if let Some(pos) = find_bytes(&raw, b"\r\n\r\n") {
      break pos;
    }
    if raw.len() > MOCK_HEAD_MAX {
      return Err(String::from("mock request head too large"));
    }
    let buf = LocalBufMut::with_cap(MOCK_READ_BUF_BYTE);
    let (res, buf) = stream.read(buf).await;
    let n = res.map_err(|err| err.to_string())?;
    if n == 0 {
      return Ok(ReadOutcome::Closed);
    }
    raw.extend_from_slice(&buf.as_slice()[..n]);
  };
  let head_text = String::from_utf8_lossy(&raw[..head_end]).into_owned();
  let mut line_li = head_text.split("\r\n");
  let request_line = line_li.next().unwrap_or("");
  let mut part_li = request_line.split_whitespace();
  let method = part_li.next().unwrap_or("").to_owned();
  let target = part_li.next().unwrap_or("/").to_owned();
  let mut header_li = Vec::new();
  for line in line_li {
    if let Some((name, value)) = line.split_once(':') {
      header_li.push((name.trim().to_ascii_lowercase(), value.trim().to_owned()));
    }
  }
  let content_length = header_li
    .iter()
    .find(|(name, _)| name == "content-length")
    .and_then(|(_, value)| value.parse::<usize>().ok());
  let mut body = raw[head_end + 4..].to_vec();
  let mut complete = true;
  if let Some(expected) = content_length {
    while body.len() < expected {
      let buf = LocalBufMut::with_cap(MOCK_READ_BUF_BYTE);
      let (res, buf) = stream.read(buf).await;
      let n = res.unwrap_or(0);
      if n == 0 {
        complete = false;
        break;
      }
      body.extend_from_slice(&buf.as_slice()[..n]);
    }
  }
  let (path, query) = match target.split_once('?') {
    Some((path, query)) => (path.to_owned(), query.to_owned()),
    None => (target, String::new()),
  };
  Ok(ReadOutcome::Request(MockRequest {
    method,
    path,
    query,
    header_li,
    body,
    complete,
  }))
}

/// Dispatches one request against the mock store.
fn dispatch(store: &mut MockStore, request: &MockRequest) -> MockReply {
  if request.path == "/__shutdown__" {
    return MockReply::fixed(200, b"bye".to_vec());
  }
  let trimmed = request.path.strip_prefix('/').unwrap_or(&request.path);
  let (bucket, key) = match trimmed.split_once('/') {
    Some((bucket, key)) => (bucket, key),
    None => (trimmed, ""),
  };
  if key.is_empty() {
    return match request.method.as_str() {
      "PUT" => {
        store.bucket = Some(bucket.to_owned());
        store.obj_li.clear();
        MockReply::empty(200)
      }
      "DELETE" => {
        store.bucket = None;
        store.obj_li.clear();
        MockReply::empty(204)
      }
      "GET" => {
        if store.bucket.as_deref() != Some(bucket) {
          return MockReply::error(404, "NoSuchBucket");
        }
        let token = query_param(&request.query, "continuation-token");
        MockReply::fixed(200, store.list_xml(bucket, token.as_deref()).into_bytes())
      }
      _ => MockReply::error(400, "InvalidRequest"),
    };
  }
  if store.bucket.as_deref() != Some(bucket) {
    return MockReply::error(404, "NoSuchBucket");
  }
  match request.method.as_str() {
    "PUT" => {
      store.put(key.to_owned(), request.body.clone());
      MockReply::empty(200)
    }
    "DELETE" => {
      if store.delete(key) {
        MockReply::empty(204)
      } else {
        MockReply::error(404, "NoSuchKey")
      }
    }
    "HEAD" => match store.get(key) {
      Some(data) => MockReply {
        status: 200,
        head_li: vec![
          ("Content-Length", data.len().to_string()),
          ("ETag", String::from("\"mock\"")),
        ],
        body: MockBody::Empty,
      },
      None => MockReply {
        status: 404,
        head_li: vec![("Content-Length", String::from("0"))],
        body: MockBody::Empty,
      },
    },
    "GET" => match store.get(key) {
      None => MockReply::error(404, "NoSuchKey"),
      Some(data) => {
        let total = data.len();
        match request
          .header("range")
          .and_then(|value| parse_range(value, total))
        {
          Some((start, end)) => MockReply {
            status: 206,
            head_li: vec![
              ("Content-Range", format!("bytes {start}-{end}/{total}")),
              ("ETag", String::from("\"mock\"")),
            ],
            body: MockBody::Chunked(data[start..=end].to_vec()),
          },
          None => MockReply {
            status: 200,
            head_li: vec![("ETag", String::from("\"mock\""))],
            body: MockBody::Chunked(data.to_vec()),
          },
        }
      }
    },
    _ => MockReply::error(400, "InvalidRequest"),
  }
}

/// Writes one mocked reply.
async fn write_reply(stream: &mut TcpStream, reply: &MockReply) -> Result<(), String> {
  let mut out = Vec::new();
  out.extend_from_slice(
    format!(
      "HTTP/1.1 {} {}\r\n",
      reply.status,
      reason_phrase(reply.status)
    )
    .as_bytes(),
  );
  for (name, value) in &reply.head_li {
    out.extend_from_slice(format!("{name}: {value}\r\n").as_bytes());
  }
  match &reply.body {
    MockBody::Empty => {}
    MockBody::Fixed(data) => {
      out.extend_from_slice(format!("Content-Length: {}\r\n", data.len()).as_bytes());
    }
    MockBody::Chunked(_) => out.extend_from_slice(b"Transfer-Encoding: chunked\r\n"),
  }
  out.extend_from_slice(b"Connection: close\r\n\r\n");
  match &reply.body {
    MockBody::Empty => {}
    MockBody::Fixed(data) => out.extend_from_slice(data),
    MockBody::Chunked(data) => {
      for chunk in data.chunks(MOCK_CHUNK_BYTE) {
        out.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        out.extend_from_slice(chunk);
        out.extend_from_slice(b"\r\n");
      }
      out.extend_from_slice(b"0\r\n\r\n");
    }
  }
  let (res, _buf) = stream.write_all(LocalBuf::from_vec(out)).await;
  res.map_err(|err| err.to_string())
}

/// Parses one `bytes=start-end` range header.
fn parse_range(value: &str, total: usize) -> Option<(usize, usize)> {
  let spec = value.trim().strip_prefix("bytes=")?;
  let (start_text, end_text) = spec.split_once('-')?;
  let start = start_text.parse::<usize>().ok()?;
  if start >= total {
    return None;
  }
  let end = match end_text {
    "" => total - 1,
    text => text.parse::<usize>().ok()?.min(total - 1),
  };
  (start <= end).then_some((start, end))
}

/// Value of query parameter `name`.
fn query_param(query: &str, name: &str) -> Option<String> {
  for pair in query.split('&') {
    if let Some((key, value)) = pair.split_once('=')
      && key == name
    {
      return Some(value.to_owned());
    }
  }
  None
}

/// Reason phrase of one status code.
fn reason_phrase(status: u16) -> &'static str {
  match status {
    200 => "OK",
    204 => "No Content",
    206 => "Partial Content",
    400 => "Bad Request",
    404 => "Not Found",
    _ => "Status",
  }
}

/// Position of `needle` inside `haystack`.
fn find_bytes(haystack: &[u8], needle: &[u8]) -> Option<usize> {
  if needle.is_empty() || haystack.len() < needle.len() {
    return None;
  }
  haystack
    .windows(needle.len())
    .position(|window| window == needle)
}
