//! Regression tests for AWS SigV4 query canonicalization, `ListObjectsV2`
//! continuation pagination, and preserving reports when cleanup fails.

use std::{
  env::temp_dir,
  fs::{create_dir_all, read_to_string, remove_dir_all},
  io::{Read, Write},
  net::{Ipv4Addr, TcpListener as StdTcpListener, TcpStream as StdTcpStream},
  path::PathBuf,
  process::id,
  thread,
  time::{SystemTime, UNIX_EPOCH},
};

use anydb_bench::s3::{
  AccessDist, S3BenchConfig, S3Client, SignInput, UNSIGNED_PAYLOAD, WorkloadMix, canonical_query,
  canonical_uri, report::persist_files, run, sign_headers, uri_encode,
};
use hio::RuntimeBuilder;
use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

/// Empty SHA-256 hex digest.
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
/// Placeholder identifier for loopback SigV4 tests.
const MOCK_ID: &str = "test-s3-access";
/// Placeholder byte string for loopback SigV4 tests.
const MOCK_BYTES: &str = "test-s3-secret-key";

/// RAII temporary directory removed when the test finishes.
struct TempDir(PathBuf);

impl TempDir {
  fn new(label: &str) -> Self {
    let path = temp_dir().join(format!("ev1-03-{label}-{}", id()));
    let _ = remove_dir_all(&path);
    create_dir_all(&path).expect("create temp dir");
    Self(path)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    let _ = remove_dir_all(&self.0);
  }
}

/// Captured raw HTTP/1.1 request from the loopback mock server.
struct CapturedReq {
  method: String,
  target: String,
  header_li: Vec<(String, String)>,
  body: Vec<u8>,
}

impl CapturedReq {
  fn header(&self, name: &str) -> Option<&str> {
    self
      .header_li
      .iter()
      .find(|(key, _)| key.eq_ignore_ascii_case(name))
      .map(|(_, value)| value.as_str())
  }
}

/// Reads one HTTP/1.1 request head and its declared `Content-Length` body.
fn read_http_req(stream: &mut StdTcpStream) -> Option<CapturedReq> {
  let mut raw = Vec::new();
  let mut buf = [0_u8; 4_096];
  let head_end = loop {
    if let Some(pos) = raw.windows(4).position(|win| win == b"\r\n\r\n") {
      break pos;
    }
    let n = stream.read(&mut buf).ok()?;
    if n == 0 {
      return None;
    }
    raw.extend_from_slice(&buf[..n]);
  };
  let head = String::from_utf8_lossy(&raw[..head_end]).into_owned();
  let mut lines = head.split("\r\n");
  let req_line = lines.next()?;
  let mut parts = req_line.split_whitespace();
  let method = parts.next()?.to_owned();
  let target = parts.next()?.to_owned();
  let mut header_li = Vec::new();
  for line in lines {
    if let Some((name, val)) = line.split_once(':') {
      header_li.push((name.trim().to_ascii_lowercase(), val.trim().to_owned()));
    }
  }
  let expected_len = header_li
    .iter()
    .find(|(name, _)| name == "content-length")
    .and_then(|(_, val)| val.parse::<usize>().ok())
    .unwrap_or(0);
  let mut body = raw[head_end + 4..].to_vec();
  while body.len() < expected_len {
    let n = stream.read(&mut buf).ok()?;
    if n == 0 {
      break;
    }
    body.extend_from_slice(&buf[..n]);
  }
  body.truncate(expected_len);
  Some(CapturedReq {
    method,
    target,
    header_li,
    body,
  })
}

/// Writes one fixed-length HTTP/1.1 reply and closes the connection.
fn write_http_reply(stream: &mut StdTcpStream, status: u16, body: &[u8]) {
  let reason = match status {
    200 => "OK",
    204 => "No Content",
    403 => "Forbidden",
    404 => "Not Found",
    _ => "Status",
  };
  let head = format!(
    "HTTP/1.1 {status} {reason}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
    body.len()
  );
  let _ = stream.write_all(head.as_bytes());
  if !body.is_empty() {
    let _ = stream.write_all(body);
  }
}

/// Writes a `HEAD` reply carrying `Content-Length` without a body.
fn write_head_reply(stream: &mut StdTcpStream, status: u16, content_len: usize) {
  let reason = if status == 200 { "OK" } else { "Not Found" };
  let head = format!(
    "HTTP/1.1 {status} {reason}\r\nContent-Length: {content_len}\r\nConnection: close\r\n\r\n"
  );
  let _ = stream.write_all(head.as_bytes());
}

/// Sends the shutdown sentinel to a loopback mock listener.
fn send_shutdown(port: u16) {
  if let Ok(mut stream) = StdTcpStream::connect((Ipv4Addr::LOCALHOST, port)) {
    let _ = stream
      .write_all(b"GET /__shutdown__ HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n");
  }
}

fn unix_secs_now() -> i64 {
  SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| dur.as_secs() as i64)
    .unwrap_or(0)
}

#[test]
fn ev1_03_sigv4_canonical_query_and_uri_encode_vectors() {
  assert_eq!(
    uri_encode(
      "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~",
      true
    ),
    "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_.~"
  );
  assert_eq!(
    uri_encode("a/b+c=d e&f?中文", true),
    "a%2Fb%2Bc%3Dd%20e%26f%3F%E4%B8%AD%E6%96%87"
  );
  assert_eq!(uri_encode("dir/sub+1", false), "dir/sub%2B1");
  assert_eq!(
    canonical_uri("/bucket/a+b/c=d%2fe"),
    "/bucket/a%2Bb/c%3Dd%2Fe"
  );

  // Multi-parameter sorting and uppercase hex normalization.
  assert_eq!(
    canonical_query("list-type=2&continuation-token=1ueGcxLJn%2Babc%2Fdef%3D%3D"),
    "continuation-token=1ueGcxLJn%2Babc%2Fdef%3D%3D&list-type=2"
  );
  assert_eq!(
    canonical_query("list-type=2&continuation-token=a%2fb%2bc%3d"),
    "continuation-token=a%2Fb%2Bc%3D&list-type=2"
  );
  assert_eq!(
    canonical_query("uploadId=u%2F1%2B2%3D&partNumber=2"),
    "partNumber=2&uploadId=u%2F1%2B2%3D"
  );
  assert_eq!(
    canonical_query("prefix=a%2Fb&delimiter=%2F&max-keys=100&list-type=2&continuation-token=t%3D1"),
    "continuation-token=t%3D1&delimiter=%2F&list-type=2&max-keys=100&prefix=a%2Fb"
  );
  assert_eq!(canonical_query("a=2&a=1&b="), "a=1&a=2&b=");
  assert_eq!(canonical_query("uploads"), "uploads=");
  assert_eq!(canonical_query("delete"), "delete=");
  assert_eq!(
    canonical_query("versions&key-marker=k%2F1"),
    "key-marker=k%2F1&versions="
  );

  // Independent Python-verified AWS SigV4 signatures for multi-parameter queries.
  let sorted_list = sign_headers(&SignInput {
    method: "GET",
    host: "127.0.0.1:9000",
    path: "/bench-bucket",
    query: "continuation-token=1ueGcxLJn%2Babc%2Fdef%3D%3D&list-type=2",
    access_key: MOCK_ID,
    secret: MOCK_BYTES.as_bytes(),
    region: "us-east-1",
    now_secs: 1_700_000_000,
    payload_sha256: EMPTY_SHA256,
  });
  let unsorted_list = sign_headers(&SignInput {
    method: "GET",
    host: "127.0.0.1:9000",
    path: "/bench-bucket",
    query: "list-type=2&continuation-token=1ueGcxLJn%2Babc%2Fdef%3D%3D",
    access_key: MOCK_ID,
    secret: MOCK_BYTES.as_bytes(),
    region: "us-east-1",
    now_secs: 1_700_000_000,
    payload_sha256: EMPTY_SHA256,
  });
  assert_eq!(sorted_list.authorization, unsorted_list.authorization);
  assert!(
    sorted_list
      .authorization
      .ends_with("Signature=e03fef0ce6306ea194765314561f5153b5de715f4cc07cb80f8a7b5592bd3c81")
  );

  let mp_sorted = sign_headers(&SignInput {
    method: "PUT",
    host: "127.0.0.1:9000",
    path: "/bench-bucket/obj/k",
    query: "partNumber=2&uploadId=u%2F1%2B2%3D",
    access_key: MOCK_ID,
    secret: MOCK_BYTES.as_bytes(),
    region: "us-east-1",
    now_secs: 1_700_000_000,
    payload_sha256: UNSIGNED_PAYLOAD,
  });
  let mp_unsorted = sign_headers(&SignInput {
    method: "PUT",
    host: "127.0.0.1:9000",
    path: "/bench-bucket/obj/k",
    query: "uploadId=u%2F1%2B2%3D&partNumber=2",
    access_key: MOCK_ID,
    secret: MOCK_BYTES.as_bytes(),
    region: "us-east-1",
    now_secs: 1_700_000_000,
    payload_sha256: UNSIGNED_PAYLOAD,
  });
  assert_eq!(mp_sorted.authorization, mp_unsorted.authorization);
  assert!(
    mp_sorted
      .authorization
      .ends_with("Signature=0417436c8ff071e24a0188efe009e9efeec1f0521277a2b53c97949fc621072d")
  );
}

#[test]
fn ev1_03_list_objects_v2_wire_query_and_sigv4_signature() {
  let rt = RuntimeBuilder::new().build().expect("runtime");
  let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
  let port = listener.local_addr().expect("local_addr").port();

  let before_secs = unix_secs_now();
  let server = thread::Builder::new()
    .name(String::from("ev1_03_list_mock"))
    .spawn(move || {
      let mut seen = Vec::new();
      for conn in listener.incoming() {
        let Ok(mut stream) = conn else {
          break;
        };
        let Some(req) = read_http_req(&mut stream) else {
          continue;
        };
        if req.target == "/__shutdown__" {
          write_http_reply(&mut stream, 200, b"bye");
          break;
        }
        let query = req
          .target
          .split_once('?')
          .map(|(_, q)| q)
          .unwrap_or_default();
        let body = match query {
          "list-type=2" => String::from(
            "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>1ueGcxLJn+abc/def==</NextContinuationToken><Contents><Key>k0</Key></Contents></ListBucketResult>",
          ),
          "continuation-token=1ueGcxLJn%2Babc%2Fdef%3D%3D&list-type=2" => String::from(
            "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>page2/end=</NextContinuationToken><Contents><Key>k1</Key></Contents></ListBucketResult>",
          ),
          "continuation-token=page2%2Fend%3D&list-type=2" => String::from(
            "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>k2</Key></Contents></ListBucketResult>",
          ),
          _ => {
            write_http_reply(
              &mut stream,
              403,
              b"<Error><Code>SignatureDoesNotMatch</Code></Error>",
            );
            seen.push(req);
            continue;
          }
        };
        write_http_reply(&mut stream, 200, body.as_bytes());
        seen.push(req);
      }
      seen
    })
    .expect("spawn server");

  let keys = rt.block_on(Box::pin(async move {
    let mut client = S3Client::new(
      "127.0.0.1",
      port,
      "ev1-bkt",
      "us-east-1",
      MOCK_ID,
      MOCK_BYTES,
    )
    .expect("client");
    let p1 = client.list_objects_v2(None).await.expect("page 1");
    assert_eq!(p1.record.status, 200);
    let p2 = client
      .list_objects_v2(p1.next_token.as_deref())
      .await
      .expect("page 2");
    assert_eq!(p2.record.status, 200);
    let p3 = client
      .list_objects_v2(p2.next_token.as_deref())
      .await
      .expect("page 3");
    assert_eq!(p3.record.status, 200);
    assert!(!p3.truncated);
    let mut keys = Vec::new();
    keys.extend(p1.key_li);
    keys.extend(p2.key_li);
    keys.extend(p3.key_li);
    keys
  }));
  send_shutdown(port);
  let captured = server.join().expect("join server");
  let after_secs = unix_secs_now();

  assert_eq!(keys, vec!["k0", "k1", "k2"]);
  assert_eq!(captured.len(), 3);
  let expected_targets = [
    "/ev1-bkt?list-type=2",
    "/ev1-bkt?continuation-token=1ueGcxLJn%2Babc%2Fdef%3D%3D&list-type=2",
    "/ev1-bkt?continuation-token=page2%2Fend%3D&list-type=2",
  ];
  let host_hdr = format!("127.0.0.1:{port}");
  for (req, expected_target) in captured.iter().zip(expected_targets) {
    assert_eq!(req.method, "GET");
    assert_eq!(req.target, expected_target);
    let (path, query) = req.target.split_once('?').expect("query present");
    let amz_date = req.header("x-amz-date").expect("x-amz-date");
    let auth = req.header("authorization").expect("authorization");
    let sha = req
      .header("x-amz-content-sha256")
      .expect("x-amz-content-sha256");
    assert_eq!(sha, EMPTY_SHA256);
    let matched = (before_secs - 1..=after_secs + 1).any(|ts| {
      let expected = sign_headers(&SignInput {
        method: "GET",
        host: &host_hdr,
        path,
        query,
        access_key: MOCK_ID,
        secret: MOCK_BYTES.as_bytes(),
        region: "us-east-1",
        now_secs: ts,
        payload_sha256: EMPTY_SHA256,
      });
      expected.amz_date == amz_date && expected.authorization == auth
    });
    assert!(
      matched,
      "signature mismatch for target={expected_target} amz_date={amz_date} auth={auth}"
    );
  }
}

#[test]
fn ev1_03_cleanup_failure_preserves_and_persists_report() {
  let rt = RuntimeBuilder::new().build().expect("runtime");
  let listener = StdTcpListener::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind");
  let port = listener.local_addr().expect("local_addr").port();
  let config = S3BenchConfig {
    mode: String::from("smoke"),
    host: String::from("127.0.0.1"),
    port,
    region: String::from("us-east-1"),
    access_key: String::from(MOCK_ID),
    secret_key: String::from(MOCK_BYTES),
    bucket: String::from("ev1-cleanup-err"),
    obj_cnt: 2,
    concurrency_li: vec![1],
    size_li: vec![1_024, 4_096],
    dist_li: vec![AccessDist::Uniform],
    mix_li: vec![WorkloadMix::ReadWrite50],
    round_cnt: 1,
    round_secs: 0,
    stream_window_bytes: 1_024,
    cancel: false,
    cleanup: true,
  };

  let server = thread::Builder::new()
    .name(String::from("ev1_03_cleanup_mock"))
    .spawn(move || {
      let mut objects: Vec<(String, Vec<u8>)> = Vec::new();
      for conn in listener.incoming() {
        let Ok(mut stream) = conn else {
          break;
        };
        let Some(req) = read_http_req(&mut stream) else {
          continue;
        };
        if req.target == "/__shutdown__" {
          write_http_reply(&mut stream, 200, b"bye");
          break;
        }
        let path = req
          .target
          .split_once('?')
          .map(|(p, _)| p)
          .unwrap_or(req.target.as_str());
        let trimmed = path.strip_prefix('/').unwrap_or(path);
        let key = trimmed
          .split_once('/')
          .map(|(_, k)| k.to_owned())
          .unwrap_or_default();
        if key.is_empty() {
          match req.method.as_str() {
            "PUT" => write_http_reply(&mut stream, 200, &[]),
            "GET" => write_http_reply(
              &mut stream,
              403,
              b"<Error><Code>SignatureDoesNotMatch</Code></Error>",
            ),
            _ => write_http_reply(&mut stream, 404, &[]),
          }
          continue;
        }
        match req.method.as_str() {
          "PUT" => {
            if let Some(entry) = objects.iter_mut().find(|(name, _)| *name == key) {
              entry.1 = req.body;
            } else {
              objects.push((key, req.body));
            }
            write_http_reply(&mut stream, 200, &[]);
          }
          "HEAD" => match objects.iter().find(|(name, _)| *name == key) {
            Some((_, data)) => write_head_reply(&mut stream, 200, data.len()),
            None => write_head_reply(&mut stream, 404, 0),
          },
          "GET" => match objects.iter().find(|(name, _)| *name == key) {
            Some((_, data)) => write_http_reply(&mut stream, 200, data),
            None => write_http_reply(&mut stream, 404, b"<Error><Code>NoSuchKey</Code></Error>"),
          },
          "DELETE" => {
            if let Some(pos) = objects.iter().position(|(name, _)| *name == key) {
              objects.remove(pos);
              write_http_reply(&mut stream, 204, &[]);
            } else {
              write_http_reply(&mut stream, 404, &[]);
            }
          }
          _ => write_http_reply(&mut stream, 404, &[]),
        }
      }
    })
    .expect("spawn mock server");

  let result = rt.block_on(Box::pin(run::run(&config)));
  send_shutdown(port);
  server.join().expect("join mock server");
  let report = result.expect("run must return report even when cleanup fails");

  assert!(report.ryow_passed, "{}", report.ryow_detail);
  assert_eq!(report.group_li.len(), config.group_cnt());
  assert_eq!(report.valid_group_cnt(), config.group_cnt());
  assert_eq!(report.ablation.buffered_status, 200);
  assert_eq!(report.ablation.streamed_status, 200);
  assert!(!report.cleanup.clean);
  let err_msg = report
    .cleanup
    .cleanup_err
    .as_deref()
    .expect("cleanup_err must be recorded");
  assert!(err_msg.contains("403"), "unexpected cleanup_err: {err_msg}");
  assert!(!report.passed());

  let dir = TempDir::new("cleanup-persist");
  let out_base = dir.0.join("ev1-report");
  let out_str = out_base.to_string_lossy().into_owned();
  let json = report.to_json().expect("serialize json");
  let md = report.to_markdown();
  let (json_path, md_path) = persist_files(&out_str, &json, &md).expect("persist report files");

  let json_disk = read_to_string(&json_path).expect("read persisted json");
  let parsed: Value = from_str(&json_disk).expect("parse persisted json");
  assert_eq!(
    parsed["group_li"].as_array().map(|arr| arr.len()),
    Some(config.group_cnt())
  );
  assert_eq!(parsed["cleanup"]["clean"].as_bool(), Some(false));
  assert!(
    parsed["cleanup"]["cleanup_err"]
      .as_str()
      .is_some_and(|msg| msg.contains("403"))
  );
  let md_disk = read_to_string(&md_path).expect("read persisted markdown");
  assert!(md_disk.contains("cleanup_err:"));
  assert!(md_disk.contains("403"));
}
