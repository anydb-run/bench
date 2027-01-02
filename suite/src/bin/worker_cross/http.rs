//! Async HTTP/1.1 keep-alive client and multi-core load generator over `hio`.

use core::{fmt::Write as FmtWrite, str::from_utf8};
use std::{io::Write as IoWrite, mem, rc::Rc, thread::available_parallelism, time::Instant};

use anydb_bench::hist::Hist;
use hio::{
  buf::{ReadRentExt, WriteRentExt},
  current_net_core,
  rt::run_each_unpinned_with,
  spawn_local,
  tcp::TcpStream,
};
use ihash::hash256;

use super::cli::{CliCfg, HttpEndpoint, TargetSpec, WorkloadKind, err_s};

type Res<T> = Result<T, String>;
pub(super) type DigestSample = (u64, u16, [u8; 32]);
type WorkerOut = (usize, Instant, Instant, Hist, Errs, Vec<DigestSample>);

const RNG_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const SAMPLE_CHECK_LIMIT: usize = 32;
const WORKER_JS: &str = include_str!("../../../../docker/worker_cross/worker.js");

fn b64_encode(raw: &[u8]) -> String {
  const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
  let mut out = String::with_capacity(raw.len().div_ceil(3) * 4);
  for chunk in raw.chunks(3) {
    let triple = (u32::from(chunk[0]) << 16)
      | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
      | u32::from(*chunk.get(2).unwrap_or(&0));
    out.push(TABLE[((triple >> 18) & 0x3f) as usize] as char);
    out.push(TABLE[((triple >> 12) & 0x3f) as usize] as char);
    out.push(if chunk.len() > 1 {
      TABLE[((triple >> 6) & 0x3f) as usize] as char
    } else {
      '='
    });
    out.push(if chunk.len() > 2 {
      TABLE[(triple & 0x3f) as usize] as char
    } else {
      '='
    });
  }
  out
}

/// Builds the default deploy JSON manifest embedding `docker/worker_cross/worker.js`.
pub(super) fn build_default_deploy_json(tenant_id: u64, module: &str) -> Vec<u8> {
  let b64 = b64_encode(WORKER_JS.as_bytes());
  format!(
    "{{\"manifest\":{{\"schema_ver\":1,\"tenant_id\":{tenant_id},\"name\":\"{module}\",\"entry\":\"index.js\",\
     \"chunk_li\":[{{\"path\":\"index.js\",\"kind\":\"esm\",\"size\":{},\"crc32c\":0,\"encoding\":\"identity\"}}],\
     \"binding_li\":[{{\"binding\":\"DB\",\"db_name\":\"anydb\",\"read_only\":false}}],\
     \"bucket_li\":[{{\"binding\":\"BUCKET\",\"prefix\":\"wc\",\"read_only\":false}}],\
     \"valkey_li\":[{{\"binding\":\"VALKEY\",\"db\":0,\"prefix\":\"wc:\",\"read_only\":false,\"allow_script\":true}}],\
     \"compat_date\":\"2026-01-01\"}},\"chunk_li\":[{{\"path\":\"index.js\",\"data_b64\":\"{b64}\"}}]}}",
    WORKER_JS.len()
  )
  .into_bytes()
}

/// Aggregated HTTP execution metrics for one `(target, workload, concurrency)` run.
pub(super) struct HttpRunOut {
  pub(super) req_cnt: usize,
  pub(super) elapsed_s: f64,
  pub(super) qps: f64,
  pub(super) p50_us: f64,
  pub(super) p95_us: f64,
  pub(super) p99_us: f64,
  pub(super) p999_us: f64,
  pub(super) err_cnt: u64,
  pub(super) last_err: Option<String>,
  pub(super) digest_li: Vec<DigestSample>,
}

#[derive(Default)]
struct Errs {
  tot: u64,
  last: Option<String>,
}

impl Errs {
  fn record(&mut self, msg: String) {
    self.tot += 1;
    if self.last.is_none() {
      self.last = Some(msg);
    }
  }

  fn merge(&mut self, other: Self) {
    self.tot += other.tot;
    if self.last.is_none() {
      self.last = other.last;
    }
  }
}

struct HttpConn {
  stream: TcpStream,
  tx: Vec<u8>,
  rx: Vec<u8>,
  rx_pos: usize,
}

struct HttpReply {
  status: u16,
  close: bool,
  body: Vec<u8>,
}

fn share(tot: usize, conc: usize, wid: usize) -> usize {
  tot / conc + usize::from(wid < tot % conc)
}

fn next_rng(s: &mut u64) -> u64 {
  let mut v = if *s == 0 { RNG_SEED } else { *s };
  v ^= v << 13;
  v ^= v >> 7;
  v ^= v << 17;
  *s = v;
  v
}

pub(super) fn div_f(a: f64, b: f64) -> f64 {
  if b <= f64::EPSILON || !a.is_finite() || !b.is_finite() {
    0.0
  } else {
    a / b
  }
}

impl HttpConn {
  async fn open(ep: &HttpEndpoint) -> Res<Self> {
    let stream = TcpStream::connect(current_net_core(), ep.addr)
      .await
      .map_err(|e| format!("connect {}: {e}", ep.addr))?;
    stream.set_nodelay(true).map_err(err_s)?;
    Ok(Self {
      stream,
      tx: Vec::with_capacity(8192),
      rx: Vec::with_capacity(16_384),
      rx_pos: 0,
    })
  }

  async fn fill(&mut self) -> Res<()> {
    if self.rx_pos > 0 {
      self.rx.drain(..self.rx_pos);
      self.rx_pos = 0;
    }
    if self.rx.capacity() - self.rx.len() < 16_384 {
      self.rx.reserve(16_384);
    }
    let (res, buf) = self.stream.append(mem::take(&mut self.rx)).await;
    self.rx = buf;
    if res.map_err(|e| format!("http read: {e}"))? == 0 {
      return Err(String::from("http unexpected EOF"));
    }
    Ok(())
  }

  async fn read_head_bytes(&mut self) -> Res<Vec<u8>> {
    loop {
      let avail = &self.rx[self.rx_pos..];
      if let Some(pos) = avail.windows(4).position(|w| w == b"\r\n\r\n") {
        let head = avail[..pos].to_vec();
        self.rx_pos += pos + 4;
        return Ok(head);
      }
      if avail.len() > 64 * 1024 {
        return Err(String::from("http response header > 64 KiB"));
      }
      self.fill().await?;
    }
  }

  async fn read_exact(&mut self, len: usize) -> Res<Vec<u8>> {
    while self.rx.len() - self.rx_pos < len {
      self.fill().await?;
    }
    let out = self.rx[self.rx_pos..self.rx_pos + len].to_vec();
    self.rx_pos += len;
    Ok(out)
  }

  async fn read_line(&mut self) -> Res<String> {
    loop {
      let avail = &self.rx[self.rx_pos..];
      if let Some(pos) = avail.windows(2).position(|w| w == b"\r\n") {
        let s = from_utf8(&avail[..pos])
          .map_err(|e| format!("non-utf8 line: {e}"))?
          .to_owned();
        self.rx_pos += pos + 2;
        return Ok(s);
      }
      self.fill().await?;
    }
  }

  async fn read_chunked(&mut self) -> Res<Vec<u8>> {
    let mut body = Vec::new();
    loop {
      let size_line = self.read_line().await?;
      let hex = size_line.split(';').next().unwrap_or("").trim();
      let len =
        usize::from_str_radix(hex, 16).map_err(|e| format!("bad chunk size '{hex}': {e}"))?;
      if len == 0 {
        while !self.read_line().await?.is_empty() {}
        return Ok(body);
      }
      body.extend_from_slice(&self.read_exact(len).await?);
      let crlf = self.read_exact(2).await?;
      if crlf != b"\r\n" {
        return Err(String::from("malformed chunk terminator"));
      }
    }
  }

  async fn exchange(&mut self) -> Res<HttpReply> {
    let (res, mut buf) = self.stream.write_all(mem::take(&mut self.tx)).await;
    buf.clear();
    self.tx = buf;
    res.map_err(|e| format!("http write: {e}"))?;

    let head_raw = self.read_head_bytes().await?;
    let head_str = from_utf8(&head_raw).map_err(|e| format!("non-utf8 head: {e}"))?;
    let mut lines = head_str.split("\r\n");
    let status_line = lines.next().ok_or("empty HTTP status line")?;
    let status: u16 = status_line
      .split_whitespace()
      .nth(1)
      .ok_or("missing HTTP status code")?
      .parse()
      .map_err(|e| format!("bad HTTP status: {e}"))?;

    let (mut content_len, mut chunked, mut close) = (None::<usize>, false, false);
    for line in lines {
      if let Some((k, v)) = line.split_once(':') {
        let key = k.trim();
        let val = v.trim();
        if key.eq_ignore_ascii_case("content-length") {
          content_len = Some(
            val
              .parse()
              .map_err(|e| format!("bad Content-Length: {e}"))?,
          );
        } else if key.eq_ignore_ascii_case("transfer-encoding")
          && val.to_ascii_lowercase().contains("chunked")
        {
          chunked = true;
        } else if key.eq_ignore_ascii_case("connection") && val.eq_ignore_ascii_case("close") {
          close = true;
        }
      }
    }
    let body = if chunked {
      self.read_chunked().await?
    } else if let Some(n) = content_len {
      self.read_exact(n).await?
    } else {
      Vec::new()
    };
    Ok(HttpReply {
      status,
      close,
      body,
    })
  }
}

/// Posts a JSON bundle manifest to the admin deploy endpoint before Group A runs.
pub(super) async fn post_json(ep: &HttpEndpoint, bearer: Option<&str>, body: &[u8]) -> Res<u16> {
  let mut conn = HttpConn::open(ep).await?;
  let path = if ep.base_path.is_empty() {
    "/"
  } else {
    ep.base_path.as_str()
  };
  let _ = write!(
    conn.tx,
    "POST {path} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n",
    ep.host,
    ep.port,
    body.len()
  );
  if let Some(tok) = bearer {
    let _ = write!(conn.tx, "Authorization: Bearer {tok}\r\n");
  }
  conn.tx.extend_from_slice(b"Connection: close\r\n\r\n");
  conn.tx.extend_from_slice(body);
  let reply = conn.exchange().await?;
  let _ = conn.stream.close().await;
  if !(200..300).contains(&reply.status) {
    return Err(format!("deploy POST {path} returned HTTP {}", reply.status));
  }
  Ok(reply.status)
}

async fn send_seed_req(
  mut conn: HttpConn,
  ep: &HttpEndpoint,
  method: &str,
  suffix: &str,
  body: &[u8],
) -> Res<HttpConn> {
  conn.tx.clear();
  let _ = write!(
    conn.tx,
    "{method} {}{suffix} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
    ep.base_path,
    ep.host,
    ep.port,
    body.len()
  );
  conn.tx.extend_from_slice(body);
  let rep = match conn.exchange().await {
    Ok(r) => r,
    Err(e) => {
      let _ = conn.stream.close().await;
      return Err(e);
    }
  };
  if !(200..300).contains(&rep.status) {
    let _ = conn.stream.close().await;
    return Err(format!(
      "seed {method} {suffix} returned HTTP {}",
      rep.status
    ));
  }
  if rep.close {
    let _ = conn.stream.close().await;
    return HttpConn::open(ep).await;
  }
  Ok(conn)
}

/// Initializes schema and deterministic sample keys `0..SAMPLE_CHECK_LIMIT` on `ep`
/// for the backends required by `workload_li`.
pub(super) async fn seed_target(
  ep: &HttpEndpoint,
  payload_bytes: usize,
  workload_li: &[WorkloadKind],
) -> Res<()> {
  let need_pg = workload_li
    .iter()
    .any(|w| matches!(w, WorkloadKind::PgPointRw | WorkloadKind::CompositeBiz));
  let need_s3 = workload_li
    .iter()
    .any(|w| matches!(w, WorkloadKind::S3SmallMidRw | WorkloadKind::CompositeBiz));
  let need_valkey = workload_li
    .iter()
    .any(|w| matches!(w, WorkloadKind::ValkeyKvLua | WorkloadKind::CompositeBiz));

  let mut conn = HttpConn::open(ep).await?;
  let _ = write!(
    conn.tx,
    "POST {}/init HTTP/1.1\r\nHost: {}:{}\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n",
    ep.base_path, ep.host, ep.port
  );
  let init_reply = conn.exchange().await?;
  if init_reply.status >= 500 {
    let _ = conn.stream.close().await;
    return Err(format!(
      "seed POST /init returned HTTP {}",
      init_reply.status
    ));
  }
  if init_reply.close {
    let _ = conn.stream.close().await;
    conn = HttpConn::open(ep).await?;
  }
  let s3_buf = need_s3.then(|| "a".repeat(payload_bytes));
  if need_pg || need_s3 || need_valkey {
    for id in 0..SAMPLE_CHECK_LIMIT as u64 {
      if need_pg {
        let suffix = format!("/pg/point?id={id}");
        let body = format!("{{\"id\":{id},\"val\":\"v_{id}\"}}");
        conn = send_seed_req(conn, ep, "POST", &suffix, body.as_bytes()).await?;
      }
      if let Some(buf) = &s3_buf {
        let suffix = format!("/s3/obj/k_{id}");
        conn = send_seed_req(conn, ep, "PUT", &suffix, buf.as_bytes()).await?;
      }
      if need_valkey {
        let body = format!("{{\"key\":\"wc:vk:{id}\",\"val\":\"v_{id}\",\"op\":\"lua\"}}");
        conn = send_seed_req(conn, ep, "POST", "/valkey/lua", body.as_bytes()).await?;
      }
    }
  }
  let _ = conn.stream.close().await;
  Ok(())
}

/// Re-seeds S3 sample keys `0..SAMPLE_CHECK_LIMIT` with `payload_bytes`.
pub(super) async fn seed_s3_keys(ep: &HttpEndpoint, payload_bytes: usize) -> Res<()> {
  let mut conn = HttpConn::open(ep).await?;
  let s3_buf = "a".repeat(payload_bytes);
  for id in 0..SAMPLE_CHECK_LIMIT as u64 {
    let suffix = format!("/s3/obj/k_{id}");
    conn = send_seed_req(conn, ep, "PUT", &suffix, s3_buf.as_bytes()).await?;
  }
  let _ = conn.stream.close().await;
  Ok(())
}

fn encode_workload_req(
  tx: &mut Vec<u8>,
  ep: &HttpEndpoint,
  workload: WorkloadKind,
  op_idx: u64,
  s3_buf: &str,
) {
  tx.clear();
  let write_op = op_idx % 2 == 1;
  let key_id = op_idx;
  let mut body = String::new();
  let (method, suffix) = match workload {
    WorkloadKind::PgPointRw => {
      if write_op {
        let _ = write!(body, "{{\"id\":{key_id},\"val\":\"v_{key_id}\"}}");
        ("POST", format!("/pg/point?id={key_id}"))
      } else {
        ("GET", format!("/pg/point?id={key_id}"))
      }
    }
    WorkloadKind::S3SmallMidRw => {
      if write_op {
        body.push_str(s3_buf);
        ("PUT", format!("/s3/obj/k_{key_id}"))
      } else {
        ("GET", format!("/s3/obj/k_{key_id}"))
      }
    }
    WorkloadKind::ValkeyKvLua => {
      if write_op {
        let _ = write!(
          body,
          "{{\"key\":\"wc:vk:{key_id}\",\"val\":\"v_{key_id}\",\"op\":\"lua\"}}"
        );
        ("POST", String::from("/valkey/lua"))
      } else {
        ("GET", format!("/valkey/kv?key=wc:vk:{key_id}"))
      }
    }
    WorkloadKind::CompositeBiz => {
      let _ = write!(
        body,
        "{{\"session\":\"wc:s_{key_id}\",\"account\":{key_id},\"obj\":\"o_{key_id}\",\"val\":\"v_{key_id}\"}}"
      );
      ("POST", String::from("/composite"))
    }
  };
  let _ = write!(
    tx,
    "{method} {}{suffix} HTTP/1.1\r\nHost: {}:{}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n",
    ep.base_path,
    ep.host,
    ep.port,
    body.len()
  );
  tx.extend_from_slice(body.as_bytes());
}

async fn http_worker(
  ep: Rc<HttpEndpoint>,
  cfg: Rc<CliCfg>,
  workload: WorkloadKind,
  payload_bytes: usize,
  concurrency: usize,
  wid: usize,
) -> Res<WorkerOut> {
  let mut conn = HttpConn::open(&ep).await?;
  let mut rng = RNG_SEED ^ ((wid as u64 + 1).wrapping_mul(RNG_SEED));
  let s3_buf = "a".repeat(payload_bytes);
  let (mut errs, mut hist) = (Errs::default(), Hist::new().map_err(err_s)?);
  let mut digest_li = Vec::new();
  let warm = usize::from(cfg.warmup > 0) * share(cfg.warmup, concurrency, wid).max(1);
  let mine = share(cfg.requests, concurrency, wid);
  let (mut done, mut start, mut end) = (0_usize, Instant::now(), Instant::now());

  for is_warm in [true, false] {
    if !is_warm {
      start = Instant::now();
    }
    let count = if is_warm { warm } else { mine };
    for idx in 0..count {
      let seed = if idx < SAMPLE_CHECK_LIMIT && !is_warm && wid == 0 {
        idx as u64
      } else {
        SAMPLE_CHECK_LIMIT as u64 + (next_rng(&mut rng) % 10_000)
      };
      encode_workload_req(&mut conn.tx, &ep, workload, seed, &s3_buf);
      let t0 = Instant::now();
      match conn.exchange().await {
        Ok(reply) => {
          if !is_warm {
            hist.record_duration(t0.elapsed()).map_err(err_s)?;
            if (200..300).contains(&reply.status) {
              done += 1;
              if wid == 0 && digest_li.len() < SAMPLE_CHECK_LIMIT {
                digest_li.push((seed, reply.status, hash256(&reply.body)));
              }
            } else {
              errs.record(format!("HTTP {}", reply.status));
            }
          } else if !(200..300).contains(&reply.status) {
            let _ = conn.stream.close().await;
            return Err(format!("warmup HTTP {}", reply.status));
          }
          if reply.close {
            let _ = conn.stream.close().await;
            conn = HttpConn::open(&ep).await?;
          }
        }
        Err(msg) => {
          if is_warm {
            let _ = conn.stream.close().await;
            return Err(format!("warmup {msg}"));
          }
          errs.record(msg);
          let _ = conn.stream.close().await;
          conn = HttpConn::open(&ep).await?;
        }
      }
    }
    if !is_warm {
      end = Instant::now();
    }
  }
  let _ = conn.stream.close().await;
  Ok((done, start, end, hist, errs, digest_li))
}

/// Runs the concurrent HTTP load for one `(target, workload, payload_bytes, concurrency)` case.
pub(super) fn run_http_case(
  target: &TargetSpec,
  cfg: &CliCfg,
  workload: WorkloadKind,
  payload_bytes: usize,
  concurrency: usize,
) -> Res<HttpRunOut> {
  let avail = available_parallelism().map(usize::from).unwrap_or(1);
  let cores = concurrency.min(avail).max(1);
  let core_res = run_each_unpinned_with(
    cores,
    |_, _, b| b,
    |ctx| {
      let (ep_c, cfg_c) = (target.endpoint.clone(), cfg.clone());
      async move {
        let (ep_rc, cfg_rc) = (Rc::new(ep_c), Rc::new(cfg_c));
        let mut h_li = Vec::new();
        for wid in (ctx.core_idx..concurrency).step_by(cores) {
          if share(cfg_rc.requests, concurrency, wid) > 0 {
            h_li.push(spawn_local(http_worker(
              Rc::clone(&ep_rc),
              Rc::clone(&cfg_rc),
              workload,
              payload_bytes,
              concurrency,
              wid,
            )));
          }
        }
        let mut out = Vec::with_capacity(h_li.len());
        for h in h_li {
          out.push(h.await.map_err(|e| format!("worker join: {e}"))??);
        }
        Ok::<Vec<WorkerOut>, String>(out)
      }
    },
  )
  .map_err(|e| format!("hio runtime: {e}"))?;

  let (mut hist, mut errs, mut req_cnt) = (Hist::new().map_err(err_s)?, Errs::default(), 0_usize);
  let (mut min_s, mut max_e): (Option<Instant>, Option<Instant>) = (None, None);
  let mut digest_li = Vec::new();
  for res in core_res {
    for (w_done, ws, we, wh, w_errs, w_dig) in res? {
      req_cnt += w_done;
      errs.merge(w_errs);
      hist.merge(&wh).map_err(err_s)?;
      min_s = Some(min_s.map_or(ws, |c| c.min(ws)));
      max_e = Some(max_e.map_or(we, |c| c.max(we)));
      if digest_li.is_empty() && !w_dig.is_empty() {
        digest_li = w_dig;
      }
    }
  }
  let elapsed_s = min_s
    .zip(max_e)
    .map_or(0.0, |(s, e)| e.saturating_duration_since(s).as_secs_f64());
  let sum = hist.summary();
  Ok(HttpRunOut {
    req_cnt,
    elapsed_s,
    qps: div_f(req_cnt as f64, elapsed_s),
    p50_us: sum.p50_us,
    p95_us: sum.p95_us,
    p99_us: sum.p99_us,
    p999_us: hist.p999_us(),
    err_cnt: errs.tot,
    last_err: errs.last,
    digest_li,
  })
}
