//! Native `hio` async TCP RESP2 pipeline client, seeder, and worker driver.

use core::str::from_utf8;
use std::{mem, net::SocketAddr, rc::Rc, thread::available_parallelism, time::Instant};

use anydb_bench::hist::Hist;
use hio::{
  RuntimeBuilder,
  buf::{ReadRentExt, WriteRentExt},
  current_net_core,
  rt::run_each_unpinned_with,
  spawn_local,
  tcp::TcpStream,
};
use itoa::Buffer as IntBuf;

use super::cli::{CliCfg, CmdKind, Endpoint, TargetKind, err_s};

type Res<T> = Result<T, String>;
type WorkerOut = (usize, Instant, Instant, Hist, Errs);

const RNG_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const LUA_SCRIPT: &str = "return redis.call('INCR', KEYS[1])";
const PAYLOAD: &str = "valkey_tcp_bench_payload_64bytes_0123456789abcdefghijklmnopqr";

/// Matrix point specification.
#[derive(Clone, Copy)]
pub(super) struct GroupSpec {
  pub(super) target: TargetKind,
  pub(super) cmd: CmdKind,
  pub(super) pipeline: usize,
  pub(super) sessions: usize,
}

/// Metrics collected from one single-repeat execution:
/// `[qps, p50_us, p95_us, p99_us, p999_us]`, `rss_byte`, `err_cnt`, `conn_reset_cnt`.
pub(super) struct SampleRun(
  pub(super) [f64; 5],
  pub(super) Option<u64>,
  pub(super) u64,
  pub(super) u64,
);

#[derive(Default)]
struct Errs {
  tot: u64,
  conn_reset: u64,
  last: Option<String>,
}

impl Errs {
  fn record(&mut self, reset: bool, msg: String) {
    self.tot += 1;
    if reset {
      self.conn_reset += 1;
    }
    if self.last.is_none() {
      self.last = Some(msg);
    }
  }

  fn merge(&mut self, other: Self) {
    self.tot += other.tot;
    self.conn_reset += other.conn_reset;
    if self.last.is_none() {
      self.last = other.last;
    }
  }
}

struct RespConn {
  stream: TcpStream,
  tx: Vec<u8>,
  rx: Vec<u8>,
  rx_pos: usize,
}

enum RespVal {
  Ok,
  Bulk(Option<Vec<u8>>),
  Err(String),
}

pub(super) fn div_f(a: f64, b: f64) -> f64 {
  if b <= f64::EPSILON || !a.is_finite() || !b.is_finite() {
    0.0
  } else {
    a / b
  }
}

pub(super) fn median_f64(vals: &mut [f64]) -> f64 {
  if vals.is_empty() {
    return 0.0;
  }
  vals.sort_by(f64::total_cmp);
  let mid = vals.len() / 2;
  if vals.len() % 2 == 1 {
    vals[mid]
  } else {
    0.5 * (vals[mid - 1] + vals[mid])
  }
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

fn push_cmd(out: &mut Vec<u8>, ibuf: &mut IntBuf, args: &[&[u8]]) {
  out.push(b'*');
  out.extend_from_slice(ibuf.format(args.len()).as_bytes());
  out.extend_from_slice(b"\r\n");
  for arg in args {
    out.push(b'$');
    out.extend_from_slice(ibuf.format(arg.len()).as_bytes());
    out.extend_from_slice(b"\r\n");
    out.extend_from_slice(arg);
    out.extend_from_slice(b"\r\n");
  }
}

fn encode_op(out: &mut Vec<u8>, ibuf: &mut IntBuf, cmd: CmdKind, key_id: usize, sha: &str) {
  let mut kbuf = [0_u8; 40];
  let kstr = ibuf.format(key_id);
  let pfx = match cmd {
    CmdKind::Get | CmdKind::Set => "vk:",
    CmdKind::Incr => "vk:cnt:",
    CmdKind::Hset => "vk:h:",
    CmdKind::Lpush => "vk:l:",
    CmdKind::Zadd => "vk:z:",
    CmdKind::Evalsha => "vk:lua:",
  };
  let (pl, kl) = (pfx.len(), kstr.len());
  kbuf[..pl].copy_from_slice(pfx.as_bytes());
  kbuf[pl..pl + kl].copy_from_slice(kstr.as_bytes());
  let key = &kbuf[..pl + kl];
  let mut sub = IntBuf::new();
  match cmd {
    CmdKind::Get => push_cmd(out, &mut sub, &[b"GET", key]),
    CmdKind::Set => push_cmd(out, &mut sub, &[b"SET", key, PAYLOAD.as_bytes()]),
    CmdKind::Incr => push_cmd(out, &mut sub, &[b"INCR", key]),
    CmdKind::Hset => push_cmd(out, &mut sub, &[b"HSET", key, b"f0", PAYLOAD.as_bytes()]),
    CmdKind::Lpush => push_cmd(out, &mut sub, &[b"LPUSH", key, PAYLOAD.as_bytes()]),
    CmdKind::Zadd => {
      let mut mb = [0_u8; 32];
      mb[..2].copy_from_slice(b"m:");
      mb[2..2 + kl].copy_from_slice(kstr.as_bytes());
      push_cmd(out, &mut sub, &[b"ZADD", key, b"1", &mb[..2 + kl]]);
    }
    CmdKind::Evalsha => push_cmd(out, &mut sub, &[b"EVALSHA", sha.as_bytes(), b"1", key]),
  }
}

impl RespConn {
  async fn open(addr: SocketAddr, auth: Option<&str>) -> Res<Self> {
    let stream = TcpStream::connect(current_net_core(), addr)
      .await
      .map_err(|e| format!("connect {addr}: {e}"))?;
    stream.set_nodelay(true).map_err(err_s)?;
    let mut conn = Self {
      stream,
      tx: Vec::with_capacity(8192),
      rx: Vec::with_capacity(16_384),
      rx_pos: 0,
    };
    let mut ibuf = IntBuf::new();
    if let Some(pass) = auth {
      push_cmd(&mut conn.tx, &mut ibuf, &[b"AUTH", pass.as_bytes()]);
      conn.flush().await.map_err(|(_, m)| m)?;
      if let RespVal::Err(e) = conn.read_reply(0).await.map_err(|(_, m)| m)? {
        return Err(format!("AUTH failed: {e}"));
      }
    }
    conn.tx.clear();
    push_cmd(&mut conn.tx, &mut ibuf, &[b"PING"]);
    conn.flush().await.map_err(|(_, m)| m)?;
    if let RespVal::Err(e) = conn.read_reply(0).await.map_err(|(_, m)| m)? {
      return Err(format!("PING failed: {e}"));
    }
    Ok(conn)
  }

  async fn flush(&mut self) -> Result<(), (bool, String)> {
    let (res, mut buf) = self.stream.write_all(mem::take(&mut self.tx)).await;
    buf.clear();
    self.tx = buf;
    res.map_err(|e| (true, format!("tcp write: {e}")))
  }

  async fn fill(&mut self) -> Result<(), (bool, String)> {
    if self.rx_pos > 0 {
      self.rx.drain(..self.rx_pos);
      self.rx_pos = 0;
    }
    if self.rx.capacity() - self.rx.len() < 16_384 {
      self.rx.reserve(16_384);
    }
    let (res, buf) = self.stream.append(mem::take(&mut self.rx)).await;
    self.rx = buf;
    if res.map_err(|e| (true, format!("tcp read: {e}")))? == 0 {
      return Err((true, String::from("connection reset / EOF")));
    }
    Ok(())
  }

  async fn read_line(&mut self) -> Result<Vec<u8>, (bool, String)> {
    loop {
      let avail = &self.rx[self.rx_pos..];
      if let Some(pos) = avail.windows(2).position(|w| w == b"\r\n") {
        let line = avail[..pos].to_vec();
        self.rx_pos += pos + 2;
        return Ok(line);
      }
      self.fill().await?;
    }
  }

  async fn read_reply(&mut self, depth: u8) -> Result<RespVal, (bool, String)> {
    if depth > 8 {
      return Err((false, String::from("RESP array nesting > 8")));
    }
    let line = self.read_line().await?;
    let (&tag, rest) = line
      .split_first()
      .ok_or_else(|| (false, String::from("empty RESP line")))?;
    let text = from_utf8(rest).map_err(|e| (false, format!("non-utf8 RESP: {e}")))?;
    match tag {
      b'+' | b':' => Ok(RespVal::Ok),
      b'-' => Ok(RespVal::Err(text.to_owned())),
      b'$' => {
        let len: isize = text
          .parse()
          .map_err(|e| (false, format!("bad bulk len: {e}")))?;
        if len < 0 {
          return Ok(RespVal::Bulk(None));
        }
        let n = usize::try_from(len).map_err(|_| (false, String::from("negative bulk len")))?;
        while self.rx.len() - self.rx_pos < n + 2 {
          self.fill().await?;
        }
        if &self.rx[self.rx_pos + n..self.rx_pos + n + 2] != b"\r\n" {
          return Err((false, String::from("malformed RESP bulk terminator")));
        }
        let out = self.rx[self.rx_pos..self.rx_pos + n].to_vec();
        self.rx_pos += n + 2;
        Ok(RespVal::Bulk(Some(out)))
      }
      b'*' => {
        let cnt: isize = text
          .parse()
          .map_err(|e| (false, format!("bad array len: {e}")))?;
        for _ in 0..cnt.max(0) {
          let _ = Box::pin(self.read_reply(depth + 1)).await?;
        }
        Ok(RespVal::Ok)
      }
      other => Err((false, format!("unknown RESP tag 0x{other:02x}"))),
    }
  }

  async fn exec_batch(&mut self, cnt: usize, errs: &mut Errs) -> Result<(), (bool, String)> {
    self.flush().await?;
    for _ in 0..cnt {
      if let RespVal::Err(msg) = self.read_reply(0).await? {
        errs.record(false, msg);
      }
    }
    Ok(())
  }
}

/// Loads the benchmark Lua script and seeds `cfg.keys` keys on `ep`.
pub(super) async fn prepare_endpoint(ep: &Endpoint, cfg: &CliCfg) -> Res<String> {
  let mut conn = RespConn::open(ep.addr, cfg.auth.as_deref()).await?;
  let mut ibuf = IntBuf::new();
  push_cmd(
    &mut conn.tx,
    &mut ibuf,
    &[b"SCRIPT", b"LOAD", LUA_SCRIPT.as_bytes()],
  );
  conn.flush().await.map_err(|(_, m)| m)?;
  let sha = match conn.read_reply(0).await.map_err(|(_, m)| m)? {
    RespVal::Bulk(Some(bytes)) => String::from_utf8(bytes).map_err(err_s)?,
    RespVal::Err(msg) => return Err(format!("SCRIPT LOAD failed: {msg}")),
    _ => return Err(String::from("SCRIPT LOAD unexpected reply")),
  };
  let mut errs = Errs::default();
  for start in (0..cfg.keys).step_by(256) {
    let end = (start + 256).min(cfg.keys);
    conn.tx.clear();
    for k in start..end {
      encode_op(&mut conn.tx, &mut ibuf, CmdKind::Set, k, &sha);
    }
    conn
      .exec_batch(end - start, &mut errs)
      .await
      .map_err(|(_, m)| m)?;
    if errs.tot > 0 {
      return Err(errs.last.unwrap_or_else(|| String::from("seed SET failed")));
    }
  }
  let _ = conn.stream.close().await;
  Ok(sha)
}

/// Queries `INFO memory` over TCP for peak RSS or fallback used memory in bytes.
pub(super) async fn query_server_rss(ep: &Endpoint, auth: Option<&str>) -> Option<u64> {
  let mut conn = RespConn::open(ep.addr, auth).await.ok()?;
  let mut ibuf = IntBuf::new();
  push_cmd(&mut conn.tx, &mut ibuf, &[b"INFO", b"memory"]);
  conn.flush().await.ok()?;
  let reply = conn.read_reply(0).await.ok()?;
  let _ = conn.stream.close().await;
  let RespVal::Bulk(Some(raw)) = reply else {
    return None;
  };
  let (mut peak, mut fallback) = (None::<u64>, None::<u64>);
  for line in from_utf8(&raw).ok()?.lines().map(str::trim) {
    if let Some(v) = line
      .strip_prefix("used_memory_rss_peak:")
      .or_else(|| line.strip_prefix("used_memory_rss:"))
      && let Ok(n) = v.trim().parse::<u64>()
    {
      peak = Some(peak.map_or(n, |p| p.max(n)));
    } else if let Some(v) = line.strip_prefix("used_memory:")
      && let Ok(n) = v.trim().parse::<u64>()
    {
      fallback = Some(fallback.map_or(n, |p| p.max(n)));
    }
  }
  peak.or(fallback)
}

async fn native_worker(
  ep: Rc<Endpoint>,
  cfg: Rc<CliCfg>,
  spec: GroupSpec,
  sha: Rc<String>,
  wid: usize,
) -> Res<WorkerOut> {
  let mut conn = RespConn::open(ep.addr, cfg.auth.as_deref()).await?;
  let mut ibuf = IntBuf::new();
  let mut rng = RNG_SEED ^ ((wid as u64 + 1).wrapping_mul(RNG_SEED));
  let (mut errs, mut hist) = (Errs::default(), Hist::new().map_err(err_s)?);
  let warm = usize::from(cfg.warmup > 0) * share(cfg.warmup, spec.sessions, wid).max(1);
  let mine = share(cfg.ops, spec.sessions, wid);
  let (mut ops, mut start, mut end) = (0_usize, Instant::now(), Instant::now());
  for is_warm in [true, false] {
    if !is_warm {
      start = Instant::now();
    }
    let mut rem = if is_warm { warm } else { mine };
    while rem > 0 {
      let b = rem.min(spec.pipeline);
      conn.tx.clear();
      for _ in 0..b {
        let key_id = usize::try_from(next_rng(&mut rng) % cfg.keys as u64).map_err(err_s)?;
        encode_op(&mut conn.tx, &mut ibuf, spec.cmd, key_id, &sha);
      }
      let prev_tot = errs.tot;
      let t0 = Instant::now();
      match conn.exec_batch(b, &mut errs).await {
        Ok(()) if !is_warm && errs.tot == prev_tot => {
          hist.record_duration(t0.elapsed()).map_err(err_s)?;
          ops += b;
        }
        Ok(()) => {}
        Err((reset, msg)) => {
          errs.record(reset, msg);
          if !is_warm && rem > b {
            let _ = conn.stream.close().await;
            conn = RespConn::open(ep.addr, cfg.auth.as_deref()).await?;
          }
        }
      }
      if is_warm && errs.tot > 0 {
        let _ = conn.stream.close().await;
        return Err(errs.last.unwrap_or_else(|| String::from("warmup failed")));
      }
      rem -= b;
    }
    if !is_warm {
      end = Instant::now();
    }
  }
  let _ = conn.stream.close().await;
  Ok((ops, start, end, hist, errs))
}

/// Runs one native `hio` multi-core RESP2 pipeline measurement.
pub(super) fn run_native_once(
  ep: &Endpoint,
  cfg: &CliCfg,
  spec: GroupSpec,
  sha: &str,
) -> Res<SampleRun> {
  let avail = available_parallelism().map(usize::from).unwrap_or(1);
  let cores = spec.sessions.min(avail).max(1);
  let core_res = run_each_unpinned_with(
    cores,
    |_, _, b| b,
    |ctx| {
      let (ep_c, cfg_c, sha_c) = (ep.clone(), cfg.clone(), sha.to_owned());
      async move {
        let (ep_rc, cfg_rc, sha_rc) = (Rc::new(ep_c), Rc::new(cfg_c), Rc::new(sha_c));
        let mut h_li = Vec::new();
        for wid in (ctx.core_idx..spec.sessions).step_by(cores) {
          if share(cfg_rc.ops, spec.sessions, wid) > 0 {
            h_li.push(spawn_local(native_worker(
              Rc::clone(&ep_rc),
              Rc::clone(&cfg_rc),
              spec,
              Rc::clone(&sha_rc),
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

  let (mut hist, mut errs, mut ops) = (Hist::new().map_err(err_s)?, Errs::default(), 0_usize);
  let (mut min_s, mut max_e): (Option<Instant>, Option<Instant>) = (None, None);
  for res in core_res {
    for (w_ops, ws, we, wh, w_errs) in res? {
      ops += w_ops;
      errs.merge(w_errs);
      hist.merge(&wh).map_err(err_s)?;
      min_s = Some(min_s.map_or(ws, |c| c.min(ws)));
      max_e = Some(max_e.map_or(we, |c| c.max(we)));
    }
  }
  let el = min_s
    .zip(max_e)
    .map_or(0.0, |(s, e)| e.saturating_duration_since(s).as_secs_f64());
  let sum = hist.summary();
  let rss = RuntimeBuilder::new()
    .build()
    .map_err(err_s)?
    .block_on(Box::pin(query_server_rss(ep, cfg.auth.as_deref())));
  Ok(SampleRun(
    [
      div_f(ops as f64, el),
      sum.p50_us,
      sum.p95_us,
      sum.p99_us,
      hist.p999_us(),
    ],
    rss,
    errs.tot,
    errs.conn_reset,
  ))
}
