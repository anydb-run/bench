//! High-concurrency and pipelined PG v3 point-lookup benchmark runner.
//! Multi-core `hio` pools, `Bind`+`Execute`xK+`Sync` pipelines, `= ANY($1)` vs mixed `IN`, covering vs heap fetch.

use core::{
  fmt::{Display, Write as _},
  str::from_utf8,
};
use std::{
  env,
  io::{self, BufWriter, Write},
  mem,
  net::{SocketAddr, ToSocketAddrs},
  process::ExitCode,
  rc::Rc,
  thread::available_parallelism,
  time::Instant,
};

use anydb_bench::{
  clickbench::client::{ClientCfg, PgClient, proto},
  hist::Hist,
  proc_util,
  report::float_value,
  target::Target,
  tpcc::config::{DEFAULT_ANYDB_DB, DEFAULT_ANYDB_PASSWORD, DEFAULT_ANYDB_USER, DEFAULT_HOST},
};
use anydb_pg_proto::{
  BeMessage, ClientExchange, MAX_FRAME_LEN, PROTOCOL_VERSION_3, SCRAM_SHA_256, md5_password,
};
use hio::{
  buf::{ReadRentExt, WriteRentExt},
  current_net_core,
  rt::run_each_unpinned_with,
  spawn_local,
  tcp::TcpStream,
};
use sonic_rs::{Array, Object, to_string_pretty};

type Res<T> = Result<T, String>;
type WorkerOut = (usize, usize, u64, Instant, Instant, Hist, Errs);

const TABLE: &str = "point_in_mt_bench";
const COVER_IDX: &str = "idx_point_in_mt_u_cov";
const RNG_SEED: u64 = 0x9e37_79b9_7f4a_7c15;
const INT8_OID: u32 = 20;
const INT8_ARR_OID: u32 = 1016;
const USAGE: &str =
  "Usage: point_in_mt [--endpoint host:port] [--db DB] [--user USER] [--json PATH]
  [--concurrency 1,8,32] [--pipeline 1,16] [--ops 1000] [--warmup 100] [--rows 10000]
  [--in-sizes 1,4,16,64,256,1024,1025] [--mode pk|any_arr|mixed_in|covering|heap_fetch|all]\n";

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mode {
  Pk,
  AnyArr,
  MixedIn,
  Covering,
  HeapFetch,
}

impl Mode {
  const fn name(self) -> &'static str {
    match self {
      Self::Pk => "pk",
      Self::AnyArr => "any_arr",
      Self::MixedIn => "mixed_in",
      Self::Covering => "covering",
      Self::HeapFetch => "heap_fetch",
    }
  }
}

/// Case parameters: `(mode, concurrency, pipeline, in_size)`.
#[derive(Clone, Copy)]
struct Spec(Mode, usize, usize, usize);

#[derive(Clone)]
struct Cfg {
  pg: ClientCfg,
  conc: Vec<usize>,
  pipe: Vec<usize>,
  ops: usize,
  warmup: usize,
  rows: usize,
  in_li: Vec<usize>,
  modes: Vec<Mode>,
  json: Option<String>,
}

#[derive(Default)]
struct Errs {
  tot: u64,
  bad: u64,
  srv: u64,
  row: u64,
  io: u64,
  last: Option<String>,
}

impl Errs {
  fn wire(&mut self, bad: bool, msg: String) {
    self.tot += 1;
    *(if bad { &mut self.bad } else { &mut self.io }) += 1;
    if self.last.is_none() {
      self.last = Some(msg);
    }
  }
}

/// Aggregated case output: `(spec, ops, batches, rows, start, end, hist, errs)`.
struct CaseOut(Spec, usize, usize, u64, Instant, Instant, Hist, Errs);

struct AsyncPg {
  stream: TcpStream,
  tx: Vec<u8>,
  rx: Vec<u8>,
  rx_pos: usize,
}

fn err_s(e: impl Display) -> String {
  e.to_string()
}
fn share(tot: usize, conc: usize, wid: usize) -> usize {
  tot / conc + usize::from(wid < tot % conc)
}
fn div_f(a: f64, b: f64) -> f64 {
  if b <= f64::EPSILON { 0.0 } else { a / b }
}

impl AsyncPg {
  async fn open(addr: SocketAddr, cfg: &ClientCfg, spec: Spec) -> Res<Self> {
    let s = TcpStream::connect(current_net_core(), addr)
      .await
      .map_err(|e| format!("connect {addr}: {e}"))?;
    s.set_nodelay(true).map_err(err_s)?;
    let (tx, rx) = (Vec::with_capacity(4096), Vec::with_capacity(16_384));
    let mut c = Self {
      stream: s,
      tx,
      rx,
      rx_pos: 0,
    };
    c.auth(cfg).await?;
    if spec.0 != Mode::MixedIn {
      let stmt = format!("pmt_{}_{}", spec.0.name(), spec.3);
      let (oid, cnt) = if spec.0 == Mode::AnyArr {
        (INT8_ARR_OID, 1)
      } else {
        (INT8_OID, spec.3)
      };
      let sql = build_sql(spec.0, spec.3);
      c.tx.clear();
      push_parse(&mut c.tx, &stmt, &sql, oid, cnt)?;
      push_msg(&mut c.tx, b'S', |_| {})?;
      let mut errs = Errs::default();
      let _ = c
        .exec_batch([1, 0, 0, 0], &mut errs)
        .await
        .map_err(|(_, m)| m)?;
      if errs.tot > 0 {
        return Err(errs.last.unwrap_or_else(|| format!("parse failed: {stmt}")));
      }
    }
    Ok(c)
  }

  async fn flush(&mut self) -> Result<(), (bool, String)> {
    let (res, mut buf) = self.stream.write_all(mem::take(&mut self.tx)).await;
    buf.clear();
    self.tx = buf;
    res.map_err(|e| (false, e.to_string()))
  }

  async fn frame(&mut self) -> Result<(u8, usize, usize), (bool, String)> {
    loop {
      let avail = self.rx.len() - self.rx_pos;
      if avail >= 5 {
        let h = &self.rx[self.rx_pos..self.rx_pos + 5];
        let len = i32::from_be_bytes([h[1], h[2], h[3], h[4]]);
        if len < 4 || ((len - 4) as usize) > MAX_FRAME_LEN {
          return Err((true, format!("bad frame len {len}")));
        }
        let tot = 5 + (len - 4) as usize;
        if avail >= tot {
          let (s, tag) = (self.rx_pos + 5, self.rx[self.rx_pos]);
          self.rx_pos += tot;
          return Ok((tag, s, self.rx_pos));
        }
      }
      if self.rx_pos > 0 {
        self.rx.drain(..self.rx_pos);
        self.rx_pos = 0;
      }
      if self.rx.capacity() - self.rx.len() < 16_384 {
        self.rx.reserve(16_384);
      }
      let (res, buf) = self.stream.append(mem::take(&mut self.rx)).await;
      self.rx = buf;
      if res.map_err(|e| (false, e.to_string()))? == 0 {
        return Err((false, String::from("unexpected EOF")));
      }
    }
  }

  async fn auth(&mut self, cfg: &ClientCfg) -> Res<()> {
    let (u, p) = (cfg.user.as_str(), cfg.password.as_str());
    self.tx.clear();
    self.tx.extend_from_slice(&[0; 4]);
    self.tx.extend_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
    for (k, v) in [("user", u), ("database", cfg.db.as_str())] {
      cstr(&mut self.tx, k);
      cstr(&mut self.tx, v);
    }
    self.tx.push(0);
    let len = i32::try_from(self.tx.len()).map_err(err_s)?;
    self.tx[0..4].copy_from_slice(&len.to_be_bytes());
    self.flush().await.map_err(|(_, m)| m)?;
    let (mut ex, mut ok) = (None::<ClientExchange>, false);
    loop {
      let (_t, s, e) = self.frame().await.map_err(|(_, m)| m)?;
      self.tx.clear();
      match BeMessage::parse_frame(&self.rx[s - 5..e]).map_err(|err| format!("auth: {err}"))? {
        BeMessage::AuthenticationOk => ok = true,
        BeMessage::AuthenticationCleartextPassword => push_msg(&mut self.tx, b'p', |b| cstr(b, p))?,
        BeMessage::AuthenticationMd5Password { salt } => {
          let h = md5_password(p.as_bytes(), u, salt);
          push_msg(&mut self.tx, b'p', |b| cstr(b, h.as_str()))?;
        }
        BeMessage::AuthenticationSasl { method_li } => {
          if !method_li.contains(&SCRAM_SHA_256) {
            return Err(String::from("no SCRAM-SHA-256"));
          }
          let c = ClientExchange::new(u, p).map_err(err_s)?;
          let d = c.first();
          let dlen = i32::try_from(d.len()).map_err(err_s)?;
          push_msg(&mut self.tx, b'p', |b| {
            cstr(b, SCRAM_SHA_256);
            b.extend_from_slice(&dlen.to_be_bytes());
            b.extend_from_slice(d.as_bytes());
          })?;
          ex = Some(c);
        }
        BeMessage::AuthenticationSaslContinue { data } => {
          let fin = ex
            .as_mut()
            .ok_or("bad SASL")?
            .final_message(from_utf8(data).map_err(err_s)?)
            .map_err(err_s)?;
          push_msg(&mut self.tx, b'p', |b| b.extend_from_slice(fin.as_bytes()))?;
        }
        BeMessage::AuthenticationSaslFinal { data } => {
          ex.as_mut()
            .ok_or("bad SASL")?
            .verify_server_final(from_utf8(data).map_err(err_s)?)
            .map_err(err_s)?;
        }
        BeMessage::ErrorResponse(e) => {
          return Err(format!("{}: {}", e.sqlstate.as_str(), e.message));
        }
        BeMessage::ReadyForQuery { .. } => break,
        _ => {}
      }
      if !self.tx.is_empty() {
        self.flush().await.map_err(|(_, m)| m)?;
      }
    }
    ok.then_some(())
      .ok_or_else(|| String::from("missing AuthenticationOk"))
  }

  async fn exec_batch(&mut self, exp: [usize; 4], errs: &mut Errs) -> Result<u64, (bool, String)> {
    self.flush().await?;
    let (mut gp, mut gb, mut gc, mut gr, mut saw_err) = (0, 0, 0, 0, false);
    loop {
      let (tag, s, e) = self.frame().await?;
      match tag {
        b'1' if e == s => gp += 1,
        b'2' if e == s => gb += 1,
        b'D' if e - s >= 2 => gr += 1,
        b'C' => gc += 1,
        b'E' => {
          saw_err = true;
          errs.srv += 1;
          let (st, m) = proto::pg_error(&self.rx[s..e]);
          if errs.last.is_none() {
            errs.last = Some(format!("{st}: {m}"));
          }
        }
        b'Z' if e - s != 1 => {
          errs.wire(true, format!("bad ReadyForQuery len {}", e - s));
          break;
        }
        b'Z' => break,
        b'T' | b'n' | b'N' | b'S' | b'I' | b't' | b'A' => {}
        _ => errs.wire(true, format!("bad frame 0x{tag:02x} len={}", e - s)),
      }
    }
    if saw_err {
      errs.tot += 1;
    } else if [gp, gb, gc] != [exp[0], exp[1], exp[2]] {
      errs.wire(
        true,
        format!("proto {gp}/{} {gb}/{} {gc}/{}", exp[0], exp[1], exp[2]),
      );
    }
    if !saw_err && gr != exp[3] {
      errs.tot += 1;
      errs.row += 1;
      if errs.last.is_none() {
        errs.last = Some(format!("row mismatch {gr}/{}", exp[3]));
      }
    }
    Ok(gr as u64)
  }
}

fn cstr(out: &mut Vec<u8>, s: &str) {
  out.extend_from_slice(s.as_bytes());
  out.push(0);
}

fn push_msg(out: &mut Vec<u8>, tag: u8, f: impl FnOnce(&mut Vec<u8>)) -> Res<()> {
  out.push(tag);
  let pos = out.len();
  out.extend_from_slice(&0_i32.to_be_bytes());
  f(out);
  let tot = i32::try_from(out.len() - pos).map_err(err_s)?;
  out[pos..pos + 4].copy_from_slice(&tot.to_be_bytes());
  Ok(())
}

fn push_parse(out: &mut Vec<u8>, stmt: &str, sql: &str, oid: u32, cnt: usize) -> Res<()> {
  let c16: i16 = cnt.try_into().map_err(|_| format!("param {cnt} > i16"))?;
  push_msg(out, b'P', |b| {
    cstr(b, stmt);
    cstr(b, sql);
    b.extend_from_slice(&c16.to_be_bytes());
    for _ in 0..cnt {
      b.extend_from_slice(&oid.to_be_bytes());
    }
  })
}

fn push_bind(out: &mut Vec<u8>, stmt: &str, keys: &[i64], arr: bool) -> Res<()> {
  let n = keys.len();
  let n16 = i16::try_from(n).map_err(|_| "p>i16")?;
  let p_cnt = if arr { 1 } else { n16 };
  let dim: i32 = n.try_into().map_err(|_| "arr>i32")?;
  let alen: i32 = (20 + n * 12).try_into().map_err(|_| "arr>i32")?;
  push_msg(out, b'B', |b| {
    b.push(0);
    cstr(b, stmt);
    b.extend_from_slice(&[0, 1, 0, 1]);
    b.extend_from_slice(&p_cnt.to_be_bytes());
    if arr {
      for v in [alen, 1, 0, INT8_OID as i32, dim, 1] {
        b.extend_from_slice(&v.to_be_bytes());
      }
    }
    for &k in keys {
      b.extend_from_slice(&8_i32.to_be_bytes());
      b.extend_from_slice(&k.to_be_bytes());
    }
    b.extend_from_slice(&0_i16.to_be_bytes());
  })
}

fn build_sql(mode: Mode, in_size: usize) -> String {
  if mode == Mode::AnyArr {
    return format!("SELECT v FROM {TABLE} WHERE id = ANY($1)");
  }
  let (proj, col) = match mode {
    Mode::Covering => ("v", "u"),
    Mode::HeapFetch => ("pad", "u"),
    _ => ("v", "id"),
  };
  let mut sql = format!("SELECT {proj} FROM {TABLE} WHERE {col}");
  if in_size == 1 {
    sql.push_str(" = $1");
    return sql;
  }
  sql.push_str(" IN (");
  for i in 1..=in_size {
    let _ = write!(sql, "{}${}", if i > 1 { ", " } else { "" }, i);
  }
  sql.push(')');
  sql
}

fn next_rng(s: &mut u64) -> u64 {
  let mut v = if *s == 0 { RNG_SEED } else { *s };
  v ^= v << 13;
  v ^= v >> 7;
  v ^= v << 17;
  *s = v;
  v
}

fn seed_rows(c: &mut PgClient, rows: usize) -> Res<()> {
  for q in [
    format!("DROP TABLE IF EXISTS {TABLE}"),
    format!(
      "CREATE TABLE {TABLE} (id int8 PRIMARY KEY, u int8 NOT NULL, v int8 NOT NULL, pad text NOT NULL)"
    ),
    format!("CREATE UNIQUE INDEX {COVER_IDX} ON {TABLE} (u) INCLUDE (v)"),
  ] {
    c.execute(&q).map_err(err_s)?;
  }
  let pad = "x".repeat(240);
  let mut sql = String::with_capacity(128 * 288);
  for start in (0..rows).step_by(128) {
    sql.clear();
    let _ = write!(sql, "INSERT INTO {TABLE} (id, u, v, pad) VALUES ");
    for id in start..(start + 128).min(rows) {
      let i = i64::try_from(id).map_err(err_s)?;
      let sep = if id > start { ", " } else { "" };
      let _ = write!(
        sql,
        "{sep}({i},{},{},'{pad}{i}')",
        i * 2 + 1,
        i.wrapping_mul(17)
      );
    }
    c.execute(&sql).map_err(err_s)?;
  }
  Ok(())
}

fn encode_batch(
  tx: &mut Vec<u8>,
  rows: usize,
  spec: Spec,
  batch: usize,
  st: (&mut Vec<i64>, &mut u64),
) -> Res<[usize; 4]> {
  let (keys, rng) = st;
  let stmt = format!("pmt_{}_{}", spec.0.name(), spec.3);
  tx.clear();
  let (mut exp_p, mut exp_r) = (0_usize, 0_usize);
  let uniq = matches!(spec.0, Mode::Covering | Mode::HeapFetch);
  for _ in 0..batch {
    let arity = if spec.0 == Mode::MixedIn && spec.3 > 1 {
      usize::try_from(next_rng(rng) % spec.3 as u64).unwrap_or(0) + 1
    } else {
      spec.3
    };
    keys.resize(arity, 0);
    let start = usize::try_from(next_rng(rng) % rows as u64).map_err(err_s)?;
    for (off, slot) in keys.iter_mut().enumerate() {
      let id = i64::try_from((start + off) % rows).map_err(err_s)?;
      *slot = if uniq { id * 2 + 1 } else { id };
    }
    exp_r += arity.min(rows);
    if spec.0 == Mode::MixedIn {
      exp_p += 1;
      push_parse(tx, "", &build_sql(Mode::Pk, arity), INT8_OID, arity)?;
      push_bind(tx, "", keys, false)?;
    } else {
      push_bind(tx, &stmt, keys, spec.0 == Mode::AnyArr)?;
    }
    push_msg(tx, b'E', |b| b.extend_from_slice(&[0; 5]))?;
  }
  push_msg(tx, b'S', |_| {})?;
  Ok([exp_p, batch, batch, exp_r])
}

async fn run_worker(addr: SocketAddr, cfg: Rc<Cfg>, spec: Spec, wid: usize) -> Res<WorkerOut> {
  let mut conn = AsyncPg::open(addr, &cfg.pg, spec).await?;
  let mut keys = vec![0_i64; spec.3];
  let mut rng = RNG_SEED ^ ((wid as u64 + 1).wrapping_mul(RNG_SEED));
  let mut errs = Errs::default();
  let warm = usize::from(cfg.warmup > 0) * share(cfg.warmup, spec.1, wid).max(1);
  let mine = share(cfg.ops, spec.1, wid);
  let mut hist = Hist::new().map_err(err_s)?;
  let (mut ops, mut batches, mut rows) = (0_usize, 0_usize, 0_u64);
  let (mut start, mut end) = (Instant::now(), Instant::now());
  for is_warm in [true, false] {
    if !is_warm {
      start = Instant::now();
    }
    let mut rem = if is_warm { warm } else { mine };
    while rem > 0 {
      let b = rem.min(spec.2);
      let exp = encode_batch(&mut conn.tx, cfg.rows, spec, b, (&mut keys, &mut rng))?;
      let (prev_tot, prev_bad, prev_io) = (errs.tot, errs.bad, errs.io);
      let t0 = Instant::now();
      match conn.exec_batch(exp, &mut errs).await {
        Ok(got) => {
          if errs.tot == prev_tot && !is_warm {
            hist.record_duration(t0.elapsed()).map_err(err_s)?;
            ops += b;
            batches += 1;
            rows += got;
          }
        }
        Err((bad, m)) => errs.wire(bad, m),
      }
      if is_warm && errs.tot > 0 {
        let _ = conn.stream.close().await;
        return Err(errs.last.unwrap_or_else(|| String::from("warmup failed")));
      }
      rem -= b;
      if rem > 0 && (errs.bad > prev_bad || errs.io > prev_io) {
        let _ = conn.stream.close().await;
        conn = AsyncPg::open(addr, &cfg.pg, spec).await?;
      }
    }
    if !is_warm {
      end = Instant::now();
    }
  }
  conn.tx.clear();
  conn.tx.extend_from_slice(&[b'X', 0, 0, 0, 4]);
  let _ = conn.flush().await;
  let _ = conn.stream.close().await;
  Ok((ops, batches, rows, start, end, hist, errs))
}

fn run_case(addr: SocketAddr, cfg: &Cfg, spec: Spec) -> Res<CaseOut> {
  let avail = available_parallelism().map(usize::from).unwrap_or(1);
  let cores = spec.1.min(avail).max(1);
  let core_res = run_each_unpinned_with(
    cores,
    |_, _, b| b,
    |ctx| {
      let cfg_c = cfg.clone();
      async move {
        let cfg_rc = Rc::new(cfg_c);
        let mut h_li = Vec::new();
        for wid in (ctx.core_idx..spec.1).step_by(cores) {
          if share(cfg_rc.ops, spec.1, wid) > 0 {
            h_li.push(spawn_local(run_worker(addr, Rc::clone(&cfg_rc), spec, wid)));
          }
        }
        let mut out = Vec::with_capacity(h_li.len());
        for h in h_li {
          out.push(h.await.map_err(|e| format!("join: {e}"))??);
        }
        Ok::<Vec<WorkerOut>, String>(out)
      }
    },
  )
  .map_err(|e| format!("runtime: {e}"))?;

  let (mut hist, mut errs) = (Hist::new().map_err(err_s)?, Errs::default());
  let (mut ops, mut batches, mut rows) = (0_usize, 0_usize, 0_u64);
  let (mut min_s, mut max_e): (Option<Instant>, Option<Instant>) = (None, None);
  for res in core_res {
    for (w_ops, w_batches, w_rows, ws, we, wh, w_errs) in res? {
      ops += w_ops;
      batches += w_batches;
      rows += w_rows;
      errs.tot += w_errs.tot;
      errs.bad += w_errs.bad;
      errs.srv += w_errs.srv;
      errs.row += w_errs.row;
      errs.io += w_errs.io;
      if errs.last.is_none() {
        errs.last = w_errs.last;
      }
      hist.merge(&wh).map_err(err_s)?;
      min_s = Some(min_s.map_or(ws, |c| c.min(ws)));
      max_e = Some(max_e.map_or(we, |c| c.max(we)));
    }
  }
  let start = min_s.unwrap_or_else(Instant::now);
  let end = max_e.unwrap_or_else(Instant::now);
  Ok(CaseOut(spec, ops, batches, rows, start, end, hist, errs))
}

fn render_json(cfg: &Cfg, report_li: &[CaseOut]) -> Res<String> {
  let mut root = Object::new();
  let ep = format!("{}:{}", cfg.pg.host, cfg.pg.port);
  root.insert("benchmark", "point_in_mt");
  root.insert("endpoint", ep.as_str());
  root.insert("db", cfg.pg.db.as_str());
  root.insert("rows", cfg.rows as u64);
  root.insert("ops", cfg.ops as u64);
  root.insert("warmup", cfg.warmup as u64);
  let mut items = Array::new();
  for r in report_li {
    let (mut o, l) = (Object::new(), r.6.summary());
    let el = r.5.saturating_duration_since(r.4).as_secs_f64();
    let rpo = div_f(r.3 as f64, r.1 as f64);
    o.insert("mode", r.0.0.name());
    o.insert("concurrency", r.0.1 as u64);
    o.insert("pipeline", r.0.2 as u64);
    o.insert("in_size", r.0.3 as u64);
    o.insert("ops", r.1 as u64);
    o.insert("batches", r.2 as u64);
    o.insert("total_rows", r.3);
    o.insert("rows_per_op", float_value(rpo));
    o.insert("elapsed_s", float_value(el));
    o.insert("qps", float_value(div_f(r.1 as f64, el)));
    o.insert("mean_us", float_value(l.mean_us));
    o.insert("p50_us", float_value(l.p50_us));
    o.insert("p95_us", float_value(l.p95_us));
    o.insert("p99_us", float_value(l.p99_us));
    o.insert("p999_us", float_value(r.6.p999_us()));
    o.insert("max_us", float_value(l.max_us));
    o.insert("err_cnt", r.7.tot);
    o.insert("bad_packet_cnt", r.7.bad);
    o.insert("server_err_cnt", r.7.srv);
    o.insert("row_mismatch_cnt", r.7.row);
    o.insert("io_err_cnt", r.7.io);
    if let Some(msg) = r.7.last.as_deref() {
      o.insert("last_err", msg);
    }
    items.push(o.into_value());
  }
  root.insert("results", items.into_value());
  to_string_pretty(&root.into_value()).map_err(|e| format!("json: {e}"))
}

fn parse_cli() -> Res<Option<Cfg>> {
  let mut args = env::args().skip(1);
  let (mut ep, mut db, mut user, mut json) = (String::new(), None, None, None);
  let (mut conc, mut pipe) = (vec![1, 8, 32], vec![1, 16]);
  let (mut ops, mut warmup, mut rows) = (1_000_usize, 100_usize, 10_000_usize);
  let (mut in_li, mut modes) = (vec![1, 4, 16, 64, 256, 1024, 1025], vec![Mode::Pk]);
  while let Some(arg) = args.next() {
    let mut val = || args.next().ok_or_else(|| format!("missing {arg}"));
    let num = |s: String| s.trim().parse().map_err(|e| format!("{arg}: {e}"));
    match arg.as_str() {
      "-h" | "--help" => return Ok(None),
      "--endpoint" => ep = val()?,
      "--db" => db = Some(val()?),
      "--user" => user = Some(val()?),
      "--concurrency" => conc = parse_csv(&val()?, &arg, 1024)?,
      "--pipeline" => pipe = parse_csv(&val()?, &arg, 4096)?,
      "--ops" => ops = num(val()?)?,
      "--warmup" => warmup = num(val()?)?,
      "--rows" => rows = num(val()?)?,
      "--in-sizes" => in_li = parse_csv(&val()?, &arg, 32_767)?,
      "--mode" => modes = parse_modes(&val()?)?,
      "--json" => json = Some(val()?),
      _ => return Err(format!("unknown argument: {arg}")),
    }
  }
  if rows == 0 || ops == 0 {
    return Err(String::from("--rows and --ops must be positive"));
  }
  let pg = resolve_endpoint(&ep, user, db)?;
  Ok(Some(Cfg {
    pg,
    conc,
    pipe,
    ops,
    warmup,
    rows,
    in_li,
    modes,
    json,
  }))
}

fn resolve_endpoint(raw: &str, user_o: Option<String>, db_o: Option<String>) -> Res<ClientCfg> {
  let env_or = |k: &str, d: &str| env::var(k).unwrap_or_else(|_| d.into());
  let s = raw.trim();
  let s = s
    .strip_prefix("postgres://")
    .or_else(|| s.strip_prefix("postgresql://"))
    .unwrap_or(s);
  let (hp_part, db_p) = s.split_once('/').unwrap_or((s, ""));
  let db_u = (!db_p.trim().is_empty()).then(|| db_p.trim().into());
  let db = db_o
    .or(db_u)
    .unwrap_or_else(|| env_or("ANYDB_BENCH_DB", DEFAULT_ANYDB_DB));
  let user = user_o.unwrap_or_else(|| env_or("ANYDB_BENCH_USER", DEFAULT_ANYDB_USER));
  let pw_e = env::var("ANYDB_BENCH_PASSWORD").or_else(|_| env::var("ANYDB_PASSWORD"));
  let password = pw_e.unwrap_or_else(|_| DEFAULT_ANYDB_PASSWORD.into());
  let hp = hp_part.rsplit_once('@').map_or(hp_part, |(_, r)| r);
  let (h, p) = match hp.strip_prefix('[') {
    Some(r) => r
      .split_once(']')
      .map(|(a, b)| (a, b.strip_prefix(':')))
      .ok_or("invalid IPv6")?,
    None => hp
      .rsplit_once(':')
      .map_or((hp, None), |(a, b)| (a, Some(b))),
  };
  let host = if h.is_empty() { DEFAULT_HOST } else { h }.to_owned();
  let port = match p {
    Some(v) => v.parse().map_err(|_| String::from("bad port"))?,
    None => Target::AnyDb.port(),
  };
  if host.is_empty() || user.is_empty() || db.is_empty() {
    return Err(String::from("empty host/user/db"));
  }
  Ok(ClientCfg {
    target: Target::AnyDb,
    host,
    port,
    db,
    user,
    password,
    timeout_s: 30,
  })
}

fn parse_csv(text: &str, flag: &str, max_val: usize) -> Res<Vec<usize>> {
  let out: Vec<usize> = text
    .split(',')
    .map(|p| p.trim().parse().map_err(|e| format!("{flag}: {e}")))
    .collect::<Result<_, _>>()?;
  if out.is_empty() || out.iter().any(|&v| v == 0 || v > max_val) {
    return Err(format!("{flag}: 1..={max_val}"));
  }
  Ok(out)
}

fn parse_modes(s: &str) -> Res<Vec<Mode>> {
  use Mode::*;
  let mut out = Vec::new();
  for p in s.split(',') {
    match p.trim() {
      "all" => out.extend([Pk, AnyArr, MixedIn, Covering, HeapFetch]),
      "pk" => out.push(Pk),
      "any_arr" => out.push(AnyArr),
      "mixed_in" => out.push(MixedIn),
      "covering" => out.push(Covering),
      "heap_fetch" => out.push(HeapFetch),
      other => return Err(format!("unknown mode {other:?}")),
    }
  }
  (!out.is_empty())
    .then_some(out)
    .ok_or_else(|| String::from("empty --mode"))
}

fn real_main() -> Res<()> {
  let Some(cfg) = parse_cli()? else {
    io::stdout().write_all(USAGE.as_bytes()).map_err(err_s)?;
    return Ok(());
  };
  let mut it = (cfg.pg.host.as_str(), cfg.pg.port)
    .to_socket_addrs()
    .map_err(err_s)?;
  let addr = it.next().ok_or("no address")?;
  let mut c = PgClient::connect(&cfg.pg).map_err(err_s)?;
  let seed_r = seed_rows(&mut c, cfg.rows);
  c.close();
  seed_r?;
  let mut report_li = Vec::new();
  for &mode in &cfg.modes {
    for &conc in &cfg.conc {
      for &pipe in &cfg.pipe {
        for &in_size in &cfg.in_li {
          report_li.push(run_case(addr, &cfg, Spec(mode, conc, pipe, in_size))?);
        }
      }
    }
  }
  let json = render_json(&cfg, &report_li)?;
  if let Some(p) = cfg.json.as_deref() {
    proc_util::write_file(p, json.as_bytes())?;
    proc_util::progress(Some("point_in_mt"), &format!("wrote {p}"));
  } else {
    let mut out = BufWriter::new(io::stdout().lock());
    let _ = writeln!(out, "{json}");
    out.flush().map_err(err_s)?;
  }
  let errs: u64 = report_li.iter().map(|r| r.7.tot).sum();
  if errs > 0 {
    Err(format!("completed with {errs} errors"))
  } else {
    Ok(())
  }
}

fn main() -> ExitCode {
  match real_main() {
    Ok(()) => ExitCode::SUCCESS,
    Err(msg) => {
      let _ = writeln!(BufWriter::new(io::stderr().lock()), "point_in_mt: {msg}");
      ExitCode::FAILURE
    }
  }
}
