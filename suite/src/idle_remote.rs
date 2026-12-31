//! Multi-host remote PG v3 idle-connection benchmark driver for P06.

use core::str::from_utf8;
#[cfg(target_os = "linux")]
use std::fs;
use std::{
  env,
  io::ErrorKind,
  net::{SocketAddr, ToSocketAddrs},
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_pg_proto::{
  BeMessage, ClientExchange, FeMessage, MAX_FRAME_LEN, PROTOCOL_VERSION_3, PasswordMessage,
  SCRAM_SHA_256, SaslInitialResponse, SaslResponse, md5_password,
};
use hio::{
  ErrorKind as HioErrorKind, RuntimeBuilder,
  buf::{ReadRentExt, WriteRentExt},
  current_net_core, spawn_local,
  tcp::TcpStream,
  time::{sleep, timeout},
  yield_now,
};

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
  idle_pool::{DEFAULT_CONNECT_BATCH, DEFAULT_EPHEMERAL_PORT_SPAN, rss_byte},
  proc_util::progress,
  tpcc::config::{DEFAULT_ANYDB_DB, DEFAULT_ANYDB_PASSWORD, DEFAULT_ANYDB_USER},
};

#[cfg(target_os = "linux")]
const PROC_LIMITS_PATH: &str = "/proc/self/limits";
#[cfg(target_os = "linux")]
const EPHEMERAL_PORT_PATH: &str = "/proc/sys/net/ipv4/ip_local_port_range";
#[cfg(target_os = "linux")]
const SELF_STAT_PATH: &str = "/proc/self/stat";
#[cfg(target_os = "linux")]
const STAT_UTIME_IDX: usize = 11;
#[cfg(target_os = "linux")]
const STAT_STIME_IDX: usize = 12;
const SUSTAIN_POLL_STEP: Duration = Duration::from_secs(5);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const WAKE_TIMEOUT: Duration = Duration::from_secs(10);
const CPU_TICKS_PER_SEC: f64 = 100.0;
const MIN_CPU_WINDOW_S: f64 = 0.05;
/// Client CPU utilisation at which the generating side is saturated.
pub const SATURATION_CPU_UTIL: f64 = 0.90;

/// Configuration for remote multi-host PG v3 idle benchmarks.
#[derive(Debug, Clone)]
pub struct RemoteIdleCfg {
  /// Target parked connection count for this generator host.
  pub conn_cnt: usize,
  /// Remote PG listener endpoints (`host:port`).
  pub target_li: Vec<SocketAddr>,
  /// Batch size between async yields.
  pub batch_size: usize,
  /// Ephemeral port span per target 4-tuple.
  pub ephemeral_port_span: usize,
  /// Duration to hold all established connections idle.
  pub sustain: Duration,
  /// Number of connect -> sustain -> wake -> close rounds.
  pub rounds: u32,
  /// PG login user.
  pub user: String,
  /// PG login password.
  pub password: String,
  /// PG database name.
  pub db: String,
}

impl RemoteIdleCfg {
  /// Builds a remote idle configuration from CLI overrides and `ANYDB_BENCH_*` environment.
  pub fn from_env(
    conn_cnt: usize,
    raw_target_li: &[String],
    sustain_secs: u64,
    rounds: u32,
  ) -> Result<Self> {
    if conn_cnt == 0 {
      return Err(Error::Idle(String::from(
        "remote idle pool needs >= 1 conn",
      )));
    }
    if rounds == 0 {
      return Err(Error::Idle(String::from("remote idle rounds must be >= 1")));
    }
    let target_li = parse_target_li(raw_target_li)?;
    let batch_size = parse_positive_env("ANYDB_BENCH_IDLE_BATCH", DEFAULT_CONNECT_BATCH)?;
    let user = env::var("ANYDB_BENCH_USER").unwrap_or_else(|_| String::from(DEFAULT_ANYDB_USER));
    let password = env::var("ANYDB_BENCH_PASSWORD")
      .or_else(|_| env::var("ANYDB_PASSWORD"))
      .unwrap_or_else(|_| String::from(DEFAULT_ANYDB_PASSWORD));
    let db = env::var("ANYDB_BENCH_DB").unwrap_or_else(|_| String::from(DEFAULT_ANYDB_DB));
    Ok(Self {
      conn_cnt,
      target_li,
      batch_size,
      ephemeral_port_span: ephemeral_port_span(),
      sustain: Duration::from_secs(sustain_secs),
      rounds,
      user,
      password,
      db,
    })
  }
}

/// Metrics collected for one remote idle round.
#[derive(Debug, Clone)]
pub struct RemoteRoundOut {
  /// One-based round index.
  pub round: u32,
  /// Connections that completed PG startup and authentication.
  pub established_cnt: usize,
  /// Connections that failed to connect or authenticate before timeout.
  pub connect_err_cnt: usize,
  /// Connections lost before or during wake verification.
  pub dropped_cnt: usize,
  /// Connections that answered `SELECT 1` with `ReadyForQuery`.
  pub wake_ok_cnt: usize,
  /// Connections that returned a protocol/SQL error on wake.
  pub wake_err_cnt: usize,
  /// Connection + startup handshake latency summary.
  pub connect: LatSummary,
  /// Wake `SELECT 1` round-trip latency summary.
  pub wake: LatSummary,
  /// Peak client RSS sampled during hold/wake.
  pub rss_peak_byte: Option<usize>,
  /// Client RSS after closing all connections.
  pub rss_after_byte: Option<usize>,
  /// Peak client RSS per established connection in bytes.
  pub rss_peak_byte_per_conn: Option<f64>,
  /// Client RSS after closing per established connection in bytes.
  pub rss_after_byte_per_conn: Option<f64>,
  /// Connections whose connect or wake exceeded its timeout.
  pub timeout_cnt: usize,
  /// Generating-side CPU utilisation over the round.
  pub cpu_util: f64,
  /// Whether the generating side saturated before the peer did.
  pub generator_saturated: bool,
  /// Total round wall duration.
  pub elapsed: Duration,
}

/// Aggregated output across all remote idle rounds.
#[derive(Debug, Clone)]
pub struct RemoteIdleOut {
  /// Per-round results.
  pub round_li: Vec<RemoteRoundOut>,
  /// Configured sustain hold duration.
  pub sustain: Duration,
}

fn parse_positive_env(name: &str, default: usize) -> Result<usize> {
  let Ok(raw) = env::var(name) else {
    return Ok(default);
  };
  let text = raw.trim();
  if text.is_empty() {
    return Ok(default);
  }
  text
    .parse::<usize>()
    .ok()
    .filter(|&value| value > 0)
    .ok_or_else(|| Error::Idle(format!("invalid {name}={text:?}")))
}

fn ephemeral_port_span() -> usize {
  #[cfg(target_os = "linux")]
  if let Ok(raw) = fs::read_to_string(EPHEMERAL_PORT_PATH) {
    let lo = raw
      .split_whitespace()
      .next()
      .and_then(|v| v.parse::<u32>().ok());
    let hi = raw
      .split_whitespace()
      .nth(1)
      .and_then(|v| v.parse::<u32>().ok());
    if let (Some(lo), Some(hi)) = (lo, hi)
      && hi >= lo
    {
      return (hi - lo + 1) as usize;
    }
  }
  DEFAULT_EPHEMERAL_PORT_SPAN
}

#[cfg(target_os = "linux")]
fn cpu_tick() -> Option<u64> {
  let raw = fs::read_to_string(SELF_STAT_PATH).ok()?;
  let (_, tail) = raw.rsplit_once(')')?;
  let field_li: Vec<&str> = tail.split_whitespace().collect();
  let utime = field_li.get(STAT_UTIME_IDX)?.parse::<u64>().ok()?;
  let stime = field_li.get(STAT_STIME_IDX)?.parse::<u64>().ok()?;
  Some(utime.saturating_add(stime))
}

#[cfg(not(target_os = "linux"))]
fn cpu_tick() -> Option<u64> {
  None
}

fn cpu_util_from_tick(begin: Option<u64>, end: Option<u64>, elapsed: Duration) -> f64 {
  let elapsed_s = elapsed.as_secs_f64();
  if elapsed_s < MIN_CPU_WINDOW_S {
    return 0.0;
  }
  let Some((begin, end)) = begin.zip(end) else {
    return 0.0;
  };
  let delta = end.saturating_sub(begin);
  (delta as f64 / CPU_TICKS_PER_SEC) / elapsed_s
}

fn rss_per_conn(sample: Option<usize>, established_cnt: usize) -> Option<f64> {
  if established_cnt == 0 {
    return None;
  }
  sample.map(|byte| byte as f64 / established_cnt as f64)
}

/// Parses comma-separated `host:port` endpoints into deduplicated socket addresses.
pub fn parse_target_li(raw_li: &[String]) -> Result<Vec<SocketAddr>> {
  let mut out = Vec::new();
  for entry in raw_li {
    for part in entry.split(',') {
      let text = part.trim();
      if text.is_empty() {
        continue;
      }
      let resolved = text
        .to_socket_addrs()
        .map_err(|err| Error::Idle(format!("bad idle target {text:?}: {err}")))?;
      let mut any = false;
      for addr in resolved {
        any = true;
        if !out.contains(&addr) {
          out.push(addr);
        }
      }
      if !any {
        return Err(Error::Idle(format!("idle target {text:?} resolved empty")));
      }
    }
  }
  if out.is_empty() {
    return Err(Error::Idle(String::from(
      "remote idle pool requires at least one --idle-target host:port",
    )));
  }
  Ok(out)
}

fn preflight_remote_sockets(conn_cnt: usize) -> Result<()> {
  #[cfg(target_os = "linux")]
  {
    let needed = conn_cnt.saturating_add(64);
    let Ok(raw) = fs::read_to_string(PROC_LIMITS_PATH) else {
      return Ok(());
    };
    let soft_str = raw.lines().find_map(|line| {
      let rest = line.strip_prefix("Max open files")?;
      rest.split_whitespace().next()
    });
    let Some(soft_str) = soft_str else {
      return Ok(());
    };
    if soft_str == "unlimited" {
      return Ok(());
    }
    if let Ok(soft) = soft_str.parse::<usize>()
      && soft < needed
    {
      return Err(Error::Idle(format!(
        "RLIMIT_NOFILE {soft} < {needed} FDs for {conn_cnt} remote conns"
      )));
    }
    Ok(())
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = conn_cnt;
    Ok(())
  }
}

/// Validates FD limits and 4-tuple ephemeral port capacity before opening remote sockets.
pub fn preflight_remote_pool(cfg: &RemoteIdleCfg) -> Result<()> {
  if cfg.conn_cnt == 0
    || cfg.target_li.is_empty()
    || cfg.batch_size == 0
    || cfg.rounds == 0
    || cfg.ephemeral_port_span == 0
  {
    return Err(Error::Idle(String::from("invalid remote idle pool config")));
  }
  preflight_remote_sockets(cfg.conn_cnt)?;
  let mut unique_targets = cfg.target_li.clone();
  unique_targets.sort_unstable();
  unique_targets.dedup();
  let capacity = unique_targets.len().saturating_mul(cfg.ephemeral_port_span);
  if capacity < cfg.conn_cnt {
    return Err(Error::Idle(format!(
      "insufficient remote 4-tuple capacity: {} targets * {} ephemeral ports < {} conns; pass more --idle-target endpoints",
      unique_targets.len(),
      cfg.ephemeral_port_span,
      cfg.conn_cnt
    )));
  }
  Ok(())
}

async fn send_raw(stream: &mut TcpStream, raw: Vec<u8>) -> Result<()> {
  let (res, _buf) = stream.write_all(raw).await;
  res.map_err(Error::Io)
}

async fn send_fe(stream: &mut TcpStream, msg: &FeMessage<'_>) -> Result<()> {
  let mut raw = Vec::new();
  msg
    .encode(&mut raw)
    .map_err(|err| Error::Wire(err.to_string()))?;
  send_raw(stream, raw).await
}

async fn read_frame(stream: &mut TcpStream) -> Result<Vec<u8>> {
  let (res, head) = stream.read_exact(vec![0_u8; 5]).await;
  res?;
  let len = i32::from_be_bytes([head[1], head[2], head[3], head[4]]);
  if len < 4 {
    return Err(Error::Wire(format!("invalid PG frame length {len}")));
  }
  let body_len = usize::try_from(len - 4).map_err(|err| Error::Wire(err.to_string()))?;
  if body_len > MAX_FRAME_LEN {
    return Err(Error::Wire(format!(
      "PG frame of {body_len} bytes exceeds limit"
    )));
  }
  let (res, body) = stream.read_exact(vec![0_u8; body_len]).await;
  res?;
  let mut raw = Vec::with_capacity(5 + body_len);
  raw.extend_from_slice(&head);
  raw.extend_from_slice(&body);
  Ok(raw)
}

fn encode_startup(user: &str, db: &str) -> Result<Vec<u8>> {
  let mut body = Vec::with_capacity(96);
  body.extend_from_slice(&PROTOCOL_VERSION_3.to_be_bytes());
  for (key, value) in [
    ("user", user),
    ("database", db),
    ("application_name", "anydb_bench_idle"),
    ("client_encoding", "UTF8"),
  ] {
    body.extend_from_slice(key.as_bytes());
    body.push(0);
    body.extend_from_slice(value.as_bytes());
    body.push(0);
  }
  body.push(0);
  let len = i32::try_from(body.len() + 4)
    .map_err(|err| Error::Wire(format!("startup packet too large: {err}")))?;
  let mut raw = Vec::with_capacity(body.len() + 4);
  raw.extend_from_slice(&len.to_be_bytes());
  raw.extend_from_slice(&body);
  Ok(raw)
}

async fn connect_and_auth(addr: SocketAddr, cfg: &RemoteIdleCfg) -> Result<TcpStream> {
  let core = current_net_core();
  let mut stream = TcpStream::connect(core, addr).await?;
  stream.set_nodelay(true)?;
  send_raw(&mut stream, encode_startup(&cfg.user, &cfg.db)?).await?;

  let mut exchange: Option<ClientExchange> = None;
  let mut authenticated = false;
  loop {
    let raw = read_frame(&mut stream).await?;
    match BeMessage::parse_frame(&raw).map_err(|err| Error::Wire(err.to_string()))? {
      BeMessage::AuthenticationOk => authenticated = true,
      BeMessage::AuthenticationCleartextPassword => {
        send_fe(
          &mut stream,
          &FeMessage::PasswordMessage(PasswordMessage {
            password: cfg.password.as_bytes(),
          }),
        )
        .await?;
      }
      BeMessage::AuthenticationMd5Password { salt } => {
        let hashed = md5_password(cfg.password.as_bytes(), &cfg.user, salt);
        send_fe(
          &mut stream,
          &FeMessage::PasswordMessage(PasswordMessage {
            password: hashed.as_bytes(),
          }),
        )
        .await?;
      }
      BeMessage::AuthenticationSasl { method_li } => {
        if !method_li.contains(&SCRAM_SHA_256) {
          return Err(Error::Wire(String::from(
            "server offered no SCRAM-SHA-256 mechanism",
          )));
        }
        let client = ClientExchange::new(&cfg.user, &cfg.password)
          .map_err(|err| Error::Wire(format!("SCRAM: {err}")))?;
        let first = client.first();
        send_fe(
          &mut stream,
          &FeMessage::SaslInitialResponse(SaslInitialResponse {
            mechanism: SCRAM_SHA_256,
            data: Some(first.as_bytes()),
          }),
        )
        .await?;
        exchange = Some(client);
      }
      BeMessage::AuthenticationSaslContinue { data } => {
        let server_first = from_utf8(data).map_err(|err| Error::Wire(err.to_string()))?;
        let client = exchange
          .as_mut()
          .ok_or_else(|| Error::Wire(String::from("unexpected SASL continuation")))?;
        let final_msg = client
          .final_message(server_first)
          .map_err(|err| Error::Wire(format!("SCRAM: {err}")))?;
        send_fe(
          &mut stream,
          &FeMessage::SaslResponse(SaslResponse {
            data: final_msg.as_bytes(),
          }),
        )
        .await?;
      }
      BeMessage::AuthenticationSaslFinal { data } => {
        let server_final = from_utf8(data).map_err(|err| Error::Wire(err.to_string()))?;
        let client = exchange
          .as_mut()
          .ok_or_else(|| Error::Wire(String::from("unexpected SASL completion")))?;
        client
          .verify_server_final(server_final)
          .map_err(|err| Error::Wire(format!("SCRAM: {err}")))?;
      }
      BeMessage::ErrorResponse(err) => {
        return Err(Error::Wire(format!(
          "{}: {}",
          err.sqlstate.as_str(),
          err.message
        )));
      }
      BeMessage::ReadyForQuery { .. } => break,
      _ => {}
    }
  }
  if !authenticated {
    return Err(Error::Wire(String::from(
      "PG server finished startup without AuthenticationOk",
    )));
  }
  Ok(stream)
}

fn is_drop_error(err: &Error) -> bool {
  match err {
    Error::Io(io_err) => matches!(
      io_err.kind(),
      HioErrorKind::UnexpectedEof
        | HioErrorKind::BrokenPipe
        | HioErrorKind::ConnectionReset
        | HioErrorKind::ConnectionAborted
        | HioErrorKind::NotConnected
    ),
    Error::Net(net_err) => matches!(
      net_err.kind(),
      ErrorKind::UnexpectedEof
        | ErrorKind::BrokenPipe
        | ErrorKind::ConnectionReset
        | ErrorKind::ConnectionAborted
        | ErrorKind::NotConnected
    ),
    _ => false,
  }
}

async fn wake_query(stream: &mut TcpStream) -> Result<()> {
  send_fe(stream, &FeMessage::Query { query: "SELECT 1" }).await?;
  let mut server_err = None;
  loop {
    let raw = read_frame(stream).await?;
    match BeMessage::parse_frame(&raw).map_err(|err| Error::Wire(err.to_string()))? {
      BeMessage::ErrorResponse(err) => {
        if server_err.is_none() {
          server_err = Some(format!("{}: {}", err.sqlstate.as_str(), err.message));
        }
      }
      BeMessage::ReadyForQuery { .. } => break,
      _ => {}
    }
  }
  if let Some(msg) = server_err {
    return Err(Error::Wire(msg));
  }
  Ok(())
}

fn update_peak(peak: &mut Option<usize>, sample: Option<usize>) {
  if let Some(val) = sample {
    *peak = Some(peak.map_or(val, |prev| prev.max(val)));
  }
}

async fn hold_sustain(sustain: Duration, rss_peak: &mut Option<usize>) {
  if sustain.is_zero() {
    return;
  }
  let deadline = Instant::now() + sustain;
  loop {
    let now = Instant::now();
    if now >= deadline {
      break;
    }
    let step = deadline
      .saturating_duration_since(now)
      .min(SUSTAIN_POLL_STEP);
    sleep(step).await;
    update_peak(rss_peak, rss_byte());
  }
}

enum ConnectOutcome {
  Connected(TcpStream, Duration),
  Err(String),
  Timeout,
}

enum WakeOutcome {
  Ok(Duration),
  Dropped,
  Err,
  Timeout,
}

async fn connect_batch(
  shared_cfg: &Rc<RemoteIdleCfg>,
  start: usize,
  end: usize,
) -> Result<Vec<ConnectOutcome>> {
  let target_cnt = shared_cfg.target_li.len();
  let mut handle_li = Vec::with_capacity(end.saturating_sub(start));
  for index in start..end {
    let addr = shared_cfg.target_li[index % target_cnt];
    let cfg = Rc::clone(shared_cfg);
    handle_li.push(spawn_local(async move {
      let begin = Instant::now();
      match timeout(CONNECT_TIMEOUT, connect_and_auth(addr, &cfg)).await {
        Ok(Ok(stream)) => ConnectOutcome::Connected(stream, begin.elapsed()),
        Ok(Err(err)) => ConnectOutcome::Err(err.to_string()),
        Err(_) => ConnectOutcome::Timeout,
      }
    }));
  }
  let mut out = Vec::with_capacity(handle_li.len());
  for handle in handle_li {
    out.push(
      handle
        .await
        .map_err(|err| Error::Idle(format!("connect task join: {err}")))?,
    );
  }
  Ok(out)
}

async fn wake_and_close(mut stream: TcpStream) -> WakeOutcome {
  let begin = Instant::now();
  let outcome = match timeout(WAKE_TIMEOUT, wake_query(&mut stream)).await {
    Ok(Ok(())) => {
      let elapsed = begin.elapsed();
      let _ = send_fe(&mut stream, &FeMessage::Terminate).await;
      WakeOutcome::Ok(elapsed)
    }
    Ok(Err(err)) => {
      if is_drop_error(&err) {
        WakeOutcome::Dropped
      } else {
        WakeOutcome::Err
      }
    }
    Err(_) => WakeOutcome::Timeout,
  };
  let _ = stream.close().await;
  outcome
}

async fn wake_batch(batch: Vec<TcpStream>) -> Result<Vec<WakeOutcome>> {
  let mut handle_li = Vec::with_capacity(batch.len());
  for stream in batch {
    handle_li.push(spawn_local(wake_and_close(stream)));
  }
  let mut out = Vec::with_capacity(handle_li.len());
  for handle in handle_li {
    out.push(
      handle
        .await
        .map_err(|err| Error::Idle(format!("wake task join: {err}")))?,
    );
  }
  Ok(out)
}

async fn run_remote_round(cfg: &RemoteIdleCfg, round: u32) -> Result<RemoteRoundOut> {
  let round_start = Instant::now();
  let cpu_begin = cpu_tick();
  let batch_size = cfg.batch_size;
  let shared_cfg = Rc::new(cfg.clone());
  let mut connect_h = Hist::new()?;
  let mut wake_h = Hist::new()?;
  let mut stream_li = Vec::with_capacity(cfg.conn_cnt);
  let mut rss_peak_byte = rss_byte();
  let mut connect_err_cnt = 0_usize;
  let mut first_connect_err: Option<String> = None;
  let mut timeout_cnt = 0_usize;

  let mut start = 0_usize;
  while start < cfg.conn_cnt {
    let end = start.saturating_add(batch_size).min(cfg.conn_cnt);
    for outcome in connect_batch(&shared_cfg, start, end).await? {
      match outcome {
        ConnectOutcome::Connected(stream, elapsed) => {
          connect_h.record_duration(elapsed)?;
          stream_li.push(stream);
        }
        ConnectOutcome::Err(msg) => {
          connect_err_cnt += 1;
          if first_connect_err.is_none() {
            first_connect_err = Some(msg);
          }
        }
        ConnectOutcome::Timeout => timeout_cnt += 1,
      }
    }
    start = end;
    yield_now().await;
  }
  let established_cnt = stream_li.len();
  if established_cnt == 0 {
    let detail = first_connect_err.unwrap_or_else(|| String::from("all connects timed out"));
    return Err(Error::Idle(format!(
      "all {} remote connects failed (connect_err={connect_err_cnt}, timeout={timeout_cnt}): {detail}",
      cfg.conn_cnt
    )));
  }
  if connect_err_cnt > 0
    && established_cnt > 0
    && let Some(detail) = first_connect_err.as_deref()
  {
    progress(
      Some("idle-remote"),
      &format!(
        "WARN round {round}: partial connect failure ({established_cnt}/{} established, connect_err={connect_err_cnt}, timeout={timeout_cnt}): {detail}",
        cfg.conn_cnt
      ),
    );
  }
  update_peak(&mut rss_peak_byte, rss_byte());

  hold_sustain(cfg.sustain, &mut rss_peak_byte).await;

  let mut dropped_cnt = 0_usize;
  let mut wake_ok_cnt = 0_usize;
  let mut wake_err_cnt = 0_usize;
  while !stream_li.is_empty() {
    let take_cnt = stream_li.len().min(batch_size);
    let batch = stream_li.split_off(stream_li.len() - take_cnt);
    for outcome in wake_batch(batch).await? {
      match outcome {
        WakeOutcome::Ok(elapsed) => {
          wake_h.record_duration(elapsed)?;
          wake_ok_cnt += 1;
        }
        WakeOutcome::Dropped => dropped_cnt += 1,
        WakeOutcome::Err => wake_err_cnt += 1,
        WakeOutcome::Timeout => timeout_cnt += 1,
      }
    }
    yield_now().await;
  }
  update_peak(&mut rss_peak_byte, rss_byte());
  yield_now().await;
  let rss_after_byte = rss_byte();
  let elapsed = round_start.elapsed();
  let cpu_util = cpu_util_from_tick(cpu_begin, cpu_tick(), elapsed);
  let rss_peak_byte_per_conn = rss_per_conn(rss_peak_byte, established_cnt);
  let rss_after_byte_per_conn = rss_per_conn(rss_after_byte, established_cnt);

  Ok(RemoteRoundOut {
    round,
    established_cnt,
    connect_err_cnt,
    dropped_cnt,
    wake_ok_cnt,
    wake_err_cnt,
    connect: connect_h.summary(),
    wake: wake_h.summary(),
    rss_peak_byte,
    rss_after_byte,
    rss_peak_byte_per_conn,
    rss_after_byte_per_conn,
    timeout_cnt,
    cpu_util,
    generator_saturated: cpu_util >= SATURATION_CPU_UTIL,
    elapsed,
  })
}

/// Runs all configured remote idle rounds against `cfg.target_li`.
pub fn run_remote(cfg: &RemoteIdleCfg) -> Result<RemoteIdleOut> {
  preflight_remote_pool(cfg)?;
  let rt = RuntimeBuilder::new().build()?;
  let mut round_li = Vec::with_capacity(cfg.rounds as usize);
  for round in 1..=cfg.rounds {
    let out = rt.block_on(Box::pin(run_remote_round(cfg, round)))?;
    round_li.push(out);
  }
  Ok(RemoteIdleOut {
    round_li,
    sustain: cfg.sustain,
  })
}
