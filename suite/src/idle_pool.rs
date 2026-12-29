//! Real three-tier idle dehydration pipelines used by the idle dimension.
#[cfg(target_os = "macos")]
use core::mem::MaybeUninit;
use core::{hint::black_box, mem::size_of, result::Result as CoreResult};
#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "macos")]
use std::process;
use std::{
  env,
  net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
  time::{Duration, Instant},
};

#[cfg(feature = "idle-mock")]
use anydb_base::now_ms;
use anydb_net::{IdleConnPool, IdleParkReq, IdleTake, IdleTls};
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetErr};
#[cfg(any(target_os = "linux", feature = "idle-mock"))]
use hio::buf::page_byte;
use hio::{
  PlatDriver, RuntimeBuilder,
  conn::IdleSlot,
  current_net_core,
  idle::{IdleEvent, IdleKey},
  sync::AbortSource,
  tcp::{TcpListener, TcpStream},
  time::sleep,
  try_join, yield_now,
};
#[cfg(feature = "idle-mock")]
use hio::{buf::PageArena, r#trait::DriverCfg};
#[cfg(feature = "idle-mock")]
use hio_mock::MockDriver;
use hio_net::NetCore;
#[cfg(feature = "idle-mock")]
use hio_tcp::{TcpStream as MockTcpStream, idle::IdleTcpSet};

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
};
#[cfg(feature = "idle-mock")]
const OVERLAY_BYTE: usize = 64;
const REAL_OVERLAY_BYTE: usize = 512;
const OVERLAY_SCRATCH_BYTE: usize = 4_096;
pub const DEEP_SAMPLE_CNT: usize = 4_096;
pub const DEFAULT_REAL_POOL_LIMIT: usize = 20_000;
pub const REAL_LADDER_STEPS: [usize; 4] = [
  1,
  DEFAULT_REAL_POOL_LIMIT,
  DEFAULT_REAL_POOL_LIMIT + 1,
  1_000_000,
];
pub const DEFAULT_CONNECT_BATCH: usize = 64;
const DEFAULT_CONNS_PER_LISTENER: usize = 8_192;
pub const DEFAULT_EPHEMERAL_PORT_SPAN: usize = 28_232;
#[cfg(target_os = "linux")]
const LINUX_LOOPBACK_SPREAD_CNT: usize = 250 * 250;
#[cfg(target_os = "linux")]
const RSS_STAT_PATH: &str = "/proc/self/statm";
#[cfg(target_os = "linux")]
const PROC_LIMITS_PATH: &str = "/proc/self/limits";
#[cfg(target_os = "linux")]
const EPHEMERAL_PORT_PATH: &str = "/proc/sys/net/ipv4/ip_local_port_range";

pub struct RealPoolCfg {
  pub conn_cnt: usize,
  pub listener_cnt: usize,
  pub batch_size: usize,
  pub bind_ips: Vec<IpAddr>,
  pub ephemeral_port_span: usize,
}
fn parse_positive_raw(name: &str, default: usize, raw: Option<&str>) -> Result<usize> {
  let Some(text) = raw.map(str::trim).filter(|text| !text.is_empty()) else {
    return Ok(default);
  };
  let parsed = text.parse::<usize>().ok().filter(|&value| value > 0);
  parsed.ok_or_else(|| Error::Idle(format!("invalid {name}={text:?}")))
}
pub fn parse_pool_limit_raw(raw: Option<&str>) -> Result<usize> {
  parse_positive_raw("ANYDB_BENCH_REAL_POOL_LIMIT", DEFAULT_REAL_POOL_LIMIT, raw)
}
pub fn parse_real_pool_limit() -> Result<usize> {
  parse_pool_limit_raw(env::var("ANYDB_BENCH_REAL_POOL_LIMIT").ok().as_deref())
}
fn parse_positive_env(name: &str, default: usize) -> Result<usize> {
  let raw = env::var(name).ok();
  parse_positive_raw(name, default, raw.as_deref())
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
fn loopback_bind_ips(listener_cnt: usize, conn_cnt: usize) -> Result<Vec<IpAddr>> {
  #[cfg(target_os = "linux")]
  if conn_cnt > DEFAULT_REAL_POOL_LIMIT && listener_cnt > 2 + LINUX_LOOPBACK_SPREAD_CNT {
    let msg = format!("insufficient distinct bind IPs: {listener_cnt} listeners");
    return Err(Error::Idle(msg));
  }
  let mut ip_li = Vec::with_capacity(listener_cnt);
  for idx in 0..listener_cnt {
    ip_li.push(loopback_bind_ip(idx, conn_cnt));
  }
  Ok(ip_li)
}
fn parse_bind_ips(raw: &str) -> Result<Vec<IpAddr>> {
  let mut ip_li = Vec::new();
  for part in raw.split(',') {
    let text = part.trim();
    if !text.is_empty() {
      let parsed = text.parse::<IpAddr>();
      ip_li.push(parsed.map_err(|err| Error::Idle(format!("bad IP {text:?}: {err}")))?);
    }
  }
  if ip_li.is_empty() {
    return Err(Error::Idle("ANYDB_BENCH_IDLE_IPS has no IP".into()));
  }
  Ok(ip_li)
}
impl RealPoolCfg {
  pub fn from_env(conn_cnt: usize) -> Result<Self> {
    if conn_cnt == 0 {
      return Err(Error::Idle("real idle pool needs >= 1 conn".into()));
    }
    let batch_size = parse_positive_env("ANYDB_BENCH_IDLE_BATCH", DEFAULT_CONNECT_BATCH)?;
    let min_listener = 2 + 2 * usize::from(conn_cnt > DEFAULT_REAL_POOL_LIMIT);
    let default_listener = conn_cnt.div_ceil(DEFAULT_CONNS_PER_LISTENER);
    let default_listener = default_listener.max(min_listener);
    let listener_cnt = parse_positive_env("ANYDB_BENCH_IDLE_LISTENERS", default_listener)?;
    let bind_ips = match env::var("ANYDB_BENCH_IDLE_IPS").ok() {
      Some(raw) => parse_bind_ips(&raw)?,
      None => loopback_bind_ips(listener_cnt, conn_cnt)?,
    };
    Ok(Self {
      conn_cnt,
      listener_cnt,
      batch_size,
      bind_ips,
      ephemeral_port_span: ephemeral_port_span(),
    })
  }
}
pub fn preflight_port_pool(cfg: &RealPoolCfg) -> Result<()> {
  let invalid = cfg.listener_cnt == 0
    || cfg.batch_size == 0
    || cfg.bind_ips.is_empty()
    || cfg.ephemeral_port_span == 0;
  let n = cfg.listener_cnt;
  let msg = format!("insufficient real port pool: {n} listeners");
  if invalid {
    return Err(Error::Idle(msg));
  }
  let mut ip_li = cfg.bind_ips.clone();
  ip_li.sort_unstable();
  ip_li.dedup();
  let listener_cap = cfg.listener_cnt.saturating_mul(cfg.ephemeral_port_span);
  if listener_cap < cfg.conn_cnt {
    return Err(Error::Idle(msg));
  }
  let ip_cap = ip_li.len().saturating_mul(cfg.ephemeral_port_span);
  if cfg.conn_cnt > cfg.ephemeral_port_span && ip_cap < cfg.conn_cnt {
    let ip_cnt = ip_li.len();
    let msg = format!("insufficient real port pool bind IPs: {ip_cnt}");
    return Err(Error::Idle(msg));
  }
  Ok(())
}
#[cfg(target_os = "macos")]
const RUSAGE_INFO_V4: i32 = 4;
#[cfg(target_os = "macos")]
#[repr(C)]
struct RusageInfoV4 {
  ri_uuid: [u8; 16],
  ri_u64_li: [u64; 35],
}
#[cfg(target_os = "macos")]
unsafe extern "C" {
  fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut RusageInfoV4) -> i32;
}
pub(crate) struct BenchSession {
  overlay: Option<DehydratedOverlay>,
  rehydrated_byte: usize,
}
impl BenchSession {
  fn new(overlay_byte: usize) -> Self {
    let mut payload = Vec::with_capacity(OVERLAY_SCRATCH_BYTE);
    payload.resize(overlay_byte, 0x5a);
    Self {
      overlay: Some(DehydratedOverlay {
        payload: payload.into_boxed_slice(),
      }),
      rehydrated_byte: 0,
    }
  }
}
impl IdleSessionSpi for BenchSession {
  fn idle_timeout_ms(&self) -> u64 {
    0
  }
  fn dehydrate_overlay(&mut self) -> Option<DehydratedOverlay> {
    self.overlay.take()
  }
  fn rehydrate_overlay(&mut self, payload: &[u8]) -> CoreResult<(), NetErr> {
    self.rehydrated_byte = payload.len();
    Ok(())
  }
}
#[cfg(feature = "idle-mock")]
struct DeepOverlay {
  page: PageArena,
  len: usize,
}
#[cfg(feature = "idle-mock")]
impl DeepOverlay {
  fn from_overlay(overlay: &DehydratedOverlay) -> Result<Self> {
    let len = overlay.payload.len();
    let Some(used) = len.checked_add(page_byte()) else {
      return Err(Error::Idle(String::from(
        "idle overlay exceeds address space",
      )));
    };
    let mut page =
      PageArena::try_new(used).map_err(|err| Error::Idle(format!("idle page arena: {err:?}")))?;
    if len > 0 {
      page.as_mut_slice()[..len].copy_from_slice(&overlay.payload);
    }
    let tail = len.next_multiple_of(page_byte());
    page
      .discard_range(tail, page.len().saturating_sub(tail))
      .map_err(|err| Error::Idle(format!("idle page discard: {err:?}")))?;
    Ok(Self { page, len })
  }
  fn into_overlay(self) -> DehydratedOverlay {
    let used = self.len.min(self.page.len());
    DehydratedOverlay {
      payload: self.page.as_slice()[..used].to_vec().into_boxed_slice(),
    }
  }
}
#[cfg(feature = "idle-mock")]
enum OverlayState {
  None,
  Hot(Box<DehydratedOverlay>),
  Deep(Box<DeepOverlay>),
}
#[cfg(feature = "idle-mock")]
struct BenchSlot {
  session: BenchSession,
  overlay: OverlayState,
  deep_at_ms: u64,
}
#[cfg(feature = "idle-mock")]
impl BenchSlot {
  fn new(mut session: BenchSession, deep_at_ms: u64) -> Self {
    let overlay = session
      .dehydrate_overlay()
      .map_or(OverlayState::None, |overlay| {
        OverlayState::Hot(Box::new(overlay))
      });
    Self {
      session,
      overlay,
      deep_at_ms,
    }
  }
  fn deep_sleep_if_due(&mut self, now_ms: u64) -> Result<()> {
    if self.deep_at_ms == 0 || self.deep_at_ms > now_ms {
      return Ok(());
    }
    let OverlayState::Hot(overlay) = &self.overlay else {
      return Ok(());
    };
    self.overlay = OverlayState::Deep(Box::new(DeepOverlay::from_overlay(overlay)?));
    Ok(())
  }
}
#[cfg(feature = "idle-mock")]
impl OverlayState {
  fn into_overlay(self) -> Option<DehydratedOverlay> {
    match self {
      Self::None => None,
      Self::Hot(overlay) => Some(*overlay),
      Self::Deep(deep) => Some(deep.into_overlay()),
    }
  }
}
pub struct PoolOut {
  pub parked_cnt: usize,
  pub page_cnt: usize,
  pub park: LatSummary,
  pub wake: LatSummary,
  pub geo_wake: LatSummary,
  pub uniform_burst: LatSummary,
  pub concentrated_burst: LatSummary,
  pub disconnect_closed_cnt: usize,
  pub disconnect_reclaimed_page_cnt: usize,
  pub reclaimed_page_cnt: usize,
  pub reclaim: Duration,
  pub empty: bool,
  pub rss_base_byte: Option<usize>,
  pub rss_hot_byte: Option<usize>,
  pub rss_deep_byte: Option<usize>,
  pub rss_wake_byte: Option<usize>,
  pub rss_after_byte: Option<usize>,
}
pub(crate) fn slot_byte() -> usize {
  size_of::<IdleSlot<BenchSession>>()
}
pub(crate) fn rss_byte() -> Option<usize> {
  #[cfg(target_os = "linux")]
  {
    let raw = fs::read_to_string(RSS_STAT_PATH).ok()?;
    let resident_page = raw.split_whitespace().nth(1)?.parse::<usize>().ok()?;
    Some(resident_page.saturating_mul(page_byte()))
  }
  #[cfg(target_os = "macos")]
  {
    let pid = i32::try_from(process::id()).ok()?;
    let mut info = MaybeUninit::<RusageInfoV4>::zeroed();
    // SAFETY: `info` is an aligned buffer initialized by `proc_pid_rusage` on 0.
    let rc = unsafe { proc_pid_rusage(pid, RUSAGE_INFO_V4, info.as_mut_ptr()) };
    if rc != 0 {
      return None;
    }
    // SAFETY: `proc_pid_rusage` returned zero, so `info` is initialized.
    let info = unsafe { info.assume_init() };
    usize::try_from(info.ri_u64_li[7]).ok()
  }
  #[cfg(not(any(target_os = "linux", target_os = "macos")))]
  {
    None
  }
}
pub(crate) fn run_real(conn_cnt: usize) -> Result<PoolOut> {
  run_real_mode(conn_cnt, true)
}
pub(crate) fn run_real_no_reclaim(conn_cnt: usize) -> Result<PoolOut> {
  run_real_mode(conn_cnt, false)
}
fn preflight_real_sockets(conn_cnt: usize, listener_cnt: usize) -> Result<()> {
  #[cfg(target_os = "linux")]
  {
    let needed = conn_cnt.saturating_mul(2);
    let needed = needed.saturating_add(listener_cnt).saturating_add(64);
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
      let msg = format!("RLIMIT_NOFILE {soft} < {needed} FDs for {conn_cnt} conns");
      return Err(Error::Idle(msg));
    }
    Ok(())
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = (conn_cnt, listener_cnt);
    Ok(())
  }
}
fn loopback_bind_ip(idx: usize, conn_cnt: usize) -> IpAddr {
  #[cfg(target_os = "linux")]
  if idx >= 2 && conn_cnt > DEFAULT_REAL_POOL_LIMIT {
    let offset = idx - 2;
    let third = ((offset / 250) % 250) as u8;
    let fourth = (offset % 250 + 2) as u8;
    return IpAddr::V4(Ipv4Addr::new(127, 0, third, fourth));
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = conn_cnt;
  }
  if idx % 2 == 0 {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
  } else {
    IpAddr::V6(Ipv6Addr::LOCALHOST)
  }
}
fn run_real_mode(conn_cnt: usize, with_reclaim: bool) -> Result<PoolOut> {
  let rt = RuntimeBuilder::new().build()?;
  rt.block_on(Box::pin(real_body(conn_cnt, with_reclaim)))
}
fn phase_counts(conn_cnt: usize) -> (usize, usize) {
  if conn_cnt >= 8 {
    (conn_cnt / 2, conn_cnt / 4)
  } else {
    (conn_cnt, 0)
  }
}
async fn connect_park_pair(
  core: &NetCore<PlatDriver>,
  listener: &TcpListener,
  addr: SocketAddr,
  id: u64,
  pool: &mut IdleConnPool<BenchSession>,
  abort: &AbortSource,
) -> Result<(TcpStream, IdleKey, Duration)> {
  let (client, (server, _peer)) =
    try_join(TcpStream::connect(core.clone(), addr), listener.accept()).await?;
  let deep_delay_ms = if id <= DEEP_SAMPLE_CNT as u64 { 1 } else { 0 };
  let begin = Instant::now();
  let key = pool
    .park_keyed(
      id,
      IdleParkReq {
        io: server,
        tls: IdleTls::Plain,
        abort: abort.token(),
        session: BenchSession::new(REAL_OVERLAY_BYTE),
        idle_timeout_ms: 0,
        deep_delay_ms,
        tenant_id: None,
        deadline_ms: None,
      },
    )
    .map_err(|err| Error::Idle(format!("idle park: {err:?}")))?;
  Ok((client, key, begin.elapsed()))
}
fn wake_parked_key(
  pool: &mut IdleConnPool<BenchSession>,
  key: IdleKey,
  restored: &mut usize,
) -> Result<Duration> {
  let begin = Instant::now();
  let outcome = pool.resume_event(IdleEvent { key, hup: false });
  let elapsed = begin.elapsed();
  if let Some(err) = outcome.err {
    return Err(Error::Idle(format!("idle resume: {err:?}")));
  }
  match outcome.take {
    Some(IdleTake::Resumed(conn)) => Ok({
      *restored = restored.saturating_add(conn.session.rehydrated_byte);
      elapsed
    }),
    Some(IdleTake::Closed(id)) => Err(Error::Idle(format!("idle closed {id}"))),
    None => Err(Error::Idle(String::from(
      "idle resume produced no connection",
    ))),
  }
}
fn reclaim_pages(pool: &mut IdleConnPool<BenchSession>, with_reclaim: bool) -> (usize, Duration) {
  if !with_reclaim {
    return (0, Duration::ZERO);
  }
  let before = pool.slot_page_cnt();
  let begin = Instant::now();
  let _ = pool.reclaim_idle();
  (before.saturating_sub(pool.slot_page_cnt()), begin.elapsed())
}
pub async fn real_body(conn_cnt: usize, with_reclaim: bool) -> Result<PoolOut> {
  let cfg = RealPoolCfg::from_env(conn_cnt)?;
  preflight_real_sockets(conn_cnt, cfg.listener_cnt)?;
  preflight_port_pool(&cfg)?;
  let core = current_net_core();
  let mut listener_li = Vec::with_capacity(cfg.listener_cnt);
  let mut addr_li = Vec::with_capacity(cfg.listener_cnt);
  for idx in 0..cfg.listener_cnt {
    let bind_ip = cfg.bind_ips[idx % cfg.bind_ips.len()];
    let listener = TcpListener::bind(core.clone(), (bind_ip, 0))
      .map_err(|err| Error::Idle(format!("idle listener bind {bind_ip}: {err:?}")))?;
    let addr = listener.local_addr()?;
    listener_li.push(listener);
    addr_li.push(addr);
  }
  let mut pool = IdleConnPool::<BenchSession>::new(64)
    .map_err(|err| Error::Idle(format!("idle pool: {err:?}")))?;
  let abort = AbortSource::new();
  let mut client_li = Vec::with_capacity(conn_cnt);
  let mut key_li = Vec::with_capacity(conn_cnt);
  let mut park_hist = Hist::new()?;
  let mut wake_h = Hist::new()?;
  let rss_base_byte = rss_byte();
  for index in 0..conn_cnt {
    let slot_idx = index % listener_li.len();
    let (client, key, park) = connect_park_pair(
      &core,
      &listener_li[slot_idx],
      addr_li[slot_idx],
      index as u64 + 1,
      &mut pool,
      &abort,
    )
    .await?;
    client_li.push(client);
    key_li.push(key);
    park_hist.record_duration(park)?;
    if (index + 1).is_multiple_of(cfg.batch_size) {
      yield_now().await;
    }
  }
  let parked_cnt = pool.len();
  let slot_page_cnt = pool.slot_page_cnt();
  let rss_hot_byte = rss_byte();
  sleep(Duration::from_millis(2)).await;
  let sweep = pool.sweep();
  if let Some(err) = sweep.first_err {
    return Err(Error::Idle(format!("idle sweep: {err:?}")));
  }
  if sweep.resumed_len() > 0 {
    return Err(Error::Idle(format!(
      "idle sweep resumed {}",
      sweep.resumed_len()
    )));
  }
  let rss_deep_byte = rss_byte();
  let mut restored = 0_usize;
  let mut geo_h = Hist::new()?;
  let mut uniform_h = Hist::new()?;
  let mut conc_h = Hist::new()?;
  let (geo_cnt, uniform_cnt) = phase_counts(conn_cnt);
  let (geo_keys, rest) = key_li.split_at(geo_cnt);
  let (uniform_keys, conc_keys) = rest.split_at(uniform_cnt);
  let mut pos = 0_usize;
  let mut wave = 1_usize;
  while pos < geo_keys.len() {
    let end = (pos + wave).min(geo_keys.len());
    wake_real_slice(
      &mut pool,
      &geo_keys[pos..end],
      &mut restored,
      &mut wake_h,
      &mut geo_h,
    )?;
    pos = end;
    wave = wave.saturating_mul(2);
    yield_now().await;
  }
  let stride = cfg.listener_cnt.max(1).min(uniform_keys.len().max(1));
  let order_li: Vec<IdleKey> = (0..stride)
    .flat_map(|offset| uniform_keys[offset..].iter().step_by(stride))
    .copied()
    .collect();
  for chunk in order_li.chunks(cfg.batch_size) {
    wake_real_slice(&mut pool, chunk, &mut restored, &mut wake_h, &mut uniform_h)?;
    yield_now().await;
  }
  wake_real_slice(
    &mut pool,
    conc_keys,
    &mut restored,
    &mut wake_h,
    &mut conc_h,
  )?;
  if !conc_keys.is_empty() {
    yield_now().await;
  }
  black_box(restored);
  let rss_wake_byte = rss_byte();
  let empty = pool.is_empty();
  let (reclaimed_page_cnt, reclaim) = reclaim_pages(&mut pool, with_reclaim);
  drop(client_li);
  yield_now().await;
  let rss_after_byte = rss_byte();
  let probe_cnt = conn_cnt.min(16);
  let mut probe_client_li = Vec::with_capacity(probe_cnt);
  let mut probe_key_li = Vec::with_capacity(probe_cnt);
  for probe_idx in 0..probe_cnt {
    let slot_idx = probe_idx % listener_li.len();
    let (client, key, _park) = connect_park_pair(
      &core,
      &listener_li[slot_idx],
      addr_li[slot_idx],
      conn_cnt as u64 + probe_idx as u64 + 1,
      &mut pool,
      &abort,
    )
    .await?;
    probe_client_li.push(client);
    probe_key_li.push(key);
  }
  drop(probe_client_li);
  yield_now().await;
  let mut disconnect_closed_cnt = 0_usize;
  for &key in &probe_key_li {
    let outcome = pool.resume_event(IdleEvent { key, hup: true });
    if let Some(err) = outcome.err {
      return Err(Error::Idle(format!("idle disconnect probe: {err:?}")));
    }
    match outcome.take {
      Some(IdleTake::Closed(_)) => disconnect_closed_cnt += 1,
      _ => return Err(Error::Idle(String::from("disconnect probe not Closed"))),
    }
  }
  if !pool.is_empty() {
    return Err(Error::Idle(String::from(
      "idle disconnect probe left parked slots",
    )));
  }
  let disconnect_reclaimed_page_cnt = reclaim_pages(&mut pool, with_reclaim).0;
  Ok(PoolOut {
    parked_cnt,
    page_cnt: slot_page_cnt,
    park: park_hist.summary(),
    wake: wake_h.summary(),
    geo_wake: geo_h.summary(),
    uniform_burst: uniform_h.summary(),
    concentrated_burst: conc_h.summary(),
    disconnect_closed_cnt,
    disconnect_reclaimed_page_cnt,
    reclaimed_page_cnt,
    reclaim,
    empty,
    rss_base_byte,
    rss_hot_byte,
    rss_deep_byte,
    rss_wake_byte,
    rss_after_byte,
  })
}
fn wake_real_slice(
  pool: &mut IdleConnPool<BenchSession>,
  keys: &[IdleKey],
  restored: &mut usize,
  wake_h: &mut Hist,
  phase_h: &mut Hist,
) -> Result<()> {
  for &key in keys {
    let elapsed = wake_parked_key(pool, key, restored)?;
    wake_h.record_duration(elapsed)?;
    phase_h.record_duration(elapsed)?;
  }
  Ok(())
}
#[cfg(feature = "idle-mock")]
fn mock_unpark_key(
  set: &mut IdleTcpSet<MockDriver, BenchSlot>,
  key: IdleKey,
  restored: &mut usize,
) -> Result<Duration> {
  let begin = Instant::now();
  let (stream, slot) = set.unpark_with(key)?;
  let BenchSlot {
    mut session,
    overlay,
    ..
  } = slot;
  if let Some(overlay) = overlay.into_overlay() {
    session
      .rehydrate_overlay(&overlay.payload)
      .map_err(|err| Error::Idle(format!("idle rehydrate: {err:?}")))?;
  }
  *restored = restored.saturating_add(session.rehydrated_byte);
  let elapsed = begin.elapsed();
  drop(stream);
  Ok(elapsed)
}
#[cfg(feature = "idle-mock")]
pub(crate) fn run_mock(conn_cnt: usize) -> Result<PoolOut> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let core = NetCore::new(driver);
  let mut set = IdleTcpSet::<MockDriver, BenchSlot>::new(core.clone())?;
  let now = now_ms().max(1_000);
  let mut peer_li = Vec::with_capacity(conn_cnt);
  let mut key_li = Vec::with_capacity(conn_cnt);
  let mut park_hist = Hist::new()?;
  let mut wake_h = Hist::new()?;
  let rss_base_byte = rss_byte();
  for index in 0..conn_cnt {
    let (sock, peer) = core.driver().uds_pair()?;
    peer_li.push(peer);
    let deep_at_ms = if index < DEEP_SAMPLE_CNT { now } else { 0 };
    let slot = BenchSlot::new(BenchSession::new(OVERLAY_BYTE), deep_at_ms);
    let stream = MockTcpStream::from_raw_sock(core.clone(), sock);
    let begin = Instant::now();
    let key = set
      .park_with(stream, slot)
      .map_err(|(_stream, _slot, err)| Error::Idle(format!("idle park: {err:?}")))?;
    park_hist.record_duration(begin.elapsed())?;
    key_li.push(key);
  }
  let parked_cnt = set.len();
  let slot_page_cnt = set.page_cnt();
  let rss_hot_byte = rss_byte();
  for &key in &key_li {
    if let Some(slot) = set.get_mut(key) {
      slot.deep_sleep_if_due(now + 1)?;
    }
  }
  let rss_deep_byte = rss_byte();
  let mut restored = 0_usize;
  let mut geo_h = Hist::new()?;
  let mut uniform_h = Hist::new()?;
  let mut conc_h = Hist::new()?;
  let (geo_cnt, uniform_cnt) = phase_counts(conn_cnt);
  let (geo_keys, rest) = key_li.split_at(geo_cnt);
  let (uniform_keys, conc_keys) = rest.split_at(uniform_cnt);
  let mut pos = 0_usize;
  let mut wave = 1_usize;
  while pos < geo_keys.len() {
    let end = (pos + wave).min(geo_keys.len());
    wake_mock_slice(
      &mut set,
      &geo_keys[pos..end],
      &mut restored,
      &mut wake_h,
      &mut geo_h,
    )?;
    pos = end;
    wave = wave.saturating_mul(2);
  }
  for chunk in uniform_keys.chunks(DEFAULT_CONNECT_BATCH) {
    wake_mock_slice(&mut set, chunk, &mut restored, &mut wake_h, &mut uniform_h)?;
  }
  wake_mock_slice(&mut set, conc_keys, &mut restored, &mut wake_h, &mut conc_h)?;
  black_box(restored);
  let rss_wake_byte = rss_byte();
  let empty = set.is_empty();
  let begin = Instant::now();
  let reclaimed_page_cnt = set.reclaim_idle();
  let reclaim = begin.elapsed();
  let rss_after_byte = rss_byte();
  let probe_cnt = conn_cnt.min(16);
  let mut probe_key_li = Vec::with_capacity(probe_cnt);
  for _ in 0..probe_cnt {
    let (sock, _peer) = core.driver().uds_pair()?;
    let slot = BenchSlot::new(BenchSession::new(OVERLAY_BYTE), 0);
    let stream = MockTcpStream::from_raw_sock(core.clone(), sock);
    let parked = set.park_with(stream, slot);
    let key = parked.map_err(|(_, _, err)| Error::Idle(format!("probe park: {err:?}")))?;
    probe_key_li.push(key);
  }
  let disconnect_closed_cnt = probe_key_li
    .iter()
    .filter(|&&k| set.close(k).is_some())
    .count();
  if !set.is_empty() {
    return Err(Error::Idle(String::from(
      "mock disconnect probe left parked slots",
    )));
  }
  let disconnect_reclaimed_page_cnt = set.reclaim_idle();
  drop(peer_li);
  Ok(PoolOut {
    parked_cnt,
    page_cnt: slot_page_cnt,
    park: park_hist.summary(),
    wake: wake_h.summary(),
    geo_wake: geo_h.summary(),
    uniform_burst: uniform_h.summary(),
    concentrated_burst: conc_h.summary(),
    disconnect_closed_cnt,
    disconnect_reclaimed_page_cnt,
    reclaimed_page_cnt,
    reclaim,
    empty,
    rss_base_byte,
    rss_hot_byte,
    rss_deep_byte,
    rss_wake_byte,
    rss_after_byte,
  })
}
#[cfg(feature = "idle-mock")]
fn wake_mock_slice(
  set: &mut IdleTcpSet<MockDriver, BenchSlot>,
  keys: &[IdleKey],
  restored: &mut usize,
  wake_h: &mut Hist,
  phase_h: &mut Hist,
) -> Result<()> {
  for &key in keys {
    let elapsed = mock_unpark_key(set, key, restored)?;
    wake_h.record_duration(elapsed)?;
    phase_h.record_duration(elapsed)?;
  }
  Ok(())
}
