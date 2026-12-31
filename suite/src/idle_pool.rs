//! Real three-tier idle dehydration pipelines used by the idle dimension.

#[cfg(target_os = "macos")]
use core::mem::MaybeUninit;
use core::{mem::size_of, result::Result as CoreResult};
#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "macos")]
use std::process;
use std::{
  env,
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  time::Duration,
};

use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetErr};
#[cfg(target_os = "linux")]
use hio::buf::page_byte;
use hio::conn::IdleSlot;

use crate::{
  error::{Error, Result},
  hist::LatSummary,
};

#[cfg(feature = "idle-mock")]
mod mock;
mod real;

#[cfg(feature = "idle-mock")]
pub(crate) use mock::run_mock;
pub use real::real_body;
pub(crate) use real::{run_real, run_real_no_reclaim};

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
  if idx.is_multiple_of(2) {
    IpAddr::V4(Ipv4Addr::LOCALHOST)
  } else {
    IpAddr::V6(Ipv6Addr::LOCALHOST)
  }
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
  pub(super) rehydrated_byte: usize,
}

impl BenchSession {
  pub(super) fn new(overlay_byte: usize) -> Self {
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

pub(super) fn phase_counts(conn_cnt: usize) -> (usize, usize) {
  if conn_cnt >= 8 {
    (conn_cnt / 2, conn_cnt / 4)
  } else {
    (conn_cnt, 0)
  }
}
