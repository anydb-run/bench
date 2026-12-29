//! Real three-tier idle dehydration pipelines used by the idle dimension.
//!
//! Realistic sizes run `anydb_net::IdleConnPool` over an operating-system
//! `hio::Runtime` with loopback TCP transports. The million-connection run
//! keeps the same `hio_idle::IdleTcpSet` slab, overlay shrink and reclamation
//! path but drives it with `hio_mock::MockDriver`, because one million host
//! sockets would exceed every practical descriptor and memory budget.
//!
//! Both paths park a dehydrated overlay inline, promote long-idle overlays to
//! a Tier 2A page arena, unpark and rehydrate on wake, and drop every overlay
//! before the slab page is reclaimed. Process RSS is sampled around parking,
//! deep sleep, wake and reclamation instead of being derived from a synthetic
//! struct.

#[cfg(target_os = "macos")]
use core::mem::MaybeUninit;
use core::{hint::black_box, mem::size_of, result::Result as CoreResult};
#[cfg(target_os = "linux")]
use std::fs;
#[cfg(target_os = "macos")]
use std::process;
use std::{
  env,
  net::{IpAddr, Ipv4Addr, Ipv6Addr},
  time::{Duration, Instant},
};

#[cfg(feature = "idle-mock")]
use anydb_base::now_ms;
use anydb_net::{IdleConnPool, IdleParkReq, IdleTake, IdleTls};
use anydb_spi_net::{DehydratedOverlay, IdleSessionSpi, NetErr};
#[cfg(any(target_os = "linux", feature = "idle-mock"))]
use hio::buf::page_byte;
use hio::{
  RuntimeBuilder,
  conn::IdleSlot,
  current_net_core,
  idle::IdleEvent,
  sync::AbortSource,
  tcp::{TcpListener, TcpStream},
  time::sleep,
  try_join, yield_now,
};
#[cfg(feature = "idle-mock")]
use hio::{buf::PageArena, r#trait::DriverCfg};
#[cfg(feature = "idle-mock")]
use hio_mock::MockDriver;
#[cfg(feature = "idle-mock")]
use hio_net::NetCore;
#[cfg(feature = "idle-mock")]
use hio_tcp::{TcpStream as MockTcpStream, idle::IdleTcpSet};

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
};

/// Tier 1 overlay payload retained per mock parked connection.
///
/// The million-connection run keeps the minimum payload so one million parked
/// slots stay within the metadata budget.
#[cfg(feature = "idle-mock")]
const OVERLAY_BYTE: usize = 64;
/// Tier 1 overlay payload retained per real parked connection.
///
/// At the deep-promotion sample size this spans a whole transparent huge page,
/// so reclamation returns resident pages instead of leaving most of a partially
/// touched huge page behind.
const REAL_OVERLAY_BYTE: usize = 512;
/// Scratch capacity reserved by a protocol encoder before `shrink_to_fit`.
const OVERLAY_SCRATCH_BYTE: usize = 4_096;
/// Connections whose overlay is promoted to a Tier 2A page arena.
///
/// Deep sleeping every million-connection slot would pin one arena mapping per
/// connection; sampling the first few thousand keeps Tier 2A covered without
/// turning the metadata benchmark into a virtual-memory benchmark. The smoke
/// scale parks exactly this many connections, so its Tier 2A reclaim spans
/// enough pages to stay above process RSS noise.
pub(crate) const DEEP_SAMPLE_CNT: usize = 4_096;

/// Default real-size connection count above which explicit override or mock opt-in is required.
pub(crate) const DEFAULT_REAL_POOL_LIMIT: usize = 20_000;
/// Kernel resident-set accounting file.
#[cfg(target_os = "linux")]
const RSS_STAT_PATH: &str = "/proc/self/statm";
/// Kernel per-process resource limits file.
#[cfg(target_os = "linux")]
const PROC_LIMITS_PATH: &str = "/proc/self/limits";

/// Configured real-socket limit from `ANYDB_BENCH_REAL_POOL_LIMIT`, defaulting to `20_000`.
pub(crate) fn real_pool_limit() -> usize {
  env::var("ANYDB_BENCH_REAL_POOL_LIMIT")
    .ok()
    .and_then(|raw| raw.trim().parse::<usize>().ok())
    .filter(|&limit| limit > 0)
    .unwrap_or(DEFAULT_REAL_POOL_LIMIT)
}
/// macOS `proc_pid_rusage` flavor returning `RusageInfoV4`.
#[cfg(target_os = "macos")]
const RUSAGE_INFO_V4: i32 = 4;

/// Kernel resource usage structure for `proc_pid_rusage(..., RUSAGE_INFO_V4, ...)`.
#[cfg(target_os = "macos")]
#[repr(C)]
struct RusageInfoV4 {
  ri_uuid: [u8; 16],
  ri_user_time: u64,
  ri_system_time: u64,
  ri_pkg_idle_wkups: u64,
  ri_interrupt_wkups: u64,
  ri_pageins: u64,
  ri_wired_size: u64,
  ri_resident_size: u64,
  ri_phys_footprint: u64,
  ri_proc_start_abstime: u64,
  ri_proc_exit_abstime: u64,
  ri_child_user_time: u64,
  ri_child_system_time: u64,
  ri_child_pkg_idle_wkups: u64,
  ri_child_interrupt_wkups: u64,
  ri_child_pageins: u64,
  ri_child_elapsed_abstime: u64,
  ri_diskio_bytesread: u64,
  ri_diskio_byteswritten: u64,
  ri_cpu_time_qos_default: u64,
  ri_cpu_time_qos_maintenance: u64,
  ri_cpu_time_qos_background: u64,
  ri_cpu_time_qos_utility: u64,
  ri_cpu_time_qos_legacy: u64,
  ri_cpu_time_qos_user_initiated: u64,
  ri_cpu_time_qos_user_interactive: u64,
  ri_billed_system_time: u64,
  ri_serviced_system_time: u64,
  ri_logical_writes: u64,
  ri_lifetime_max_phys_footprint: u64,
  ri_instructions: u64,
  ri_cycles: u64,
  ri_billed_energy: u64,
  ri_serviced_energy: u64,
  ri_interval_max_phys_footprint: u64,
  ri_runnable_time: u64,
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
  fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut RusageInfoV4) -> i32;
}

/// Compact session state carrying the dehydrated overlay.
pub(crate) struct BenchSession {
  /// Overlay handed to the pool at park time.
  overlay: Option<DehydratedOverlay>,
  /// Bytes restored by the last rehydration.
  rehydrated_byte: usize,
}

impl BenchSession {
  /// Builds a session with one scratch-heavy overlay of `overlay_byte`.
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
  #[inline]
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

/// Tier 2A cold page arena holding a dehydrated overlay.
#[cfg(feature = "idle-mock")]
struct DeepOverlay {
  /// Page arena holding the serialized payload.
  page: PageArena,
  /// Valid byte count at the front of `page`.
  len: usize,
}

#[cfg(feature = "idle-mock")]
impl DeepOverlay {
  /// Moves a hot overlay into a cold arena and discards unused trailing pages.
  fn from_overlay(overlay: &DehydratedOverlay) -> Result<Self> {
    let len = overlay.payload.len();
    let Some(used) = len.checked_add(page_byte()) else {
      return Err(Error::Idle(String::from(
        "idle overlay exceeds the address space",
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

  /// Restores the cold overlay into a heap payload.
  fn into_overlay(self) -> DehydratedOverlay {
    let used = self.len.min(self.page.len());
    let payload = self.page.as_slice()[..used].to_vec().into_boxed_slice();
    DehydratedOverlay { payload }
  }
}

/// Tier 1 hot or Tier 2A cold retained overlay.
#[cfg(feature = "idle-mock")]
enum OverlayState {
  /// No overlay is retained.
  None,
  /// Tier 1 hot serialized overlay.
  Hot(Box<DehydratedOverlay>),
  /// Tier 2A cold page-arena overlay.
  Deep(Box<DeepOverlay>),
}

/// One connection stored inline inside the deterministic `IdleTcpSet`.
#[cfg(feature = "idle-mock")]
struct BenchSlot {
  /// Dehydrated session handed back on wake.
  session: BenchSession,
  /// Tier 1 hot or Tier 2A cold overlay.
  overlay: OverlayState,
  /// Coarse Unix millisecond timestamp when the overlay moves to Tier 2A.
  deep_at_ms: u64,
}

#[cfg(feature = "idle-mock")]
impl BenchSlot {
  /// Dehydrates `session` and builds one inline slot.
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

  /// Archives the hot overlay into Tier 2A when its threshold has passed.
  fn deep_sleep_if_due(&mut self, now_ms: u64) -> Result<()> {
    if self.deep_at_ms == 0 || self.deep_at_ms > now_ms {
      return Ok(());
    }
    let OverlayState::Hot(overlay) = &self.overlay else {
      return Ok(());
    };
    let deep = DeepOverlay::from_overlay(overlay)?;
    self.overlay = OverlayState::Deep(Box::new(deep));
    Ok(())
  }
}

#[cfg(feature = "idle-mock")]
impl OverlayState {
  /// Releases the retained overlay and returns it for rehydration.
  fn into_overlay(self) -> Option<DehydratedOverlay> {
    match self {
      Self::None => None,
      Self::Hot(overlay) => Some(*overlay),
      Self::Deep(deep) => Some(deep.into_overlay()),
    }
  }
}

/// Pool measurements shared by both pipelines.
pub(crate) struct PoolOut {
  /// Parked connection count.
  pub parked_cnt: usize,
  /// Slab pages allocated while parked.
  pub page_cnt: usize,
  /// Park latency.
  pub park: LatSummary,
  /// Cold-to-hot wake-up latency.
  pub wake: LatSummary,
  /// Pages released after every connection was resumed.
  pub reclaimed_page_cnt: usize,
  /// Duration of the reclamation pass.
  pub reclaim: Duration,
  /// Whether the set was empty before reclamation.
  pub empty: bool,
  /// Process RSS before parking.
  pub rss_base_byte: Option<usize>,
  /// Process RSS after Tier 1 parking.
  pub rss_hot_byte: Option<usize>,
  /// Process RSS after Tier 2A promotion.
  pub rss_deep_byte: Option<usize>,
  /// Process RSS after wake/rehydration and before reclamation.
  pub rss_wake_byte: Option<usize>,
  /// Process RSS after wake and reclamation.
  pub rss_after_byte: Option<usize>,
}

/// Size of the real inline slot carrying the benchmark session.
#[must_use]
pub(crate) fn slot_byte() -> usize {
  size_of::<IdleSlot<BenchSession>>()
}

/// Current process physical memory footprint read from the kernel.
///
/// Linux reads `/proc/self/statm` resident pages; macOS reads
/// `ri_phys_footprint` via `proc_pid_rusage(RUSAGE_INFO_V4)`, which tracks
/// current active physical memory rather than a monotonic high-water mark.
/// Returns `None` on unsupported platforms or if sampling fails.
#[must_use]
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
    // SAFETY: `info` points to an aligned `RusageInfoV4` buffer matching
    // `RUSAGE_INFO_V4`; `proc_pid_rusage` initializes it when returning zero.
    let rc = unsafe { proc_pid_rusage(pid, RUSAGE_INFO_V4, info.as_mut_ptr()) };
    if rc != 0 {
      return None;
    }
    // SAFETY: `proc_pid_rusage` returned zero, so `info` is initialized.
    let info = unsafe { info.assume_init() };
    usize::try_from(info.ri_phys_footprint).ok()
  }
  #[cfg(not(any(target_os = "linux", target_os = "macos")))]
  {
    None
  }
}

/// Runs `conn_cnt` parked connections through `anydb_net::IdleConnPool`.
pub(crate) fn run_real(conn_cnt: usize) -> Result<PoolOut> {
  run_real_mode(conn_cnt, true)
}

/// Runs `conn_cnt` parked connections without calling `reclaim_idle`, serving
/// as the non-reclaiming RSS control baseline.
pub(crate) fn run_real_no_reclaim(conn_cnt: usize) -> Result<PoolOut> {
  run_real_mode(conn_cnt, false)
}

/// Verifies per-process file-descriptor capacity before allocating real socket pairs.
fn preflight_real_sockets(conn_cnt: usize, listener_cnt: usize) -> Result<()> {
  #[cfg(target_os = "linux")]
  {
    let needed = conn_cnt
      .saturating_mul(2)
      .saturating_add(listener_cnt)
      .saturating_add(64);
    let Ok(raw) = fs::read_to_string(PROC_LIMITS_PATH) else {
      return Ok(());
    };
    for line in raw.lines() {
      let Some(rest) = line.strip_prefix("Max open files") else {
        continue;
      };
      let Some(soft_str) = rest.split_whitespace().next() else {
        break;
      };
      if soft_str == "unlimited" {
        return Ok(());
      }
      if let Ok(soft) = soft_str.parse::<usize>()
        && soft < needed
      {
        return Err(Error::Idle(format!(
          "real socket capacity blocked: RLIMIT_NOFILE soft limit {soft} < required {needed} FDs for {conn_cnt} connections"
        )));
      }
      break;
    }
    Ok(())
  }
  #[cfg(not(target_os = "linux"))]
  {
    let _ = (conn_cnt, listener_cnt);
    Ok(())
  }
}

/// Selects a loopback listener IP, spreading `> 20_000` Linux runs across `127.0.x.y`.
fn loopback_bind_ip(idx: usize, conn_cnt: usize) -> IpAddr {
  if idx < 2 || conn_cnt <= DEFAULT_REAL_POOL_LIMIT {
    return if idx % 2 == 0 {
      IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
      IpAddr::V6(Ipv6Addr::LOCALHOST)
    };
  }
  #[cfg(target_os = "linux")]
  {
    let offset = idx - 2;
    let third = ((offset / 250) % 250) as u8;
    let fourth = (offset % 250 + 2) as u8;
    IpAddr::V4(Ipv4Addr::new(127, 0, third, fourth))
  }
  #[cfg(not(target_os = "linux"))]
  {
    if idx % 2 == 0 {
      IpAddr::V4(Ipv4Addr::LOCALHOST)
    } else {
      IpAddr::V6(Ipv6Addr::LOCALHOST)
    }
  }
}

/// Runs `conn_cnt` parked connections with optional reclamation.
fn run_real_mode(conn_cnt: usize, with_reclaim: bool) -> Result<PoolOut> {
  let rt = RuntimeBuilder::new()
    .build()
    .map_err(|err| Error::Idle(format!("idle runtime: {err}")))?;
  rt.block_on(Box::pin(real_body(conn_cnt, with_reclaim)))
}

/// Real-pool body running on one operating-system core.
async fn real_body(conn_cnt: usize, with_reclaim: bool) -> Result<PoolOut> {
  let listener_cnt = if conn_cnt > DEFAULT_REAL_POOL_LIMIT {
    conn_cnt.div_ceil(8_192).max(4)
  } else {
    conn_cnt.div_ceil(8_192).max(2)
  };
  preflight_real_sockets(conn_cnt, listener_cnt)?;
  let core = current_net_core();
  // Spread across IPv4/IPv6 loopback (and `127.0.x.y` on Linux above 20k) so
  // per-IP ephemeral ports do not exhaust before reaching `conn_cnt`.
  let mut listener_li = Vec::with_capacity(listener_cnt);
  let mut addr_li = Vec::with_capacity(listener_cnt);
  for idx in 0..listener_cnt {
    let bind_ip = loopback_bind_ip(idx, conn_cnt);
    let listener = match TcpListener::bind(core.clone(), (bind_ip, 0)) {
      Ok(listener) => listener,
      Err(_) if bind_ip != IpAddr::V4(Ipv4Addr::LOCALHOST) => {
        TcpListener::bind(core.clone(), (Ipv4Addr::LOCALHOST, 0))
          .map_err(|err| Error::Idle(format!("idle listener: {err:?}")))?
      }
      Err(err) => return Err(Error::Idle(format!("idle listener: {err:?}"))),
    };
    let addr = listener
      .local_addr()
      .map_err(|err| Error::Idle(format!("idle listener address: {err:?}")))?;
    listener_li.push(listener);
    addr_li.push(addr);
  }
  let mut pool = IdleConnPool::<BenchSession>::new(Duration::from_millis(50), 64)
    .map_err(|err| Error::Idle(format!("idle pool: {err:?}")))?;
  let abort = AbortSource::new();
  let mut client_li = Vec::with_capacity(conn_cnt);
  let mut key_li = Vec::with_capacity(conn_cnt);
  let mut park_hist = Hist::new()?;
  let mut wake_hist = Hist::new()?;
  let rss_base_byte = rss_byte();
  for index in 0..conn_cnt {
    let slot_idx = index % listener_li.len();
    let (client, (server, _peer)) = try_join(
      TcpStream::connect(core.clone(), addr_li[slot_idx]),
      listener_li[slot_idx].accept(),
    )
    .await
    .map_err(|err| Error::Idle(format!("idle loopback pair: {err:?}")))?;
    client_li.push(client);
    let deep_delay_ms = if index < DEEP_SAMPLE_CNT { 1 } else { 0 };
    let begin = Instant::now();
    let key = pool
      .park_keyed(
        index as u64 + 1,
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
    park_hist.record_duration(begin.elapsed())?;
    key_li.push(key);
  }
  let parked_cnt = pool.len();
  let slot_page_cnt = pool.slot_page_cnt();
  let rss_hot_byte = rss_byte();
  // The pool owns a monotonic clock, so let the relative deep delay elapse
  // before the sweep promotes the sampled overlays to Tier 2A.
  sleep(Duration::from_millis(2)).await;
  let sweep = pool.sweep();
  if let Some(err) = sweep.first_err {
    return Err(Error::Idle(format!("idle sweep: {err:?}")));
  }
  if sweep.resumed_len() > 0 {
    return Err(Error::Idle(format!(
      "idle sweep resumed {} unexpected connections",
      sweep.resumed_len()
    )));
  }
  let rss_deep_byte = rss_byte();

  let mut restored_byte = 0_usize;
  // Wake in reactor-sized batches and yield so the driver flushes/compacts
  // staged filter registrations instead of retaining a peak-sized change buffer.
  for chunk in key_li.chunks(64) {
    for &key in chunk {
      let begin = Instant::now();
      let outcome = pool.resume_event(IdleEvent { key, hup: false });
      wake_hist.record_duration(begin.elapsed())?;
      if let Some(err) = outcome.err {
        return Err(Error::Idle(format!("idle resume: {err:?}")));
      }
      match outcome.take {
        Some(IdleTake::Resumed(conn)) => {
          restored_byte = restored_byte.saturating_add(conn.session.rehydrated_byte);
          drop(conn);
        }
        Some(IdleTake::Closed(id)) => {
          return Err(Error::Idle(format!(
            "idle connection {id} closed while parked"
          )));
        }
        None => {
          return Err(Error::Idle(String::from(
            "idle resume produced no connection",
          )));
        }
      }
    }
    yield_now().await;
  }
  black_box(restored_byte);
  let rss_wake_byte = rss_byte();
  let empty = pool.is_empty();
  let (reclaimed_page_cnt, reclaim) = if with_reclaim {
    let slot_page_before = pool.slot_page_cnt();
    let begin = Instant::now();
    let _ = pool.reclaim_idle();
    let cnt = slot_page_before.saturating_sub(pool.slot_page_cnt());
    (cnt, begin.elapsed())
  } else {
    (0, Duration::ZERO)
  };
  drop(client_li);
  yield_now().await;
  let rss_after_byte = rss_byte();
  Ok(PoolOut {
    parked_cnt,
    page_cnt: slot_page_cnt,
    park: park_hist.summary(),
    wake: wake_hist.summary(),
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

/// Runs `conn_cnt` parked connections through the deterministic `IdleTcpSet`.
#[cfg(feature = "idle-mock")]
pub(crate) fn run_mock(conn_cnt: usize) -> Result<PoolOut> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let core = NetCore::new(driver);
  let mut set = IdleTcpSet::<MockDriver, BenchSlot>::new(core.clone())?;
  let now = now_ms().max(1_000);
  let mut peer_li = Vec::with_capacity(conn_cnt);
  let mut key_li = Vec::with_capacity(conn_cnt);
  let mut park_hist = Hist::new()?;
  let mut wake_hist = Hist::new()?;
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
  let page_cnt = set.page_cnt();
  let rss_hot_byte = rss_byte();
  for &key in &key_li {
    if let Some(slot) = set.get_mut(key) {
      slot.deep_sleep_if_due(now + 1)?;
    }
  }
  let rss_deep_byte = rss_byte();

  let mut restored_byte = 0_usize;
  for key in key_li {
    let begin = Instant::now();
    let (stream, slot) = set
      .unpark_with(key)
      .map_err(|err| Error::Idle(format!("idle unpark: {err:?}")))?;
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
    restored_byte = restored_byte.saturating_add(session.rehydrated_byte);
    wake_hist.record_duration(begin.elapsed())?;
    drop(stream);
  }
  black_box(restored_byte);
  let rss_wake_byte = rss_byte();
  let empty = set.is_empty();
  let begin = Instant::now();
  let reclaimed_page_cnt = set.reclaim_idle();
  let reclaim = begin.elapsed();
  let rss_after_byte = rss_byte();
  drop(peer_li);
  Ok(PoolOut {
    parked_cnt,
    page_cnt,
    park: park_hist.summary(),
    wake: wake_hist.summary(),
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
