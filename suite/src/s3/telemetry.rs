//! Resource sampling and client saturation classification.
//!
//! Every round samples process RSS, block-device bytes, CPU ticks, interface
//! bytes and the heap watermark before and after, so a group that never
//! received a real response, or whose generating side was already saturated,
//! is flagged invalid instead of being attributed to the service.

#[cfg(target_os = "linux")]
use std::fs;

#[cfg(target_os = "linux")]
use hio::buf::page_byte;

use crate::alloc;

/// Linux resident-page sample file.
#[cfg(target_os = "linux")]
const STATM_PATH: &str = "/proc/self/statm";
/// Linux per-process block I/O counters.
#[cfg(target_os = "linux")]
const SELF_IO_PATH: &str = "/proc/self/io";
/// Linux per-process CPU tick counters.
#[cfg(target_os = "linux")]
const SELF_STAT_PATH: &str = "/proc/self/stat";
/// Linux per-interface byte counters.
#[cfg(target_os = "linux")]
const NET_DEV_PATH: &str = "/proc/net/dev";
/// Client CPU utilisation at which the generating side is saturated.
pub const SATURATION_CPU_UTIL: f64 = 0.90;
/// CPU ticks per second reported by `/proc/self/stat` on Linux.
pub const CPU_TICKS_PER_SEC: f64 = 100.0;
/// Shortest interval whose CPU tick delta is meaningful.
///
/// One tick spans ten milliseconds on Linux, so an interval below this window
/// reports zero utilisation instead of a quantisation artefact.
pub const MIN_CPU_WINDOW_S: f64 = 0.05;
/// Index of `utime` once the `comm` field of `/proc/self/stat` is removed.
#[cfg(target_os = "linux")]
const STAT_UTIME_IDX: usize = 11;
/// Index of `stime` once the `comm` field of `/proc/self/stat` is removed.
#[cfg(target_os = "linux")]
const STAT_STIME_IDX: usize = 12;
/// Index of the transmit byte counter in one `/proc/net/dev` row.
#[cfg(target_os = "linux")]
const NET_TX_IDX: usize = 8;

/// One point-in-time resource sample of the benchmark process.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ResourceSnapshot {
  /// Resident set size in bytes.
  pub rss_byte: Option<u64>,
  /// Bytes read from block devices.
  pub io_read_byte: Option<u64>,
  /// Bytes written to block devices.
  pub io_write_byte: Option<u64>,
  /// User plus system CPU ticks.
  pub cpu_tick: Option<u64>,
  /// Bytes received on every network interface.
  pub net_rx_byte: Option<u64>,
  /// Bytes transmitted on every network interface.
  pub net_tx_byte: Option<u64>,
  /// Live heap bytes of the current thread.
  pub heap_live_byte: usize,
  /// Peak live heap bytes of the current thread.
  pub heap_peak_byte: usize,
}

/// Difference between two resource samples.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct ResourceDelta {
  /// Signed resident-set change in bytes.
  pub rss_byte: i64,
  /// Block-device bytes read during the interval.
  pub io_read_byte: u64,
  /// Block-device bytes written during the interval.
  pub io_write_byte: u64,
  /// CPU ticks consumed during the interval.
  pub cpu_tick: u64,
  /// Interface bytes received during the interval.
  pub net_rx_byte: u64,
  /// Interface bytes transmitted during the interval.
  pub net_tx_byte: u64,
  /// Peak heap growth in bytes.
  pub heap_peak_byte: usize,
  /// Interval length in seconds.
  pub elapsed_s: f64,
}

impl ResourceDelta {
  /// Computes the delta between two samples.
  #[must_use]
  pub fn between(before: &ResourceSnapshot, after: &ResourceSnapshot, elapsed_s: f64) -> Self {
    let rss_byte = match (before.rss_byte, after.rss_byte) {
      (Some(before), Some(after)) => (after as i64) - (before as i64),
      _ => 0,
    };
    Self {
      rss_byte,
      io_read_byte: delta_u64(before.io_read_byte, after.io_read_byte),
      io_write_byte: delta_u64(before.io_write_byte, after.io_write_byte),
      cpu_tick: delta_u64(before.cpu_tick, after.cpu_tick),
      net_rx_byte: delta_u64(before.net_rx_byte, after.net_rx_byte),
      net_tx_byte: delta_u64(before.net_tx_byte, after.net_tx_byte),
      heap_peak_byte: after.heap_peak_byte.saturating_sub(before.heap_live_byte),
      elapsed_s,
    }
  }

  /// Total interface bytes moved during the interval.
  #[must_use]
  pub fn net_byte(&self) -> u64 {
    self.net_rx_byte.saturating_add(self.net_tx_byte)
  }

  /// Total block-device bytes moved during the interval.
  #[must_use]
  pub fn disk_byte(&self) -> u64 {
    self.io_read_byte.saturating_add(self.io_write_byte)
  }
}

/// Saturation evidence of the generating side.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SaturationCheck {
  /// Fraction of one core busy during the interval.
  pub cpu_util: f64,
  /// Socket-level failures observed by the client.
  pub socket_error_cnt: u64,
  /// Whether the group produced a usable measurement.
  pub valid: bool,
}

impl SaturationCheck {
  /// Evaluates client saturation from one resource delta.
  #[must_use]
  pub fn from_delta(delta: &ResourceDelta, op_cnt: u64, socket_error_cnt: u64) -> Self {
    let cpu_util = if delta.elapsed_s >= MIN_CPU_WINDOW_S {
      (delta.cpu_tick as f64 / CPU_TICKS_PER_SEC) / delta.elapsed_s
    } else {
      0.0
    };
    let saturated = cpu_util >= SATURATION_CPU_UTIL || socket_error_cnt > 0;
    Self {
      cpu_util,
      socket_error_cnt,
      valid: op_cnt > 0 && !saturated,
    }
  }

  /// Whether the client side was saturated during the interval.
  #[must_use]
  pub fn saturated(&self) -> bool {
    self.cpu_util >= SATURATION_CPU_UTIL || self.socket_error_cnt > 0
  }
}

/// Bottleneck classification of one measured group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BottleneckKind {
  /// Interface bytes dominate block-device bytes.
  NetworkBound,
  /// Block-device bytes dominate interface bytes.
  DiskBound,
  /// Both paths moved comparable byte counts.
  Balanced,
  /// The generating side ran out of CPU or hit socket failures.
  ClientSaturated,
  /// Not enough evidence to attribute cost.
  Unclassified,
}

impl BottleneckKind {
  /// Report spelling.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::NetworkBound => "network_bound",
      Self::DiskBound => "disk_bound",
      Self::Balanced => "balanced",
      Self::ClientSaturated => "client_saturated",
      Self::Unclassified => "unclassified",
    }
  }
}

/// Classifies one group from its saturation check and resource delta.
///
/// A saturated client is never attributed to the service. Otherwise the
/// interface and block-device byte counts are compared with a two-to-one band
/// so a small page-cache write-back does not flip the classification.
#[must_use]
pub fn classify_bottleneck(saturation: &SaturationCheck, delta: &ResourceDelta) -> BottleneckKind {
  if saturation.saturated() {
    return BottleneckKind::ClientSaturated;
  }
  if !saturation.valid {
    return BottleneckKind::Unclassified;
  }
  let net = delta.net_byte();
  let disk = delta.disk_byte();
  if net == 0 && disk == 0 {
    return BottleneckKind::Unclassified;
  }
  if net >= disk.saturating_mul(2) {
    return BottleneckKind::NetworkBound;
  }
  if disk >= net.saturating_mul(2) {
    return BottleneckKind::DiskBound;
  }
  BottleneckKind::Balanced
}

/// Samples the process resources once.
#[must_use]
pub fn snapshot() -> ResourceSnapshot {
  let heap = alloc::snapshot();
  #[cfg(target_os = "linux")]
  {
    let (io_read_byte, io_write_byte) = read_io_byte();
    let (net_rx_byte, net_tx_byte) = read_net_byte();
    ResourceSnapshot {
      rss_byte: read_rss_byte(),
      io_read_byte,
      io_write_byte,
      cpu_tick: read_cpu_tick(),
      net_rx_byte,
      net_tx_byte,
      heap_live_byte: heap.live_byte,
      heap_peak_byte: heap.peak_byte,
    }
  }
  #[cfg(not(target_os = "linux"))]
  {
    ResourceSnapshot {
      rss_byte: None,
      io_read_byte: None,
      io_write_byte: None,
      cpu_tick: None,
      net_rx_byte: None,
      net_tx_byte: None,
      heap_live_byte: heap.live_byte,
      heap_peak_byte: heap.peak_byte,
    }
  }
}

/// Seeding RSS change per seeded object in bytes.
///
/// Returns `None` when the RSS samples were unavailable or `obj_cnt` is zero.
#[must_use]
pub fn rss_byte_per_obj(rss_delta_byte: Option<i64>, obj_cnt: usize) -> Option<f64> {
  if obj_cnt == 0 {
    return None;
  }
  rss_delta_byte.map(|delta| delta as f64 / obj_cnt as f64)
}

/// Saturating difference of two optional counters.
fn delta_u64(before: Option<u64>, after: Option<u64>) -> u64 {
  match (before, after) {
    (Some(before), Some(after)) => after.saturating_sub(before),
    _ => 0,
  }
}

/// Resident set size in bytes from `/proc/self/statm`.
#[cfg(target_os = "linux")]
fn read_rss_byte() -> Option<u64> {
  let raw = fs::read_to_string(STATM_PATH).ok()?;
  let resident_page = raw.split_whitespace().nth(1)?.parse::<u64>().ok()?;
  Some(resident_page.saturating_mul(page_byte() as u64))
}

/// Block-device byte counters from `/proc/self/io`.
#[cfg(target_os = "linux")]
fn read_io_byte() -> (Option<u64>, Option<u64>) {
  let Ok(raw) = fs::read_to_string(SELF_IO_PATH) else {
    return (None, None);
  };
  let mut read_byte = None;
  let mut write_byte = None;
  for line in raw.lines() {
    let Some((name, value)) = line.split_once(':') else {
      continue;
    };
    let Ok(parsed) = value.trim().parse::<u64>() else {
      continue;
    };
    match name.trim() {
      "read_bytes" => read_byte = Some(parsed),
      "write_bytes" => write_byte = Some(parsed),
      _ => {}
    }
  }
  (read_byte, write_byte)
}

/// User plus system CPU ticks from `/proc/self/stat`.
#[cfg(target_os = "linux")]
fn read_cpu_tick() -> Option<u64> {
  let raw = fs::read_to_string(SELF_STAT_PATH).ok()?;
  let (_, tail) = raw.rsplit_once(')')?;
  let field_li: Vec<&str> = tail.split_whitespace().collect();
  let utime = field_li.get(STAT_UTIME_IDX)?.parse::<u64>().ok()?;
  let stime = field_li.get(STAT_STIME_IDX)?.parse::<u64>().ok()?;
  Some(utime.saturating_add(stime))
}

/// Interface byte counters summed over every row of `/proc/net/dev`.
#[cfg(target_os = "linux")]
fn read_net_byte() -> (Option<u64>, Option<u64>) {
  let Ok(raw) = fs::read_to_string(NET_DEV_PATH) else {
    return (None, None);
  };
  let mut rx_total = 0_u64;
  let mut tx_total = 0_u64;
  let mut seen = false;
  for line in raw.lines().skip(2) {
    let Some((_, rest)) = line.split_once(':') else {
      continue;
    };
    let field_li: Vec<&str> = rest.split_whitespace().collect();
    let Some(rx) = field_li.first().and_then(|val| val.parse::<u64>().ok()) else {
      continue;
    };
    let Some(tx) = field_li
      .get(NET_TX_IDX)
      .and_then(|val| val.parse::<u64>().ok())
    else {
      continue;
    };
    rx_total = rx_total.saturating_add(rx);
    tx_total = tx_total.saturating_add(tx);
    seen = true;
  }
  if seen {
    (Some(rx_total), Some(tx_total))
  } else {
    (None, None)
  }
}
