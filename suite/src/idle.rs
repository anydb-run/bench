//! Parked idle-connection memory and usage-metering overhead.
//!
//! Realistic sizes run the production `anydb_net::IdleConnPool` over a real
//! operating-system `hio::Runtime`: loopback TCP transports are dehydrated into
//! `IdleSlot`, promoted to Tier 2A page arenas, unparked and rehydrated on
//! wake, then reclaimed. The million-connection run drives the same
//! `hio_tcp::idle::IdleTcpSet` slab with the deterministic mock driver, because one
//! million host sockets exceed every practical descriptor budget.
//!
//! Tier 1 metadata is reported from the real `IDLE_SLOT_META_BYTE` constant and
//! the real slab page rounding. Process resident set size is sampled before
//! parking, after Tier 1 parking, after Tier 2A promotion and after wake plus
//! reclamation, so the reported footprint is measured rather than synthesized
//! from a mirror struct.
//!
//! The cold-to-hot unpark latency and the 1 Hz reclamation pass are measured
//! over the same parked set, so one run covers footprint, reclamation and
//! wake-up SLA.

#[cfg(target_os = "macos")]
use core::ffi::{c_int, c_long};
#[cfg(target_os = "macos")]
use core::mem::MaybeUninit;
use core::mem::size_of;
#[cfg(target_os = "linux")]
use std::fs;
use std::{
  hint::black_box,
  time::{Duration, Instant},
};

use anydb_base::{ColId, DatabaseId, OrgId, OwnedDatum};
use anydb_exec::{UsageAccumulator, UsageDelta};
use anydb_pg_server::PgIdleSession;
use anydb_spi_type::KeyspaceId;
use anydb_store::encode_row;
use anydb_tuple::RowKeyAad;
use hio::{buf::page_byte, conn::IDLE_SLOT_META_BYTE};
use hio_slab::PAGE_SLOT_CNT;
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  hist::LatSummary,
  idle_pool::{self, PoolOut},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "idle";
/// Per-connection real `PgIdleSession` ceiling, including boxed session pointers.
pub const META_LIMIT_BYTE: usize = 256;
/// Fixed Tier 1/2A slot metadata ceiling from the architecture target.
pub const SLOT_META_LIMIT_BYTE: usize = 112;
/// Userland cold-to-hot wake-up p99 ceiling.
///
/// The measurement covers only unpark and metadata handoff; the query that
/// follows the wake is timed by the OLTP dimensions instead.
pub const WAKE_P99_LIMIT_US: f64 = 1_000.0;
/// Period of the executor reclaim tick.
pub const RECLAIM_TICK: Duration = Duration::from_secs(1);
/// Metering overhead ceiling from the issue.
pub const METER_LIMIT: f64 = 0.01;

/// Summary of balanced interleaved metering-on vs metering-off rounds.
#[derive(Debug, Clone, Copy, Default)]
pub struct MeterStat {
  /// Number of balanced timed rounds (`on->off` and `off->on` interleaved).
  pub sample_cnt: usize,
  /// Median per-request duration with metering enabled.
  pub on_median: Duration,
  /// Median per-request duration with metering disabled.
  pub off_median: Duration,
  /// Mean per-request duration with metering enabled.
  pub on_mean: Duration,
  /// Mean per-request duration with metering disabled.
  pub off_mean: Duration,
  /// Relative overhead from median per-request durations.
  pub median_overhead: f64,
  /// Relative overhead from mean per-request durations.
  pub mean_overhead: f64,
}

/// Idle and metering results.
#[derive(Debug, Clone)]
pub struct IdleOut {
  /// Whether deterministic mock UDS transport ran instead of real sockets.
  pub is_mock: bool,
  /// Transport provenance (`"real_loopback"` or `"mock_uds"`).
  pub driver_mode: &'static str,
  /// Park latency.
  pub park: LatSummary,
  /// Cold-to-hot wake-up latency.
  pub wake: LatSummary,
  /// Parked connection count.
  pub parked_cnt: usize,
  /// Slab pages in use.
  pub page_cnt: usize,
  /// Fixed idle slot metadata bytes.
  pub slot_meta_byte: usize,
  /// Tier 2A cold page granule per deep overlay.
  pub deep_page_byte: usize,
  /// Metadata bytes per parked connection.
  pub meta_byte_per_conn: f64,
  /// Pages released after every connection closed.
  pub reclaimed_page_cnt: usize,
  /// Duration of the 1 Hz reclamation pass.
  pub reclaim: Duration,
  /// Process RSS before parking, when sampled.
  pub rss_base_byte: Option<usize>,
  /// Process RSS after Tier 1 parking, when sampled.
  pub rss_hot_byte: Option<usize>,
  /// Process RSS after Tier 2A promotion, when sampled.
  pub rss_deep_byte: Option<usize>,
  /// Process RSS after wake and before reclamation, when sampled.
  pub rss_wake_byte: Option<usize>,
  /// Process RSS after wake and reclamation, when sampled.
  pub rss_after_byte: Option<usize>,
  /// Process RSS growth while Tier 1 slots are parked, or `None` when unsampled.
  pub rss_hot_delta_byte: Option<usize>,
  /// Process RSS growth per parked connection while Tier 1 slots are parked.
  pub rss_hot_byte_per_conn: Option<f64>,
  /// Process RSS growth caused by Tier 2A page arenas, or `None` when unsampled.
  pub rss_deep_delta_byte: Option<usize>,
  /// Process RSS released after wake and reclamation, or `None` when unsampled.
  pub rss_reclaim_delta_byte: Option<usize>,
  /// Metering-on duration (median per request).
  pub meter_on: Duration,
  /// Metering-off duration (median per request).
  pub meter_off: Duration,
  /// Relative metering overhead (median).
  pub meter_overhead: f64,
  /// Full median and mean metering statistics across interleaved rounds.
  pub meter_stat: MeterStat,
}

/// Computes median and arithmetic mean per request from `sample_li`.
fn summarize_meter(sample_li: &mut [Duration], request_cnt: u32) -> (Duration, Duration) {
  sample_li.sort_unstable();
  let len = sample_li.len();
  let mid = len / 2;
  let median_round = if len.is_multiple_of(2) {
    (sample_li[mid - 1] + sample_li[mid]) / 2
  } else {
    sample_li[mid]
  };
  let total_ns: u128 = sample_li.iter().map(Duration::as_nanos).sum();
  let mean_ns = u64::try_from(total_ns / len as u128).unwrap_or(u64::MAX);
  (
    median_round / request_cnt,
    Duration::from_nanos(mean_ns) / request_cnt,
  )
}

/// Computes signed relative metering overhead (`negative` indicates noise below clock resolution).
fn relative_overhead(on: Duration, off: Duration) -> f64 {
  if off.is_zero() {
    0.0
  } else {
    (on.as_nanos() as f64 - off.as_nanos() as f64) / off.as_nanos() as f64
  }
}

/// Per-request metering overhead over warmed, balanced interleaved on/off rounds.
///
/// Warmup pairs prime caches, allocator bins and CPU frequency in both
/// execution orders. The timed rounds then alternate (`on->off` on even rounds,
/// `off->on` on odd rounds) so ordering and thermal drift cancel across both
/// median and mean statistics.
fn timed_pair(
  mut on: impl FnMut() -> Result<()>,
  mut off: impl FnMut() -> Result<()>,
) -> Result<MeterStat> {
  for _ in 0..METER_WARMUP_CNT {
    on()?;
    off()?;
    off()?;
    on()?;
  }
  let mut on_li = [Duration::ZERO; METER_SAMPLE_CNT];
  let mut off_li = [Duration::ZERO; METER_SAMPLE_CNT];
  for (idx, (on_slot, off_slot)) in on_li.iter_mut().zip(off_li.iter_mut()).enumerate() {
    if idx.is_multiple_of(2) {
      *on_slot = measure(&mut on)?;
      *off_slot = measure(&mut off)?;
    } else {
      *off_slot = measure(&mut off)?;
      *on_slot = measure(&mut on)?;
    }
  }
  let request_cnt = METER_REQUEST_CNT as u32;
  let (on_median, on_mean) = summarize_meter(&mut on_li, request_cnt);
  let (off_median, off_mean) = summarize_meter(&mut off_li, request_cnt);
  Ok(MeterStat {
    sample_cnt: METER_SAMPLE_CNT,
    on_median,
    off_median,
    on_mean,
    off_mean,
    median_overhead: relative_overhead(on_median, off_median),
    mean_overhead: relative_overhead(on_mean, off_mean),
  })
}

/// Scheduler file exposing the calling thread's consumed CPU time.
#[cfg(target_os = "linux")]
const CPU_STAT_PATH: &str = "/proc/thread-self/schedstat";
/// macOS `clock_gettime` selector for calling-thread CPU time.
#[cfg(target_os = "macos")]
const CLOCK_THREAD_CPUTIME_ID: c_int = 16;

#[cfg(target_os = "macos")]
#[repr(C)]
struct Timespec {
  tv_sec: c_long,
  tv_nsec: c_long,
}

#[cfg(target_os = "macos")]
unsafe extern "C" {
  fn clock_gettime(clock_id: c_int, tp: *mut Timespec) -> c_int;
}

/// Reads the calling thread's consumed CPU time in nanoseconds.
///
/// Returns `None` where thread CPU time is unavailable, so the caller falls
/// back to the monotonic wall clock.
#[cfg(target_os = "linux")]
fn cpu_ns() -> Option<u64> {
  let raw = fs::read_to_string(CPU_STAT_PATH).ok()?;
  raw.split_whitespace().next()?.parse().ok()
}

/// Reads the calling thread's consumed CPU time in nanoseconds via `clock_gettime`.
#[cfg(target_os = "macos")]
fn cpu_ns() -> Option<u64> {
  let mut tp = MaybeUninit::<Timespec>::zeroed();
  // SAFETY: `tp` is a valid aligned `Timespec` buffer initialized by `clock_gettime` on 0.
  if unsafe { clock_gettime(CLOCK_THREAD_CPUTIME_ID, tp.as_mut_ptr()) } != 0 {
    return None;
  }
  // SAFETY: `clock_gettime` returned zero, so `tp` is initialized.
  let tp = unsafe { tp.assume_init() };
  let sec = u64::try_from(tp.tv_sec).ok()?;
  let nsec = u64::try_from(tp.tv_nsec).ok()?;
  sec.checked_mul(1_000_000_000)?.checked_add(nsec)
}

/// Times one round on the thread CPU clock where the platform exposes it.
///
/// Metering is CPU work, so an idle core makes wall and CPU time equal while a
/// busy host only stretches the wall clock. Measuring CPU time keeps a
/// sub-percent difference from being swamped by scheduling noise.
fn measure(body: &mut impl FnMut() -> Result<()>) -> Result<Duration> {
  #[cfg(any(target_os = "linux", target_os = "macos"))]
  if let Some(begin) = cpu_ns().filter(|&ns| ns != 0) {
    body()?;
    return Ok(Duration::from_nanos(
      cpu_ns().unwrap_or(begin).saturating_sub(begin),
    ));
  }
  let begin = Instant::now();
  body()?;
  Ok(begin.elapsed())
}

/// Rows encoded per request, mirroring a bulk projected batch.
const ROW_PER_REQUEST: usize = 4_096;
/// Requests per timed metering sample; four requests exercise one commit.
const METER_REQUEST_CNT: usize = 4;
/// Un-timed warmup rounds executed in both orders before sampling.
const METER_WARMUP_CNT: usize = 2;
/// Interleaved on/off samples per metering measurement.
const METER_SAMPLE_CNT: usize = 32;
/// Requests between two usage-bucket commits.
const COMMIT_PERIOD: usize = 4;

/// Encodes one realistic three-column row in Row Format v2, the same tuple
/// encoder a point-get execution path runs after decoding a value. This gives
/// the metering comparison a real hot path instead of an empty loop.
#[inline]
fn request_work(index: usize) -> Result<usize> {
  let mut total = 0_usize;
  for offset in 0..ROW_PER_REQUEST {
    let row = [
      (ColId::new(1), OwnedDatum::Int8((index + offset) as i64)),
      (
        ColId::new(2),
        OwnedDatum::Text(LocalHipStr::from("org-000a")),
      ),
      (
        ColId::new(3),
        OwnedDatum::Text(LocalHipStr::from("payload")),
      ),
    ];
    let raw = encode_row(&row, RowKeyAad::new(KeyspaceId::default(), b"idle"))?;
    total = total.saturating_add(raw.len());
  }
  Ok(total)
}

/// One metering hot path.
fn metering_loop(is_on: bool, iter_cnt: usize) -> Result<()> {
  let mut accumulator = UsageAccumulator::new();
  let usage = UsageDelta {
    read_row_cnt: 1,
    processed_key_cnt: 3,
    processed_byte_cnt: 4_096,
    write_byte_cnt: 128,
  };
  let org = OrgId::new(1);
  let db = DatabaseId::new(1);
  for index in 0..iter_cnt {
    black_box(request_work(index)?);
    if is_on {
      accumulator.record_usage(usage, None);
      if index % COMMIT_PERIOD == 0 {
        black_box(accumulator.commit(org, db));
      }
    }
  }
  black_box(accumulator.bucket_cnt());
  Ok(())
}

/// Real slab metadata per parked connection after page rounding.
fn meta_byte_per_conn(page_cnt: usize, parked_cnt: usize) -> f64 {
  if parked_cnt == 0 {
    return 0.0;
  }
  let slot_cnt = page_cnt.saturating_mul(PAGE_SLOT_CNT);
  (slot_cnt.saturating_mul(IDLE_SLOT_META_BYTE)) as f64 / parked_cnt as f64
}

/// RSS growth between two snapshots, or `None` when sampling is unavailable.
#[must_use]
pub fn rss_delta(start: Option<usize>, end: Option<usize>) -> Option<usize> {
  start.zip(end).map(|(start, end)| end.saturating_sub(start))
}

/// RSS released between a peak sample and a later sample, or `None` when
/// either snapshot is missing.
///
/// Saturates at zero so a process that retained or grew memory reports `Some(0)`
/// instead of wrapping, while keeping missing samples as `None`.
#[must_use]
pub fn rss_reclaim_delta(peak_byte: Option<usize>, after_byte: Option<usize>) -> Option<usize> {
  peak_byte
    .zip(after_byte)
    .map(|(deep, after)| rss_reclaim_byte(deep, after))
}

/// RSS released between a peak sample and a later sample.
///
/// Saturates at zero so a process that retained or grew memory reports no
/// reclaim instead of wrapping into a huge positive delta.
#[must_use]
pub fn rss_reclaim_byte(peak_byte: usize, after_byte: usize) -> usize {
  peak_byte.saturating_sub(after_byte)
}

#[derive(Clone, Copy)]
enum IdleDriver {
  Real {
    with_reclaim: bool,
    enforce_limit: bool,
  },
  #[cfg(feature = "idle-mock")]
  Mock,
}

/// Runs the real-socket idle-memory and metering dimension under `real_pool_limit()`.
///
/// # Errors
///
/// Returns an idle driver, capacity-limit, or histogram failure.
pub fn run(report: &mut BenchReport, scale: Scale) -> Result<IdleOut> {
  run_with_driver(
    report,
    scale,
    IdleDriver::Real {
      with_reclaim: true,
      enforce_limit: true,
    },
  )
}

/// Runs the real-socket idle-memory dimension without `reclaim_idle` (control baseline).
///
/// # Errors
///
/// Returns an idle driver, capacity-limit, or histogram failure.
pub fn run_no_reclaim(report: &mut BenchReport, scale: Scale) -> Result<IdleOut> {
  run_with_driver(
    report,
    scale,
    IdleDriver::Real {
      with_reclaim: false,
      enforce_limit: true,
    },
  )
}

/// Runs real `IdleConnPool` sockets at `scale.idle_conn_cnt`, bypassing the soft 20k limit.
///
/// # Errors
///
/// Returns an idle driver, FD preflight, or histogram failure.
pub fn run_real_explicit(report: &mut BenchReport, scale: Scale) -> Result<IdleOut> {
  run_with_driver(
    report,
    scale,
    IdleDriver::Real {
      with_reclaim: true,
      enforce_limit: false,
    },
  )
}

/// Runs the deterministic mock UDS dehydration path explicitly (`mock_uds`).
///
/// # Errors
///
/// Returns a mock driver or histogram failure.
#[cfg(feature = "idle-mock")]
pub fn run_mock_explicit(report: &mut BenchReport, scale: Scale) -> Result<IdleOut> {
  run_with_driver(report, scale, IdleDriver::Mock)
}

fn run_with_driver(report: &mut BenchReport, scale: Scale, driver: IdleDriver) -> Result<IdleOut> {
  let (
    PoolOut {
      parked_cnt,
      page_cnt,
      park,
      wake,
      reclaimed_page_cnt,
      reclaim,
      empty,
      rss_base_byte,
      rss_hot_byte,
      rss_deep_byte,
      rss_wake_byte,
      rss_after_byte,
    },
    is_mock,
    driver_mode,
  ) = match driver {
    IdleDriver::Real {
      with_reclaim,
      enforce_limit,
    } => {
      let limit = idle_pool::real_pool_limit();
      if enforce_limit && scale.idle_conn_cnt > limit {
        return Err(Error::Idle(format!(
          "idle_conn_cnt {} exceeds real_pool_limit ({limit}); set ANYDB_BENCH_REAL_POOL_LIMIT or pass --idle-real / run_mock_explicit",
          scale.idle_conn_cnt
        )));
      }
      let out = if with_reclaim {
        idle_pool::run_real(scale.idle_conn_cnt)?
      } else {
        idle_pool::run_real_no_reclaim(scale.idle_conn_cnt)?
      };
      (out, false, "real_loopback")
    }
    #[cfg(feature = "idle-mock")]
    IdleDriver::Mock => (idle_pool::run_mock(scale.idle_conn_cnt)?, true, "mock_uds"),
  };

  let slot_meta_byte = IDLE_SLOT_META_BYTE;
  let idle_slot_byte = idle_pool::slot_byte();
  let real_idle_conn_byte = size_of::<PgIdleSession>();
  let meta_byte_per_conn = meta_byte_per_conn(page_cnt, parked_cnt);
  let rss_hot_delta_byte = rss_delta(rss_base_byte, rss_hot_byte);
  let rss_hot_byte_per_conn = rss_hot_delta_byte.map(|delta| {
    if parked_cnt == 0 {
      0.0
    } else {
      delta as f64 / parked_cnt as f64
    }
  });
  let rss_deep_delta_byte = rss_delta(rss_hot_byte, rss_deep_byte);
  let rss_reclaim_delta_byte = rss_reclaim_delta(rss_deep_byte, rss_after_byte);

  let meter_stat = timed_pair(
    || metering_loop(true, METER_REQUEST_CNT),
    || metering_loop(false, METER_REQUEST_CNT),
  )?;
  let meter_on = meter_stat.on_median;
  let meter_off = meter_stat.off_median;
  let meter_overhead = meter_stat.median_overhead;

  let deep_page_byte = page_byte();
  let reclaim_page_per_s = if reclaim.is_zero() {
    0.0
  } else {
    reclaimed_page_cnt as f64 * 1_000_000_000.0 / reclaim.as_nanos() as f64
  };
  report.push(DIM, "parked_cnt", parked_cnt as f64, "conn", String::new());
  report.push(
    DIM,
    "idle_is_mock",
    if is_mock { 1.0 } else { 0.0 },
    "bool",
    driver_mode,
  );
  report.push(
    DIM,
    "slab_page_cnt",
    page_cnt as f64,
    "page",
    "64 slots per page",
  );
  report.push(
    DIM,
    "tier1_slot_meta_byte",
    slot_meta_byte as f64,
    "B",
    "IDLE_SLOT_META_BYTE",
  );
  report.push(
    DIM,
    "tier2a_page_byte",
    deep_page_byte as f64,
    "B",
    "cold page granule per deep overlay",
  );
  report.push(
    DIM,
    "meta_byte_per_conn",
    meta_byte_per_conn,
    "B/conn",
    "real slab page rounding of IDLE_SLOT_META_BYTE",
  );
  report.push(DIM, "park_p50", park.p50_us, "us", "park into idle set");
  report.push(DIM, "park_p99", park.p99_us, "us", String::new());
  report.push(
    DIM,
    "wake_p50",
    wake.p50_us,
    "us",
    "cold-to-hot unpark and metadata handoff",
  );
  report.push(DIM, "wake_p99", wake.p99_us, "us", "target < 1 ms");
  report.push(
    DIM,
    "reclaim_ns",
    reclaim.as_nanos() as f64,
    "ns",
    "1 Hz page reclamation pass",
  );
  report.push(
    DIM,
    "reclaim_page_per_s",
    reclaim_page_per_s,
    "page/s",
    "pages released per second",
  );
  report.push(
    DIM,
    "reclaimed_page_cnt",
    reclaimed_page_cnt as f64,
    "page",
    "after every connection closed",
  );
  report.push(
    DIM,
    "rss_hot_delta_byte",
    rss_hot_delta_byte.map_or(f64::NAN, |byte| byte as f64),
    "B",
    if rss_hot_delta_byte.is_some() {
      "sampled process RSS growth while Tier 1 slots are parked"
    } else {
      "process RSS sampling unavailable on this platform"
    },
  );
  report.push(
    DIM,
    "rss_hot_byte_per_conn",
    rss_hot_byte_per_conn.unwrap_or(f64::NAN),
    "B/conn",
    if rss_hot_byte_per_conn.is_some() {
      "sampled RSS growth per parked connection"
    } else {
      "process RSS sampling unavailable on this platform"
    },
  );
  report.push(
    DIM,
    "rss_deep_delta_byte",
    rss_deep_delta_byte.map_or(f64::NAN, |byte| byte as f64),
    "B",
    if rss_deep_delta_byte.is_some() {
      "sampled RSS growth from Tier 2A page arenas"
    } else {
      "process RSS sampling unavailable on this platform"
    },
  );
  let rss_wake_reclaim_byte = rss_reclaim_delta(rss_wake_byte, rss_after_byte);
  report.push(
    DIM,
    "rss_wake_reclaim_byte",
    rss_wake_reclaim_byte.map_or(f64::NAN, |byte| byte as f64),
    "B",
    if rss_wake_reclaim_byte.is_some() {
      "sampled RSS released across reclaim_idle after wake"
    } else {
      "process RSS sampling unavailable on this platform"
    },
  );
  report.push(
    DIM,
    "rss_reclaim_delta_byte",
    rss_reclaim_delta_byte.map_or(f64::NAN, |byte| byte as f64),
    "B",
    if rss_reclaim_delta_byte.is_some() {
      "sampled RSS released after wake and reclamation"
    } else {
      "process RSS sampling unavailable on this platform"
    },
  );
  report.push(
    DIM,
    "meter_on_ns",
    meter_on.as_nanos() as f64,
    "ns",
    "median UsageAccumulator enabled over a 4096-row tuple batch",
  );
  report.push(
    DIM,
    "meter_off_ns",
    meter_off.as_nanos() as f64,
    "ns",
    "median metering disabled over the same tuple batch",
  );
  report.push(
    DIM,
    "meter_overhead",
    meter_overhead,
    "ratio",
    "median overhead across interleaved rounds (target < 1%; negative = sampling noise below resolution)",
  );
  report.push(
    DIM,
    "meter_on_mean_ns",
    meter_stat.on_mean.as_nanos() as f64,
    "ns",
    "mean UsageAccumulator enabled over interleaved rounds",
  );
  report.push(
    DIM,
    "meter_off_mean_ns",
    meter_stat.off_mean.as_nanos() as f64,
    "ns",
    "mean metering disabled over interleaved rounds",
  );
  report.push(
    DIM,
    "meter_overhead_mean",
    meter_stat.mean_overhead,
    "ratio",
    "mean overhead across interleaved rounds",
  );
  report.push(
    DIM,
    "idle_slot_byte",
    idle_slot_byte as f64,
    "B",
    "sizeof(anydb_net::IdleSlot<BenchSession>)",
  );
  report.push(
    DIM,
    "idle_conn_slot_byte",
    real_idle_conn_byte as f64,
    "B",
    "sizeof(anydb_pg_server::PgIdleSession)",
  );

  report.push_ablation_baseline(AblationSpec {
    dimension: DIM,
    variant: "metering_off",
    metric: "elapsed_ns",
    value: meter_off.as_nanos() as f64,
    unit: "ns",
    baseline: meter_off.as_nanos() as f64,
    note: "baseline over the tuple encode hot path",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "metering_on",
    metric: "elapsed_ns",
    value: meter_on.as_nanos() as f64,
    unit: "ns",
    baseline: meter_off.as_nanos() as f64,
    note: "usage accumulator",
  });

  report.check(
    "idle_slot_meta_budget",
    slot_meta_byte <= SLOT_META_LIMIT_BYTE,
    format!("{slot_meta_byte} B <= {SLOT_META_LIMIT_BYTE} B"),
  );
  report.check(
    "idle_meta_budget",
    meta_byte_per_conn <= SLOT_META_LIMIT_BYTE as f64 && real_idle_conn_byte <= META_LIMIT_BYTE,
    format!(
      "{meta_byte_per_conn} B/conn <= {SLOT_META_LIMIT_BYTE} B (PgIdleSession {real_idle_conn_byte} B)"
    ),
  );
  report.check(
    "idle_wake_p99",
    wake.count == parked_cnt as u64 && wake.p99_us <= WAKE_P99_LIMIT_US,
    format!(
      "{} wakes, p99 {:.3} us <= {WAKE_P99_LIMIT_US} us",
      wake.count, wake.p99_us
    ),
  );
  report.check(
    "idle_reclaim_pages",
    empty && reclaimed_page_cnt > 0 && !reclaim.is_zero(),
    format!(
      "reclaimed {reclaimed_page_cnt} pages in {} ns",
      reclaim.as_nanos()
    ),
  );
  report.check(
    "idle_reclaim_tick_budget",
    reclaim < RECLAIM_TICK,
    format!(
      "{} us < {} us per 1 Hz tick",
      reclaim.as_micros(),
      RECLAIM_TICK.as_micros()
    ),
  );
  let rss_expected = cfg!(any(target_os = "linux", target_os = "macos"));
  let rss_all_sampled = rss_base_byte.is_some()
    && rss_hot_byte.is_some()
    && rss_deep_byte.is_some()
    && rss_wake_byte.is_some()
    && rss_after_byte.is_some();
  report.check(
    "idle_rss_sampled",
    !rss_expected || rss_all_sampled,
    format!(
      "RSS samples: base {rss_base_byte:?}, hot {rss_hot_byte:?}, deep {rss_deep_byte:?}, wake {rss_wake_byte:?}, after {rss_after_byte:?}"
    ),
  );
  report.check(
    "idle_rss_reclaim",
    match rss_reclaim_delta_byte {
      Some(released) => released > 0,
      None => !rss_expected,
    },
    format!(
      "released {rss_reclaim_delta_byte:?} B: deep {rss_deep_byte:?} -> after {rss_after_byte:?}"
    ),
  );
  report.check(
    "metering_overhead",
    meter_overhead < METER_LIMIT,
    format!(
      "median {:.4}%, mean {:.4}% < {:.0}% ({} interleaved rounds)",
      meter_overhead * 100.0,
      meter_stat.mean_overhead * 100.0,
      METER_LIMIT * 100.0,
      meter_stat.sample_cnt
    ),
  );

  Ok(IdleOut {
    is_mock,
    driver_mode,
    park,
    wake,
    parked_cnt,
    page_cnt,
    slot_meta_byte,
    deep_page_byte,
    meta_byte_per_conn,
    reclaimed_page_cnt,
    reclaim,
    rss_base_byte,
    rss_hot_byte,
    rss_deep_byte,
    rss_wake_byte,
    rss_after_byte,
    rss_hot_delta_byte,
    rss_hot_byte_per_conn,
    rss_deep_delta_byte,
    rss_reclaim_delta_byte,
    meter_on,
    meter_off,
    meter_overhead,
    meter_stat,
  })
}
