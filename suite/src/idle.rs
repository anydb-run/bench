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

use core::mem::size_of;
#[cfg(target_os = "linux")]
use std::fs;
use std::{
  hint::black_box,
  time::{Duration, Instant},
};

use anydb_base::{ColId, DatabaseId, OwnedDatum, TenantId};
use anydb_exec::UsageAccumulator;
use anydb_kv::RpcUsage;
use anydb_net::IDLE_SLOT_META_BYTE;
use anydb_pg_server::PgIdleSession;
use anydb_store::encode_row;
use hio::buf::page_byte;
use hio_slab::PAGE_SLOT_CNT;
use hipstr::LocalHipStr;

#[cfg(not(feature = "idle-mock"))]
use crate::error::Error;
use crate::{
  error::Result,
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

/// Idle and metering results.
#[derive(Debug, Clone)]
pub struct IdleOut {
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
  /// Process RSS growth while Tier 1 slots are parked.
  pub rss_hot_delta_byte: usize,
  /// Process RSS growth per parked connection while Tier 1 slots are parked.
  pub rss_hot_byte_per_conn: f64,
  /// Process RSS growth caused by Tier 2A page arenas.
  pub rss_deep_delta_byte: usize,
  /// Process RSS released after wake and reclamation.
  pub rss_reclaim_delta_byte: usize,
  /// Metering-on duration.
  pub meter_on: Duration,
  /// Metering-off duration.
  pub meter_off: Duration,
  /// Relative metering overhead.
  pub meter_overhead: f64,
}

/// Best per-request metering overhead over interleaved balanced on/off samples.
///
/// One un-timed warmup pair primes caches and CPU frequency. The timed samples
/// then alternate their order (half `on`-first, half `off`-first), so monotonic
/// frequency or thermal drift cancels, and the fastest sample of each side
/// estimates the contention-free cost. A busy host or a shared SMT sibling can
/// only make a sample slower, never faster.
fn timed_pair(mut on: impl FnMut(), mut off: impl FnMut()) -> (Duration, Duration) {
  on();
  off();
  let mut on_min = Duration::MAX;
  let mut off_min = Duration::MAX;
  for idx in 0..METER_SAMPLE_CNT {
    let (on_dur, off_dur) = if idx.is_multiple_of(2) {
      let on_dur = measure(&mut on);
      let off_dur = measure(&mut off);
      (on_dur, off_dur)
    } else {
      let off_dur = measure(&mut off);
      let on_dur = measure(&mut on);
      (on_dur, off_dur)
    };
    on_min = on_min.min(on_dur);
    off_min = off_min.min(off_dur);
  }
  let request_cnt = METER_REQUEST_CNT as u32;
  (on_min / request_cnt, off_min / request_cnt)
}

/// Scheduler file exposing the calling thread's consumed CPU time.
#[cfg(target_os = "linux")]
const CPU_STAT_PATH: &str = "/proc/thread-self/schedstat";

/// Reads the calling thread's consumed CPU time in nanoseconds.
///
/// Returns `None` where the scheduler statistics file is missing or disabled,
/// so the caller falls back to the monotonic wall clock.
#[cfg(target_os = "linux")]
fn cpu_ns() -> Option<u64> {
  let raw = fs::read_to_string(CPU_STAT_PATH).ok()?;
  raw.split_whitespace().next()?.parse().ok()
}

/// Times one round on the thread CPU clock where the platform exposes it.
///
/// Metering is CPU work, so an idle core makes wall and CPU time equal while a
/// busy host only stretches the wall clock. Measuring CPU time keeps a
/// sub-percent difference from being swamped by scheduling noise.
fn measure(body: &mut impl FnMut()) -> Duration {
  #[cfg(target_os = "linux")]
  if let Some(begin) = cpu_ns().filter(|&ns| ns != 0) {
    body();
    return Duration::from_nanos(cpu_ns().unwrap_or(begin).saturating_sub(begin));
  }
  let begin = Instant::now();
  body();
  begin.elapsed()
}

/// Rows encoded per request, mirroring a bulk projected batch.
const ROW_PER_REQUEST: usize = 4_096;
/// Requests per timed metering sample; four requests exercise one commit.
const METER_REQUEST_CNT: usize = 4;
/// Interleaved on/off samples per metering measurement.
const METER_SAMPLE_CNT: usize = 32;
/// Requests between two usage-bucket commits.
const COMMIT_PERIOD: usize = 4;

/// Encodes one realistic three-column row in Row Format v2, the same tuple
/// encoder a point-get execution path runs after decoding a value. This gives
/// the metering comparison a real hot path instead of an empty loop.
#[inline]
fn request_work(index: usize) -> usize {
  let mut total = 0_usize;
  for offset in 0..ROW_PER_REQUEST {
    let row = [
      (ColId::new(1), OwnedDatum::Int8((index + offset) as i64)),
      (
        ColId::new(2),
        OwnedDatum::Text(LocalHipStr::from("tenant-a")),
      ),
      (
        ColId::new(3),
        OwnedDatum::Text(LocalHipStr::from("payload")),
      ),
    ];
    total = total.saturating_add(encode_row(&row).map_or(0, |raw| raw.len()));
  }
  total
}

/// One metering hot path.
fn metering_loop(is_on: bool, iter_cnt: usize) {
  let mut accumulator = UsageAccumulator::new();
  let usage = RpcUsage {
    tikv_cpu_ns: 1_234,
    processed_key_cnt: 3,
    processed_byte_cnt: 4_096,
    write_byte_cnt: 128,
  };
  let tenant = TenantId::new(1);
  let db = DatabaseId::new(1);
  for index in 0..iter_cnt {
    black_box(request_work(index));
    if is_on {
      accumulator.record_sql_cpu(1);
      accumulator.record_rpc(usage, None);
      if index % COMMIT_PERIOD == 0 {
        black_box(accumulator.commit(tenant, db));
      }
    }
  }
  black_box(accumulator.bucket_cnt());
}

/// Real slab metadata per parked connection after page rounding.
fn meta_byte_per_conn(page_cnt: usize, parked_cnt: usize) -> f64 {
  if parked_cnt == 0 {
    return 0.0;
  }
  let slot_cnt = page_cnt.saturating_mul(PAGE_SLOT_CNT);
  (slot_cnt.saturating_mul(IDLE_SLOT_META_BYTE)) as f64 / parked_cnt as f64
}

/// RSS growth between two snapshots, or zero when sampling is unavailable.
fn rss_delta(start: Option<usize>, end: Option<usize>) -> usize {
  start
    .zip(end)
    .map_or(0, |(start, end)| end.saturating_sub(start))
}

/// RSS released between a peak sample and a later sample.
///
/// Saturates at zero so a process that retained or grew memory reports no
/// reclaim instead of wrapping into a huge positive delta.
#[must_use]
pub fn rss_reclaim_byte(peak_byte: usize, after_byte: usize) -> usize {
  peak_byte.saturating_sub(after_byte)
}

/// Runs the idle-memory and metering dimension.
///
/// # Errors
///
/// Returns an idle driver or histogram failure.
pub fn run(report: &mut BenchReport, scale: Scale) -> Result<IdleOut> {
  let PoolOut {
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
    rss_after_byte,
  } = if scale.idle_conn_cnt <= idle_pool::REAL_POOL_LIMIT {
    idle_pool::run_real(scale.idle_conn_cnt)?
  } else {
    #[cfg(feature = "idle-mock")]
    {
      idle_pool::run_mock(scale.idle_conn_cnt)?
    }
    #[cfg(not(feature = "idle-mock"))]
    {
      return Err(Error::Idle(String::from(
        "million-connection idle bench requires the idle-mock feature",
      )));
    }
  };

  let slot_meta_byte = IDLE_SLOT_META_BYTE;
  let idle_slot_byte = idle_pool::slot_byte();
  let real_idle_conn_byte = size_of::<PgIdleSession>();
  let meta_byte_per_conn = meta_byte_per_conn(page_cnt, parked_cnt);
  let rss_hot_delta_byte = rss_delta(rss_base_byte, rss_hot_byte);
  let rss_hot_byte_per_conn = if parked_cnt == 0 {
    0.0
  } else {
    rss_hot_delta_byte as f64 / parked_cnt as f64
  };
  let rss_deep_delta_byte = rss_delta(rss_hot_byte, rss_deep_byte);
  let rss_reclaim_delta_byte = rss_deep_byte
    .zip(rss_after_byte)
    .map_or(0, |(deep, after)| rss_reclaim_byte(deep, after));

  let (meter_on, meter_off) = timed_pair(
    || metering_loop(true, METER_REQUEST_CNT),
    || metering_loop(false, METER_REQUEST_CNT),
  );
  let meter_overhead = if meter_off.as_nanos() == 0 {
    0.0
  } else {
    ((meter_on.as_nanos() as f64 - meter_off.as_nanos() as f64) / meter_off.as_nanos() as f64)
      .max(0.0)
  };

  let deep_page_byte = page_byte();
  let reclaim_page_per_s = if reclaim.is_zero() {
    0.0
  } else {
    reclaimed_page_cnt as f64 * 1_000_000_000.0 / reclaim.as_nanos() as f64
  };
  report.push(DIM, "parked_cnt", parked_cnt as f64, "conn", String::new());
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
    rss_hot_delta_byte as f64,
    "B",
    "sampled process RSS growth while Tier 1 slots are parked",
  );
  report.push(
    DIM,
    "rss_hot_byte_per_conn",
    rss_hot_byte_per_conn,
    "B/conn",
    "sampled RSS growth per parked connection",
  );
  report.push(
    DIM,
    "rss_deep_delta_byte",
    rss_deep_delta_byte as f64,
    "B",
    "sampled RSS growth from Tier 2A page arenas",
  );
  report.push(
    DIM,
    "rss_reclaim_delta_byte",
    rss_reclaim_delta_byte as f64,
    "B",
    "sampled RSS released after wake and reclamation",
  );
  report.push(
    DIM,
    "meter_on_ns",
    meter_on.as_nanos() as f64,
    "ns",
    "UsageAccumulator enabled over a 4096-row tuple batch",
  );
  report.push(
    DIM,
    "meter_off_ns",
    meter_off.as_nanos() as f64,
    "ns",
    "metering disabled over the same tuple batch",
  );
  report.push(
    DIM,
    "meter_overhead",
    meter_overhead,
    "ratio",
    "target < 1%",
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

  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "metering_off",
    metric: "elapsed_ns",
    value: meter_off.as_nanos() as f64,
    unit: "ns",
    baseline: meter_off.as_nanos() as f64,
    note: "baseline over the tuple encode hot path",
  });
  report.push_ablation(AblationSpec {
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
  report.check(
    "idle_rss_sampled",
    !cfg!(target_os = "linux") || rss_base_byte.is_some(),
    format!(
      "RSS samples: base {rss_base_byte:?}, hot {rss_hot_byte:?}, deep {rss_deep_byte:?}, after {rss_after_byte:?}"
    ),
  );
  report.check(
    "idle_rss_reclaim",
    rss_deep_byte
      .zip(rss_after_byte)
      .is_none_or(|(deep, after)| rss_reclaim_byte(deep, after) > 0),
    format!(
      "released {rss_reclaim_delta_byte} B: deep {rss_deep_byte:?} -> after {rss_after_byte:?}"
    ),
  );
  report.check(
    "metering_overhead",
    meter_overhead < METER_LIMIT,
    format!(
      "{:.4}% < {:.0}%",
      meter_overhead * 100.0,
      METER_LIMIT * 100.0
    ),
  );

  Ok(IdleOut {
    park,
    wake,
    parked_cnt,
    page_cnt,
    slot_meta_byte,
    deep_page_byte,
    meta_byte_per_conn,
    reclaimed_page_cnt,
    reclaim,
    rss_hot_delta_byte,
    rss_hot_byte_per_conn,
    rss_deep_delta_byte,
    rss_reclaim_delta_byte,
    meter_on,
    meter_off,
    meter_overhead,
  })
}
