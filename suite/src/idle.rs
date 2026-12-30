//! Parked idle-connection memory and usage-metering overhead.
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
  idle_remote::{RemoteIdleCfg, RemoteIdleOut, run_remote},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};
pub const DIM: &str = "idle";
pub const META_LIMIT_BYTE: usize = 256;
pub const SLOT_META_LIMIT_BYTE: usize = 112;
pub const WAKE_P99_LIMIT_US: f64 = 1_000.0;
pub const RECLAIM_TICK: Duration = Duration::from_secs(1);
pub const METER_LIMIT: f64 = 0.01;
#[derive(Debug, Clone, Copy, Default)]
pub struct MeterStat {
  pub sample_cnt: usize,
  pub on_median: Duration,
  pub off_median: Duration,
  pub on_mean: Duration,
  pub off_mean: Duration,
  pub median_overhead: f64,
  pub mean_overhead: f64,
}
#[derive(Debug, Clone)]
pub struct IdleOut {
  pub is_mock: bool,
  pub driver_mode: &'static str,
  pub park: LatSummary,
  pub wake: LatSummary,
  pub geo_wake: LatSummary,
  pub uniform_burst: LatSummary,
  pub concentrated_burst: LatSummary,
  pub disconnect_closed_cnt: usize,
  pub disconnect_reclaimed_page_cnt: usize,
  pub parked_cnt: usize,
  pub page_cnt: usize,
  pub slot_meta_byte: usize,
  pub deep_page_byte: usize,
  pub meta_byte_per_conn: f64,
  pub reclaimed_page_cnt: usize,
  pub reclaim: Duration,
  pub rss_base_byte: Option<usize>,
  pub rss_hot_byte: Option<usize>,
  pub rss_deep_byte: Option<usize>,
  pub rss_wake_byte: Option<usize>,
  pub rss_after_byte: Option<usize>,
  pub rss_hot_delta_byte: Option<usize>,
  pub rss_hot_byte_per_conn: Option<f64>,
  pub rss_deep_delta_byte: Option<usize>,
  pub rss_reclaim_delta_byte: Option<usize>,
  pub rss_deep_byte_per_conn: Option<f64>,
  pub rss_after_byte_per_conn: Option<f64>,
  pub meter_on: Duration,
  pub meter_off: Duration,
  pub meter_overhead: f64,
  pub meter_stat: MeterStat,
}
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
fn relative_overhead(on: Duration, off: Duration) -> f64 {
  if off.is_zero() {
    0.0
  } else {
    (on.as_nanos() as f64 - off.as_nanos() as f64) / off.as_nanos() as f64
  }
}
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
#[cfg(target_os = "linux")]
const CPU_STAT_PATH: &str = "/proc/thread-self/schedstat";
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
#[cfg(target_os = "linux")]
fn cpu_ns() -> Option<u64> {
  let raw = fs::read_to_string(CPU_STAT_PATH).ok()?;
  raw.split_whitespace().next()?.parse().ok()
}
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
const ROW_PER_REQUEST: usize = 4_096;
const METER_REQUEST_CNT: usize = 4;
const METER_WARMUP_CNT: usize = 2;
const METER_SAMPLE_CNT: usize = 32;
const COMMIT_PERIOD: usize = 4;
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
fn meta_byte_per_conn(page_cnt: usize, parked_cnt: usize) -> f64 {
  if parked_cnt == 0 {
    return 0.0;
  }
  let slot_cnt = page_cnt.saturating_mul(PAGE_SLOT_CNT);
  (slot_cnt.saturating_mul(IDLE_SLOT_META_BYTE)) as f64 / parked_cnt as f64
}
#[must_use]
pub fn rss_delta(start: Option<usize>, end: Option<usize>) -> Option<usize> {
  start.zip(end).map(|(start, end)| end.saturating_sub(start))
}
#[must_use]
pub fn rss_reclaim_delta(peak_byte: Option<usize>, after_byte: Option<usize>) -> Option<usize> {
  peak_byte
    .zip(after_byte)
    .map(|(deep, after)| rss_reclaim_byte(deep, after))
}
#[must_use]
pub fn rss_reclaim_byte(peak_byte: usize, after_byte: usize) -> usize {
  peak_byte.saturating_sub(after_byte)
}
const RSS_UNAVAILABLE_NOTE: &str = "process RSS sampling unavailable";
fn push_metric(
  report: &mut BenchReport,
  metric: &'static str,
  value: f64,
  unit: &'static str,
  note: &'static str,
) {
  report.push(DIM, metric, value, unit, note);
}
pub fn push_lat_pair(
  report: &mut BenchReport,
  p50_metric: &'static str,
  p99_metric: &'static str,
  summary: LatSummary,
  note: &'static str,
) {
  push_metric(report, p50_metric, summary.p50_us, "us", note);
  push_metric(report, p99_metric, summary.p99_us, "us", "");
}
pub fn push_rss_metric(
  report: &mut BenchReport,
  metric: &'static str,
  value: Option<f64>,
  unit: &'static str,
  note: &'static str,
) {
  let note = if value.is_some() {
    note
  } else {
    RSS_UNAVAILABLE_NOTE
  };
  push_metric(report, metric, value.unwrap_or(f64::NAN), unit, note);
}
fn rss_per_conn(sample: Option<usize>, parked_cnt: usize) -> Option<f64> {
  sample.map(|byte| byte as f64 / parked_cnt.max(1) as f64)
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
      geo_wake,
      uniform_burst,
      concentrated_burst,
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
    },
    is_mock,
    driver_mode,
  ) = match driver {
    IdleDriver::Real {
      with_reclaim,
      enforce_limit,
    } => {
      let limit = idle_pool::parse_real_pool_limit()?;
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
  let rss_hot_byte_per_conn = rss_per_conn(rss_hot_delta_byte, parked_cnt);
  let rss_deep_delta_byte = rss_delta(rss_hot_byte, rss_deep_byte);
  let rss_reclaim_delta_byte = rss_reclaim_delta(rss_deep_byte, rss_after_byte);
  let rss_deep_byte_per_conn = rss_per_conn(rss_deep_byte, parked_cnt);
  let rss_after_byte_per_conn = rss_per_conn(rss_after_byte, parked_cnt);
  let rss_wake_reclaim_byte = rss_reclaim_delta(rss_wake_byte, rss_after_byte);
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
  push_metric(report, "parked_cnt", parked_cnt as f64, "conn", "");
  let mock_val = if is_mock { 1.0 } else { 0.0 };
  push_metric(report, "idle_is_mock", mock_val, "bool", driver_mode);
  push_metric(report, "slab_page_cnt", page_cnt as f64, "page", "page");
  push_metric(
    report,
    "tier1_slot_meta_byte",
    slot_meta_byte as f64,
    "B",
    "slot",
  );
  push_metric(
    report,
    "tier2a_page_byte",
    deep_page_byte as f64,
    "B",
    "page",
  );
  push_metric(
    report,
    "meta_byte_per_conn",
    meta_byte_per_conn,
    "B/conn",
    "meta",
  );
  push_lat_pair(report, "park_p50", "park_p99", park, "park");
  push_lat_pair(report, "wake_p50", "wake_p99", wake, "wake p99 < 1 ms");
  push_lat_pair(
    report,
    "geo_wake_p50",
    "geo_wake_p99",
    geo_wake,
    "geometric wave",
  );
  push_metric(
    report,
    "uniform_burst_p99",
    uniform_burst.p99_us,
    "us",
    "uniform burst",
  );
  let conc_p99 = concentrated_burst.p99_us;
  push_metric(
    report,
    "concentrated_burst_p99",
    conc_p99,
    "us",
    "concentrated",
  );
  let closed_cnt = disconnect_closed_cnt as f64;
  push_metric(
    report,
    "disconnect_closed_cnt",
    closed_cnt,
    "conn",
    "closed",
  );
  let drp_cnt = disconnect_reclaimed_page_cnt as f64;
  push_metric(
    report,
    "disconnect_reclaimed_page_cnt",
    drp_cnt,
    "page",
    "page",
  );
  push_metric(
    report,
    "reclaim_ns",
    reclaim.as_nanos() as f64,
    "ns",
    "reclaim",
  );
  push_metric(
    report,
    "reclaim_page_per_s",
    reclaim_page_per_s,
    "page/s",
    "p/s",
  );
  let rec_cnt = reclaimed_page_cnt as f64;
  push_metric(report, "reclaimed_page_cnt", rec_cnt, "page", "reclaim");
  let hot_delta = rss_hot_delta_byte.map(|byte| byte as f64);
  push_rss_metric(report, "rss_hot_delta_byte", hot_delta, "B", "hot delta");
  push_rss_metric(
    report,
    "rss_hot_byte_per_conn",
    rss_hot_byte_per_conn,
    "B/conn",
    "hot",
  );
  let deep_delta = rss_deep_delta_byte.map(|byte| byte as f64);
  push_rss_metric(report, "rss_deep_delta_byte", deep_delta, "B", "deep delta");
  push_rss_metric(
    report,
    "rss_deep_byte_per_conn",
    rss_deep_byte_per_conn,
    "B/conn",
    "deep",
  );
  let wake_rec = rss_wake_reclaim_byte.map(|byte| byte as f64);
  push_rss_metric(
    report,
    "rss_wake_reclaim_byte",
    wake_rec,
    "B",
    "wake reclaim",
  );
  let rec_delta = rss_reclaim_delta_byte.map(|byte| byte as f64);
  push_rss_metric(report, "rss_reclaim_delta_byte", rec_delta, "B", "reclaim");
  push_rss_metric(
    report,
    "rss_after_byte_per_conn",
    rss_after_byte_per_conn,
    "B/conn",
    "after",
  );
  let on_ns = meter_on.as_nanos() as f64;
  let off_ns = meter_off.as_nanos() as f64;
  push_metric(report, "meter_on_ns", on_ns, "ns", "meter on");
  push_metric(report, "meter_off_ns", off_ns, "ns", "meter off");
  push_metric(
    report,
    "meter_overhead",
    meter_overhead,
    "ratio",
    "overhead",
  );
  let on_mean = meter_stat.on_mean.as_nanos() as f64;
  let off_mean = meter_stat.off_mean.as_nanos() as f64;
  push_metric(report, "meter_on_mean_ns", on_mean, "ns", "meter on mean");
  push_metric(
    report,
    "meter_off_mean_ns",
    off_mean,
    "ns",
    "meter off mean",
  );
  push_metric(
    report,
    "meter_overhead_mean",
    meter_stat.mean_overhead,
    "ratio",
    "mean",
  );
  push_metric(report, "idle_slot_byte", idle_slot_byte as f64, "B", "slot");
  let conn_slot = real_idle_conn_byte as f64;
  push_metric(report, "idle_conn_slot_byte", conn_slot, "B", "conn slot");
  report.push_ablation_baseline(AblationSpec {
    dimension: DIM,
    variant: "metering_off",
    metric: "elapsed_ns",
    value: off_ns,
    unit: "ns",
    baseline: off_ns,
    note: "baseline over the tuple encode hot path",
  });
  report.push_ablation_variant(AblationSpec {
    dimension: DIM,
    variant: "metering_on",
    metric: "elapsed_ns",
    value: on_ns,
    unit: "ns",
    baseline: off_ns,
    note: "usage accumulator",
  });
  report.check(
    "idle_slot_meta_budget",
    slot_meta_byte <= SLOT_META_LIMIT_BYTE,
    format!("{slot_meta_byte} B <= {SLOT_META_LIMIT_BYTE} B"),
  );
  let meta_ok = meta_byte_per_conn <= SLOT_META_LIMIT_BYTE as f64;
  report.check(
    "idle_meta_budget",
    meta_ok && real_idle_conn_byte <= META_LIMIT_BYTE,
    format!("{meta_byte_per_conn} B/conn, PgIdleSession {real_idle_conn_byte} B"),
  );
  report.check(
    "idle_wake_p99",
    wake.count == parked_cnt as u64 && wake.p99_us <= WAKE_P99_LIMIT_US,
    format!("{} wakes, p99 {:.3} us", wake.count, wake.p99_us),
  );
  report.check(
    "idle_disconnect_slot_release",
    disconnect_closed_cnt > 0,
    format!(
      "{} closed, {disconnect_reclaimed_page_cnt} pages",
      disconnect_closed_cnt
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
      "{} us < {} us",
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
    format!("RSS samples: {rss_base_byte:?} {rss_hot_byte:?} {rss_deep_byte:?} {rss_wake_byte:?} {rss_after_byte:?}"),
  );
  let reclaim_ok = match rss_reclaim_delta_byte {
    Some(released) => released > 0,
    None => !rss_expected,
  };
  report.check(
    "idle_rss_reclaim",
    reclaim_ok,
    format!("released {rss_reclaim_delta_byte:?} B"),
  );
  report.check(
    "metering_overhead",
    meter_overhead < METER_LIMIT,
    format!(
      "median {:.4}%, mean {:.4}% < {:.0}%",
      meter_overhead * 100.0,
      meter_stat.mean_overhead * 100.0,
      METER_LIMIT * 100.0
    ),
  );
  Ok(IdleOut {
    is_mock,
    driver_mode,
    park,
    wake,
    geo_wake,
    uniform_burst,
    concentrated_burst,
    disconnect_closed_cnt,
    disconnect_reclaimed_page_cnt,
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
    rss_deep_byte_per_conn,
    rss_after_byte_per_conn,
    meter_on,
    meter_off,
    meter_overhead,
    meter_stat,
  })
}

/// Runs the multi-host remote PG v3 idle-connection benchmark against `cfg.target_li`.
pub fn run_remote_explicit(report: &mut BenchReport, cfg: &RemoteIdleCfg) -> Result<RemoteIdleOut> {
  let out = run_remote(cfg)?;
  let round_cnt = out.round_li.len();
  let mut min_established = usize::MAX;
  let mut total_dropped = 0_usize;
  let mut total_wake_ok = 0_usize;
  let mut total_wake_err = 0_usize;
  let mut total_timeout = 0_usize;
  let mut saturated = false;
  for round in &out.round_li {
    min_established = min_established.min(round.established_cnt);
    total_dropped = total_dropped.saturating_add(round.dropped_cnt);
    total_wake_ok = total_wake_ok.saturating_add(round.wake_ok_cnt);
    total_wake_err = total_wake_err.saturating_add(round.wake_err_cnt);
    total_timeout = total_timeout.saturating_add(round.timeout_cnt);
    saturated |= round.generator_saturated;
  }
  if round_cnt == 0 {
    min_established = 0;
  }
  push_metric(report, "remote_round_cnt", round_cnt as f64, "round", "");
  push_metric(
    report,
    "remote_sustain_secs",
    out.sustain.as_secs_f64(),
    "s",
    "hold",
  );
  push_metric(
    report,
    "remote_established_min",
    min_established as f64,
    "conn",
    "min per round",
  );
  push_metric(
    report,
    "remote_dropped_cnt",
    total_dropped as f64,
    "conn",
    "dropped",
  );
  push_metric(
    report,
    "remote_wake_ok_cnt",
    total_wake_ok as f64,
    "conn",
    "SELECT 1 ok",
  );
  push_metric(
    report,
    "remote_wake_err_cnt",
    total_wake_err as f64,
    "conn",
    "wake err",
  );
  push_metric(
    report,
    "remote_timeout_cnt",
    total_timeout as f64,
    "conn",
    "timeout",
  );
  push_metric(
    report,
    "remote_generator_saturated",
    f64::from(saturated),
    "bool",
    "cpu saturation",
  );
  if let Some(last) = out.round_li.last() {
    push_lat_pair(
      report,
      "remote_connect_p50",
      "remote_connect_p99",
      last.connect,
      "connect",
    );
    push_lat_pair(
      report,
      "remote_wake_p50",
      "remote_wake_p99",
      last.wake,
      "wake",
    );
    push_rss_metric(
      report,
      "remote_rss_peak_byte",
      last.rss_peak_byte.map(|b| b as f64),
      "B",
      "peak",
    );
    push_rss_metric(
      report,
      "remote_rss_after_byte",
      last.rss_after_byte.map(|b| b as f64),
      "B",
      "after",
    );
    push_rss_metric(
      report,
      "remote_rss_peak_byte_per_conn",
      last.rss_peak_byte_per_conn,
      "B/conn",
      "peak",
    );
    push_rss_metric(
      report,
      "remote_rss_after_byte_per_conn",
      last.rss_after_byte_per_conn,
      "B/conn",
      "after",
    );
    push_metric(
      report,
      "remote_cpu_util",
      last.cpu_util,
      "core",
      "generator CPU",
    );
  }
  let expected_total_wake = cfg.conn_cnt.saturating_mul(round_cnt);
  report.check(
    "remote_established_all",
    round_cnt > 0 && min_established == cfg.conn_cnt,
    format!(
      "{min_established}/{} conns across {round_cnt} rounds",
      cfg.conn_cnt
    ),
  );
  report.check(
    "remote_zero_drop",
    total_dropped == 0,
    format!("{total_dropped} dropped"),
  );
  report.check(
    "remote_wake_all_ok",
    total_wake_err == 0 && total_wake_ok == expected_total_wake,
    format!("{total_wake_ok}/{expected_total_wake} ok, {total_wake_err} err"),
  );
  report.check(
    "remote_zero_timeout",
    total_timeout == 0,
    format!("{total_timeout} timed out"),
  );
  report.check(
    "remote_generator_not_saturated",
    !saturated,
    format!(
      "saturated={saturated}, last cpu {:.4} core",
      out.round_li.last().map_or(0.0, |round| round.cpu_util)
    ),
  );
  Ok(out)
}
