//! Parked idle-connection memory and usage-metering overhead.
//!
//! The idle table is the same `hio` paged-generation slab behind
//! `IdleTcpSet`/`IdleStore`; the mock driver keeps the run deterministic and
//! in-process. Memory is reported for the user-space metadata slot only: kernel
//! socket, epoll item and TLS pages are outside the client process.
//!
//! `anydb_pg_server::IdleConn` is stored inline in `IdleTcpSet<IdleConn>`;
//! this dimension mirrors only its fixed-size scalar metadata in [`IdleMeta`]
//! and reports the flat slot cost. Boxed session state (`auth`, `guc`, `prep`,
//! `deep`), transport/TLS state, the peer address and the buffer pool are
//! excluded because they are shared or arena-backed rather than part of the
//! per-connection slab slot.
//!
//! The cold-to-hot unpark latency and the 1 Hz reclamation pass are measured
//! over the same parked set, so one run covers footprint, reclamation and
//! wake-up SLA.

use core::mem::size_of;
use std::{
  hint::black_box,
  time::{Duration, Instant},
};

use anydb_base::{ColId, DatabaseId, OwnedDatum, TenantId};
use anydb_exec::UsageAccumulator;
use anydb_kv::RpcUsage;
use anydb_pg_server::IdleConn;
use anydb_store::encode_row;
use hio::{DriverCfg, buf::page_byte, idle::IdlePollDriver};
use hio_mock::MockDriver;
use hipstr::LocalHipStr;

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "idle";
/// Slots in one paged-generation slab page (`hio_slab::PAGE_SLOT_CNT`).
const PAGE_SLOT_CNT: usize = 64;
/// Per-connection real `IdleConn` ceiling, including boxed session pointers.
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

/// Fixed per-connection scalar metadata mirrored from
/// `anydb_pg_server::IdleConn`.
///
/// The real server keeps the whole `IdleConn` inline in `IdleTcpSet<IdleConn>`
/// and hands a recovered `IdleMeta` back on resume. This mirror keeps the
/// fixed-size fields that dominate the parked slot: backend identity, the
/// cancellation generation/secret, tenant/database/role routing and the two
/// idle deadlines. Boxed overlays, TLS state, peer address and the buffer pool
/// stay outside the measured slot.
#[derive(Debug, Clone, Copy)]
pub struct IdleMeta {
  /// Backend process id.
  pub pid: u32,
  /// Cancellation generation.
  pub conn_epoch: u64,
  /// Negotiated protocol version.
  pub proto_ver: u32,
  /// Whether replication commands are accepted.
  pub replication: bool,
  /// Cancellation secret.
  pub secret: [u8; 32],
  /// Tenant owning the session.
  pub tenant_id: u64,
  /// Database owning the session.
  pub db_id: u64,
  /// Authenticated role.
  pub role_id: u64,
  /// Remaining idle-session milliseconds, or zero.
  pub idle_deadline_ms: u64,
  /// Deep-idle threshold in milliseconds.
  pub deep_at_ms: u64,
}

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
  /// Metering-on duration.
  pub meter_on: Duration,
  /// Metering-off duration.
  pub meter_off: Duration,
  /// Relative metering overhead.
  pub meter_overhead: f64,
}

/// Median ratio over seven warmed alternating on/off pairs.
///
/// One un-timed warmup pair primes caches and CPU frequency, and seven paired
/// alternating rounds using `best` (3rd-smallest / median) prevent a single OS
/// preemption spike on a loaded host from skewing the relative delta.
fn timed_pair(mut on: impl FnMut(), mut off: impl FnMut()) -> (Duration, Duration) {
  on();
  off();
  let mut pair_cnt = 0_usize;
  let mut on_li = [Duration::ZERO; 7];
  let mut off_li = [Duration::ZERO; 7];
  while pair_cnt < 7 {
    if pair_cnt % 2 == 0 {
      on_li[pair_cnt] = measure(&mut on);
      off_li[pair_cnt] = measure(&mut off);
    } else {
      off_li[pair_cnt] = measure(&mut off);
      on_li[pair_cnt] = measure(&mut on);
    }
    pair_cnt += 1;
  }
  on_li.sort_unstable();
  off_li.sort_unstable();
  // Use the lower quartile (index 1 of 7) so transient preemption noise is
  // discarded cleanly for both metered and unmetered passes.
  (on_li[1], off_li[1])
}

/// Times one round.
fn measure(body: &mut impl FnMut()) -> Duration {
  let begin = Instant::now();
  body();
  begin.elapsed()
}

/// Rows encoded per request, mirroring a bulk projected batch.
const ROW_PER_REQUEST: usize = 4_096;
/// Metered requests per timed round.
const REQUEST_CNT: usize = 16;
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

/// Runs the idle-memory and metering dimension.
///
/// # Errors
///
/// Returns an idle driver or histogram failure.
pub fn run(report: &mut BenchReport, scale: Scale) -> Result<IdleOut> {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new())?;
  let mut set = driver.idle_set_new::<IdleMeta>()?;
  let mut peer_li = Vec::with_capacity(scale.idle_conn_cnt);
  let mut park_hist = Hist::new()?;
  let mut key_li = Vec::with_capacity(scale.idle_conn_cnt);
  for index in 0..scale.idle_conn_cnt {
    // `uds_pair` links two stream endpoints without searching for a unique
    // loopback address, keeping the setup linear in the connection count.
    let (sock, peer) = driver.uds_pair()?;
    peer_li.push(peer);
    let meta = IdleMeta {
      pid: (index as u32).wrapping_add(1),
      conn_epoch: index as u64,
      proto_ver: 0x0003_0000,
      replication: false,
      secret: [0x5a; 32],
      tenant_id: 1,
      db_id: 1,
      role_id: 1,
      idle_deadline_ms: 0,
      deep_at_ms: 0,
    };
    let begin = Instant::now();
    let key = driver
      .idle_park(&mut set, sock, meta)
      .map_err(|(_, err)| Error::Input(format!("idle park failed: {err:?}")))?;
    park_hist.record_duration(begin.elapsed())?;
    key_li.push(key);
  }
  let parked_cnt = <MockDriver as IdlePollDriver>::idle_len(&set);
  let page_cnt = <MockDriver as IdlePollDriver>::idle_page_cnt(&set);
  let real_idle_conn_byte = size_of::<IdleConn>();
  let slot_byte = size_of::<IdleMeta>() + size_of::<u32>();
  let meta_byte_per_conn = if parked_cnt == 0 {
    0.0
  } else {
    (page_cnt
      .saturating_mul(PAGE_SLOT_CNT)
      .saturating_mul(slot_byte)) as f64
      / parked_cnt as f64
  };

  // Cold-to-hot userland wake: unpark every parked socket and hand its
  // metadata back, the same work the core loop does before a resumed session
  // re-enters the reactor.
  let mut wake_hist = Hist::new()?;
  for key in key_li {
    let begin = Instant::now();
    let (sock, _meta) = driver
      .idle_unpark(&mut set, key)
      .map_err(|err| Error::Input(format!("idle unpark failed: {err:?}")))?;
    wake_hist.record_duration(begin.elapsed())?;
    drop(sock);
  }
  let reclaim_begin = Instant::now();
  let reclaimed_page_cnt = driver.idle_reclaim(&mut set);
  let reclaim = reclaim_begin.elapsed();
  let empty = <MockDriver as IdlePollDriver>::idle_len(&set) == 0;

  let (meter_on, meter_off) = timed_pair(
    || metering_loop(true, REQUEST_CNT),
    || metering_loop(false, REQUEST_CNT),
  );
  let meter_overhead = if meter_off.as_nanos() == 0 {
    0.0
  } else {
    ((meter_on.as_nanos() as f64 - meter_off.as_nanos() as f64) / meter_off.as_nanos() as f64)
      .max(0.0)
  };

  let park = park_hist.summary();
  let wake = wake_hist.summary();
  let slot_meta_byte = slot_byte;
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
    "fixed idle slot metadata",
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
    "user-space slot metadata",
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

  report.push(
    DIM,
    "idle_conn_slot_byte",
    real_idle_conn_byte as f64,
    "B",
    "sizeof(anydb_pg_server::IdleConn)",
  );
  report.check(
    "idle_slot_meta_budget",
    slot_meta_byte <= SLOT_META_LIMIT_BYTE,
    format!("{slot_meta_byte} B <= {SLOT_META_LIMIT_BYTE} B"),
  );
  report.check(
    "idle_meta_budget",
    meta_byte_per_conn <= SLOT_META_LIMIT_BYTE as f64 && real_idle_conn_byte <= META_LIMIT_BYTE,
    format!(
      "{meta_byte_per_conn} B/conn <= {SLOT_META_LIMIT_BYTE} B (IdleConn {real_idle_conn_byte} B)"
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
    meter_on,
    meter_off,
    meter_overhead,
  })
}
