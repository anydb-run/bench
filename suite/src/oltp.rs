//! Open-loop OLTP: point get, single-key/multi-key commit and pessimistic force lock.

use core::{future::Future, hint::spin_loop};
use std::time::{Duration, Instant};

use anydb_base::{SqlDiag, Tso};
use anydb_mock_kv::spi::{MemKvStore, MockKvCluster, ScopedMemKvStore, ScopedMemKvTxn};
use anydb_pg_engine::{AnyDbConfig, AnyDbInstance, EngineCtx, cdc_feed::BackgroundCdcFeed};
use anydb_plugin_core::PluginSet;
use anydb_spi_kv::{
  CommitRes, KvResult, KvStore, KvTxn, LockMode, LockWaitPolicy, ShardFence, WriteCond, WriteItem,
  WriteOp,
};
use hlc_clock::HlcTs;
use itoa::Buffer as IntBuffer;

use crate::{
  error::{Error, Result},
  hist::{Hist, LatSummary, OpenLoop},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "oltp";
/// Maximum open-loop backlog before the schedule restarts at the current time.
const MAX_LAG: Duration = Duration::from_millis(10);
/// Keys carried by one coalesced batch read.
const BATCH_WIDTH: usize = 32;

/// Spins until the open-loop schedule allows the next request.
#[inline]
fn pace_until(intended: Instant) {
  while Instant::now() < intended {
    spin_loop();
  }
}

/// Latency and throughput of every OLTP shape.
#[derive(Debug, Clone)]
pub struct OltpOut {
  /// Point get.
  pub point_get: LatSummary,
  /// Point get transactions per second.
  pub point_get_tps: f64,
  /// Single-key one-phase commit.
  pub one_pc: LatSummary,
  /// One-phase commit transactions per second.
  pub one_pc_tps: f64,
  /// Single-store multi-key commit.
  pub multi_key: LatSummary,
  /// Multi-key commit transactions per second.
  pub multi_key_tps: f64,
  /// Pessimistic single-key force lock.
  pub force_lock: LatSummary,
  /// Force-lock transactions per second.
  pub force_lock_tps: f64,
  /// Embedded SQL point get through the parser and planner.
  pub sql_point_get: LatSummary,
  /// Embedded SQL statements per second.
  pub sql_point_get_tps: f64,
  /// Embedded SQL samples.
  pub sql_op_cnt: usize,
  /// One-key-at-a-time point reads (one RPC per key).
  pub batch_unary: LatSummary,
  /// Coalesced point reads carrying [`BATCH_WIDTH`] keys per request.
  pub batch_coalesced: LatSummary,
  /// Keys per second of the unary shape.
  pub batch_unary_key_per_s: f64,
  /// Keys per second of the coalesced shape.
  pub batch_coalesced_key_per_s: f64,
  /// Keys seeded for the run.
  pub key_cnt: usize,
}

/// Logical key of one OLTP row under a configurable shard prefix byte.
fn key_of_prefix(prefix: u8, index: usize) -> Vec<u8> {
  let mut key = Vec::with_capacity(16);
  let mut num = IntBuffer::new();
  key.push(prefix);
  key.extend_from_slice(b":oltp:");
  key.extend_from_slice(num.format(index).as_bytes());
  key
}

/// Logical key of one OLTP row.
fn key_of(index: usize) -> Vec<u8> {
  key_of_prefix(b'a', index)
}

/// Deduplicates identical shard fences and rejects conflicting fences for one shard.
fn dedup_shard_fences(fence_li: &[ShardFence]) -> Result<Vec<ShardFence>> {
  let mut out: Vec<ShardFence> = Vec::with_capacity(fence_li.len());
  for &fence in fence_li {
    if let Some(&existing) = out.iter().find(|existing| existing.shard == fence.shard) {
      if existing != fence {
        return Err(Error::Input(format!(
          "conflicting shard fence for {:?}: {existing:?} vs {fence:?}",
          fence.shard
        )));
      }
      continue;
    }
    out.push(fence);
  }
  Ok(out)
}

/// Seeds `key_cnt` committed point rows.
async fn seed(store: &ScopedMemKvStore, key_cnt: usize) -> KvResult<HlcTs> {
  let mut write_li = Vec::with_capacity(key_cnt);
  for index in 0..key_cnt {
    write_li.push(WriteItem {
      key: key_of(index),
      op: WriteOp::Put(b"payload".to_vec()),
      cond: WriteCond::None,
    });
  }
  let fence = store.shard_fence(&key_of(0))?;
  store.write_batch(&[fence], &write_li, None).await
}

/// Measures point gets with an open-loop schedule.
async fn point_get(
  store: &ScopedMemKvStore,
  snapshot_ts: HlcTs,
  key_cnt: usize,
  scale: Scale,
) -> Result<(LatSummary, f64)> {
  let mut hist = Hist::new()?;
  let mut loop_ = OpenLoop::new(Instant::now(), scale.oltp_rate_per_s)?;
  let started = Instant::now();
  for index in 0..scale.oltp_op_cnt {
    let (intended, _) = loop_.next(Instant::now(), MAX_LAG);
    pace_until(intended);
    let key = key_of(index % key_cnt.max(1));
    let begin = Instant::now();
    let value = store.get(&key, Some(snapshot_ts), None).await?;
    let end = Instant::now();
    if value.is_none() {
      return Err(Error::Input(String::from("point get missed a seeded key")));
    }
    hist.record_observed(intended, begin, end)?;
  }
  let elapsed = started.elapsed().as_secs_f64();
  Ok((hist.summary(), rate(scale.oltp_op_cnt, elapsed)))
}

/// Measures one transaction shape and verifies monotonic commit timestamps.
async fn txn_shape<F, Fut>(
  store: &ScopedMemKvStore,
  scale: Scale,
  mut op: F,
) -> Result<(LatSummary, f64, Option<HlcTs>)>
where
  F: FnMut(ScopedMemKvTxn, usize) -> Fut,
  Fut: Future<Output = KvResult<CommitRes>>,
{
  let mut hist = Hist::new()?;
  let mut loop_ = OpenLoop::new(Instant::now(), scale.oltp_rate_per_s)?;
  let mut last_commit_ts: Option<HlcTs> = None;
  let started = Instant::now();
  for index in 0..scale.oltp_op_cnt {
    let (intended, _) = loop_.next(Instant::now(), MAX_LAG);
    pace_until(intended);
    let txn = store.begin(None).await?;
    let start_ts = txn.start_ts();
    let begin = Instant::now();
    let commit_res = op(txn, index).await?;
    let end = Instant::now();
    if commit_res.commit_ts <= start_ts
      || last_commit_ts.is_some_and(|prev| commit_res.commit_ts <= prev)
    {
      return Err(Error::Input(format!(
        "non-monotonic commit_ts {:?} (start_ts={start_ts:?}, prev={last_commit_ts:?})",
        commit_res.commit_ts
      )));
    }
    last_commit_ts = Some(commit_res.commit_ts);
    hist.record_observed(intended, begin, end)?;
  }
  let elapsed = started.elapsed().as_secs_f64();
  Ok((
    hist.summary(),
    rate(scale.oltp_op_cnt, elapsed),
    last_commit_ts,
  ))
}

/// Measures one point-read request shape.
///
/// The coalesced shape packs [`BATCH_WIDTH`] keys into one `batch_get`, while
/// the unary shape issues one `get` per key.
async fn batch_get_shape(
  store: &ScopedMemKvStore,
  snapshot_ts: HlcTs,
  key_cnt: usize,
  scale: Scale,
  is_coalesced: bool,
) -> Result<(LatSummary, f64, usize)> {
  let mut hist = Hist::new()?;
  let key_cnt = key_cnt.max(1);
  let width = BATCH_WIDTH.min(key_cnt);
  let target = scale.oltp_op_cnt.max(width);
  let mut done = 0_usize;
  let mut call_cnt = 0_usize;
  let started = Instant::now();
  while done < target {
    let first = done % key_cnt;
    if is_coalesced {
      let key_li: Vec<Vec<u8>> = (0..width)
        .map(|offset| key_of((first + offset) % key_cnt))
        .collect();
      let ref_li: Vec<&[u8]> = key_li.iter().map(Vec::as_slice).collect();
      let begin = Instant::now();
      let value_li = store.batch_get(&ref_li, Some(snapshot_ts), None).await?;
      hist.record_duration(begin.elapsed())?;
      if value_li.iter().any(Option::is_none) {
        return Err(Error::Input(String::from(
          "coalesced point get missed a seeded key",
        )));
      }
      done += width;
    } else {
      let key = key_of(first);
      let begin = Instant::now();
      let value = store.get(&key, Some(snapshot_ts), None).await?;
      hist.record_duration(begin.elapsed())?;
      if value.is_none() {
        return Err(Error::Input(String::from(
          "unary point get missed a seeded key",
        )));
      }
      done += 1;
    }
    call_cnt += 1;
  }
  let elapsed = started.elapsed().as_secs_f64();
  Ok((hist.summary(), rate(done, elapsed), call_cnt))
}

/// Maps one PostgreSQL diagnostic into a benchmark failure.
fn diag(error: Box<SqlDiag>) -> Error {
  Error::Input(format!("{} ({})", error.message, error.sqlstate))
}

/// Measures point gets through the embedded parser, planner and executor.
async fn sql_point_get(scale: Scale) -> Result<(LatSummary, f64, usize)> {
  let cluster = MockKvCluster::new();
  let codec = cluster.register_keyspace("anydb")?;
  let client = cluster.scoped(codec.clone());
  let engine = EngineCtx::from_backend_with_keyspace(client, codec, &AnyDbConfig::default())?;
  let instance: AnyDbInstance<ScopedMemKvStore, BackgroundCdcFeed> =
    AnyDbInstance::from_engine(AnyDbConfig::default(), engine, &PluginSet::new(), Tso::ZERO)
      .await?;
  let mut session = instance.session()?;
  session
    .execute("CREATE TABLE bench_oltp (id int8, v text)")
    .await
    .map_err(diag)?;
  for index in 0..64 {
    let sql = format!("INSERT INTO bench_oltp (id, v) VALUES ({index}, 'payload')");
    session.execute(&sql).await.map_err(diag)?;
  }
  let op_cnt = (scale.oltp_op_cnt / 50).max(64);
  let mut hist = Hist::new()?;
  let started = Instant::now();
  for index in 0..op_cnt {
    let key = index % 64;
    let sql = format!("SELECT v FROM bench_oltp WHERE id = {key}");
    let begin = Instant::now();
    let out = session.execute(&sql).await.map_err(diag)?;
    hist.record_duration(begin.elapsed())?;
    if out.row_li.is_empty() {
      return Err(Error::Input(String::from(
        "embedded SQL point get missed a row",
      )));
    }
  }
  let elapsed = started.elapsed().as_secs_f64();
  Ok((hist.summary(), rate(op_cnt, elapsed), op_cnt))
}

/// Operations per second from a completed count and an elapsed duration.
fn rate(op_cnt: usize, elapsed_s: f64) -> f64 {
  if elapsed_s <= f64::EPSILON {
    return 0.0;
  }
  op_cnt as f64 / elapsed_s
}

/// Runs every OLTP shape and records it into `report`.
///
/// # Errors
///
/// Returns a mock KV or histogram failure.
pub async fn run(report: &mut BenchReport, scale: Scale) -> Result<OltpOut> {
  let cluster = MockKvCluster::with_store(MemKvStore::new());
  let store = cluster.scoped_by_name("anydb")?;
  let snapshot_ts = seed(&store, scale.oltp_key_cnt).await?;
  let fence_a = store.shard_fence(&key_of_prefix(b'a', 0))?;
  let fence_b = store.shard_fence(&key_of_prefix(b'b', 0))?;
  let multi_fence_li = dedup_shard_fences(&[fence_a, fence_b])?;

  let (point_get, point_get_tps) =
    point_get(&store, snapshot_ts, scale.oltp_key_cnt, scale).await?;
  report.push(
    DIM,
    "point_get_p50",
    point_get.p50_us,
    "us",
    "leader snapshot read",
  );
  report.push(DIM, "point_get_p95", point_get.p95_us, "us", String::new());
  report.push(DIM, "point_get_p99", point_get.p99_us, "us", String::new());
  report.push(DIM, "point_get_max", point_get.max_us, "us", String::new());
  report.push(DIM, "point_get_tps", point_get_tps, "op/s", "achieved rate");
  report.push(
    DIM,
    "target_rate",
    scale.oltp_rate_per_s as f64,
    "op/s",
    "offered open-loop rate per shape",
  );

  let (one_pc, one_pc_tps, one_last_ts) = txn_shape(&store, scale, |mut txn, index| async move {
    let key = key_of(index % scale.oltp_key_cnt.max(1));
    txn.put(key, b"value".to_vec())?;
    txn.commit(&[fence_a], None).await
  })
  .await?;
  if let Some(commit_ts) = one_last_ts {
    let last_idx = (scale.oltp_op_cnt - 1) % scale.oltp_key_cnt.max(1);
    if store
      .get(&key_of(last_idx), Some(commit_ts), None)
      .await?
      .as_deref()
      != Some(b"value")
    {
      return Err(Error::Input(String::from(
        "one_pc committed key missing or mismatched on readback",
      )));
    }
  }
  report.push(
    DIM,
    "one_pc_p50",
    one_pc.p50_us,
    "us",
    "queue-inclusive single mutation commit",
  );
  report.push(DIM, "one_pc_p95", one_pc.p95_us, "us", String::new());
  report.push(DIM, "one_pc_p99", one_pc.p99_us, "us", String::new());
  report.push(DIM, "one_pc_tps", one_pc_tps, "txn/s", String::new());

  let multi_fences = multi_fence_li.as_slice();
  let (multi_key, multi_key_tps, multi_last_ts) =
    txn_shape(&store, scale, |mut txn, index| async move {
      let idx = index % scale.oltp_key_cnt.max(1);
      txn.put(key_of_prefix(b'a', idx), b"multi_value".to_vec())?;
      txn.put(key_of_prefix(b'b', idx), b"multi_value".to_vec())?;
      txn.commit(multi_fences, None).await
    })
    .await?;
  if let Some(commit_ts) = multi_last_ts {
    let last_idx = (scale.oltp_op_cnt - 1) % scale.oltp_key_cnt.max(1);
    if store
      .get(&key_of_prefix(b'a', last_idx), Some(commit_ts), None)
      .await?
      .as_deref()
      != Some(b"multi_value")
      || store
        .get(&key_of_prefix(b'b', last_idx), Some(commit_ts), None)
        .await?
        .as_deref()
        != Some(b"multi_value")
    {
      return Err(Error::Input(String::from(
        "multi_key committed keys missing or mismatched on readback",
      )));
    }
  }
  report.push(
    DIM,
    "multi_key_p50",
    multi_key.p50_us,
    "us",
    "single-store multi-key commit",
  );
  report.push(DIM, "multi_key_p95", multi_key.p95_us, "us", String::new());
  report.push(DIM, "multi_key_p99", multi_key.p99_us, "us", String::new());
  report.push(DIM, "multi_key_tps", multi_key_tps, "txn/s", String::new());

  let mut force_hist = Hist::new()?;
  let mut force_loop = OpenLoop::new(Instant::now(), scale.oltp_rate_per_s)?;
  let mut prev_force_commit_ts: Option<HlcTs> = None;
  let force_started = Instant::now();
  for index in 0..scale.oltp_op_cnt {
    let (intended, _) = force_loop.next(Instant::now(), MAX_LAG);
    pace_until(intended);
    let key = key_of(index % scale.oltp_key_cnt.max(1));
    let mut txn = store.begin(None).await?;
    let start_ts = txn.start_ts();
    let begin = Instant::now();
    txn
      .lock_keys(
        &[key.as_slice()],
        LockMode::Exclusive,
        LockWaitPolicy::NoWait,
        None,
      )
      .await?;
    txn.put(key, b"value".to_vec())?;
    let commit_res = txn.commit(&[fence_a], None).await?;
    let end = Instant::now();
    if commit_res.commit_ts <= start_ts
      || prev_force_commit_ts.is_some_and(|prev| commit_res.commit_ts <= prev)
    {
      return Err(Error::Input(format!(
        "non-monotonic force_lock commit_ts {:?} (start_ts={start_ts:?}, prev={prev_force_commit_ts:?})",
        commit_res.commit_ts
      )));
    }
    prev_force_commit_ts = Some(commit_res.commit_ts);
    force_hist.record_observed(intended, begin, end)?;
  }
  let force_elapsed = force_started.elapsed().as_secs_f64();
  let force = force_hist.summary();
  let force_tps = rate(scale.oltp_op_cnt, force_elapsed);
  report.push(
    DIM,
    "force_lock_p50",
    force.p50_us,
    "us",
    "pessimistic single-key lock + commit",
  );
  report.push(DIM, "force_lock_p95", force.p95_us, "us", String::new());
  report.push(DIM, "force_lock_p99", force.p99_us, "us", String::new());
  report.push(DIM, "force_lock_tps", force_tps, "txn/s", String::new());

  let (batch_unary, batch_unary_key_per_s, batch_unary_call_cnt) =
    batch_get_shape(&store, snapshot_ts, scale.oltp_key_cnt, scale, false).await?;
  let (batch_coalesced, batch_coalesced_key_per_s, batch_coalesced_call_cnt) =
    batch_get_shape(&store, snapshot_ts, scale.oltp_key_cnt, scale, true).await?;
  report.push(
    DIM,
    "batch_unary_call_p50",
    batch_unary.p50_us,
    "us",
    "one GetReq per key",
  );
  report.push(
    DIM,
    "batch_coalesced_call_p50",
    batch_coalesced.p50_us,
    "us",
    "one GetReq carrying 32 keys",
  );
  report.push(
    DIM,
    "batch_unary_key_per_s",
    batch_unary_key_per_s,
    "key/s",
    format!("{} calls", batch_unary_call_cnt),
  );
  report.push(
    DIM,
    "batch_coalesced_key_per_s",
    batch_coalesced_key_per_s,
    "key/s",
    format!("{} calls", batch_coalesced_call_cnt),
  );
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "unary",
    metric: "key_per_s",
    value: batch_unary_key_per_s,
    unit: "key/s",
    baseline: batch_unary_key_per_s,
    note: "baseline; one request per key",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "coalesced",
    metric: "key_per_s",
    value: batch_coalesced_key_per_s,
    unit: "key/s",
    baseline: batch_unary_key_per_s,
    note: "one request per 32 keys (BatchCommands unit)",
  });

  let (sql_point_get, sql_point_get_tps, sql_op_cnt) = sql_point_get(scale).await?;
  report.push(
    DIM,
    "sql_point_get_p50",
    sql_point_get.p50_us,
    "us",
    "parser + planner + executor",
  );
  report.push(
    DIM,
    "sql_point_get_p99",
    sql_point_get.p99_us,
    "us",
    String::new(),
  );
  report.push(
    DIM,
    "sql_point_get_tps",
    sql_point_get_tps,
    "stmt/s",
    String::new(),
  );
  report.push(DIM, "sql_op_cnt", sql_op_cnt as f64, "op", String::new());

  report.check(
    "oltp_batch_coalescing",
    batch_unary.count > 0
      && batch_coalesced.count > 0
      && batch_unary_key_per_s > 0.0
      && batch_coalesced_key_per_s > 0.0,
    format!(
      "{} unary calls vs {} coalesced calls, {} keys per coalesced request",
      batch_unary_call_cnt, batch_coalesced_call_cnt, BATCH_WIDTH
    ),
  );
  report.check(
    "oltp_single_store_fences",
    fence_a == fence_b && multi_fence_li.as_slice() == [fence_a],
    format!("deduplicated {} shard fence(s)", multi_fence_li.len()),
  );
  report.check(
    "oltp_samples",
    point_get.count == scale.oltp_op_cnt as u64
      && one_pc.count == scale.oltp_op_cnt as u64
      && multi_key.count == scale.oltp_op_cnt as u64
      && force.count == scale.oltp_op_cnt as u64
      && sql_point_get.count == sql_op_cnt as u64,
    format!("samples per shape: {}", scale.oltp_op_cnt),
  );
  report.check(
    "oltp_percentile_order",
    point_get.p50_us <= point_get.p95_us
      && point_get.p95_us <= point_get.p99_us
      && point_get.p99_us <= point_get.max_us
      && one_pc.p50_us <= one_pc.p95_us
      && one_pc.p95_us <= one_pc.p99_us
      && one_pc.p99_us <= one_pc.max_us
      && multi_key.p50_us <= multi_key.p95_us
      && multi_key.p95_us <= multi_key.p99_us
      && multi_key.p99_us <= multi_key.max_us
      && force.p50_us <= force.p95_us
      && force.p95_us <= force.p99_us
      && force.p99_us <= force.max_us,
    "p50 <= p95 <= p99 <= max",
  );

  Ok(OltpOut {
    point_get,
    point_get_tps,
    one_pc,
    one_pc_tps,
    multi_key,
    multi_key_tps,
    force_lock: force,
    force_lock_tps: force_tps,
    sql_point_get,
    sql_point_get_tps,
    sql_op_cnt,
    batch_unary,
    batch_coalesced,
    batch_unary_key_per_s,
    batch_coalesced_key_per_s,
    key_cnt: scale.oltp_key_cnt,
  })
}

#[cfg(test)]
mod tests {
  use anydb_spi_type::{Epoch, NodeId, ShardId};

  use super::*;

  #[test]
  fn dedup_shard_fences_collapses_identical_single_shard() {
    let fence = ShardFence::new(ShardId::new(1), NodeId::new(1), Epoch::new(1));
    let deduped = dedup_shard_fences(&[fence, fence]).expect("identical fences dedup");
    assert_eq!(deduped, vec![fence]);
    assert!(dedup_shard_fences(&[]).expect("empty fences").is_empty());
  }

  #[test]
  fn dedup_shard_fences_preserves_distinct_shards_and_rejects_conflicts() {
    let fence_a = ShardFence::new(ShardId::new(1), NodeId::new(1), Epoch::new(1));
    let fence_b = ShardFence::new(ShardId::new(2), NodeId::new(2), Epoch::new(3));
    let deduped = dedup_shard_fences(&[fence_a, fence_b, fence_a]).expect("distinct shards");
    assert_eq!(deduped, vec![fence_a, fence_b]);

    let stale_a = ShardFence::new(ShardId::new(1), NodeId::new(1), Epoch::new(2));
    assert!(dedup_shard_fences(&[fence_a, stale_a]).is_err());
  }
}
