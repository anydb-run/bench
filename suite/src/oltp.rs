//! Open-loop OLTP: point get, one-phase commit and pessimistic force lock.

use core::{future::Future, hint::spin_loop, slice::from_ref};
use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb::{AnyDbConfig, AnyDbInstance, EngineCtx};
use anydb_base::{SqlDiag, TimeoutBudget, Tso};
use anydb_kv::{CommitKind, GetReq, KeyspaceCodec, KvClient, ReadMode, TiKvTxn, TxnCfg, TxnMode};
use anydb_kv_mock::{MockCluster, MockTiKvClient, begin_mock};
use anydb_plugin_spi::PluginSet;
use anydb_runtime_mock::MockCdcFeed;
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
  /// Flushed single-key commit forced onto two-phase commit.
  pub two_pc: LatSummary,
  /// Two-phase commit transactions per second.
  pub two_pc_tps: f64,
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

/// Logical key of one OLTP row.
fn key_of(index: usize) -> Vec<u8> {
  let mut key = Vec::with_capacity(16);
  let mut num = IntBuffer::new();
  key.extend_from_slice(b"oltp:");
  key.extend_from_slice(num.format(index).as_bytes());
  key
}

/// Seeds `key_cnt` committed point rows.
fn seed(cluster: &MockCluster, codec: &KeyspaceCodec, key_cnt: usize) -> anydb_kv::KvResult<()> {
  let start_ts = cluster.tso_one();
  let commit_ts = cluster.tso_one();
  let mut write_li = Vec::with_capacity(key_cnt);
  for index in 0..key_cnt {
    let key = codec.pack_key(&key_of(index));
    write_li.push((key, Some(b"payload".to_vec())));
  }
  cluster.commit_write(write_li, start_ts, commit_ts, 0);
  Ok(())
}

/// Measures point gets with an open-loop schedule.
async fn point_get(
  client: &MockTiKvClient,
  snapshot_ts: u64,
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
    let req = GetReq {
      key_li: vec![key],
      ts: snapshot_ts,
      mode: ReadMode::Leader,
      budget: TimeoutBudget::empty(),
      now: Instant::now(),
      request_source: None,
    };
    let begin = Instant::now();
    let value_li = client.get(req).await?;
    let end = Instant::now();
    if value_li.first().is_none_or(Option::is_none) {
      return Err(Error::Input(String::from("point get missed a seeded key")));
    }
    hist.record_observed(intended, begin, end)?;
  }
  let elapsed = started.elapsed().as_secs_f64();
  Ok((hist.summary(), rate(scale.oltp_op_cnt, elapsed)))
}

/// Measures one transaction shape.
async fn txn_shape<F, Fut>(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  scale: Scale,
  expect: CommitKind,
  mut op: F,
) -> Result<(LatSummary, f64)>
where
  F: FnMut(TiKvTxn<MockTiKvClient>) -> Fut,
  Fut: Future<Output = Result<CommitKind>>,
{
  let mut hist = Hist::new()?;
  let mut loop_ = OpenLoop::new(Instant::now(), scale.oltp_rate_per_s)?;
  let started = Instant::now();
  for _ in 0..scale.oltp_op_cnt {
    let (intended, _) = loop_.next(Instant::now(), MAX_LAG);
    pace_until(intended);
    let txn = begin_mock(
      cluster.clone(),
      codec.clone(),
      TxnCfg::new(),
      TimeoutBudget::empty(),
    )
    .await?;
    let begin = Instant::now();
    let kind = op(txn).await?;
    let end = Instant::now();
    if kind != expect {
      return Err(Error::Input(format!(
        "commit shape changed: expected {expect:?}, got {kind:?}"
      )));
    }
    hist.record_observed(intended, begin, end)?;
  }
  let elapsed = started.elapsed().as_secs_f64();
  Ok((hist.summary(), rate(scale.oltp_op_cnt, elapsed)))
}

/// Measures one point-read request shape.
///
/// The coalesced shape packs [`BATCH_WIDTH`] keys into one [`GetReq`], which is
/// the client-side unit the live `BatchCmdMux`/`BatchGet` path multiplexes; the
/// unary shape issues one request per key. Both shapes read the same number of
/// keys and verify every value, so only the request count differs.
async fn batch_get_shape(
  client: &MockTiKvClient,
  snapshot_ts: u64,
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
      let key_li = (0..width)
        .map(|offset| key_of((first + offset) % key_cnt))
        .collect();
      let begin = Instant::now();
      let value_li = client
        .get(GetReq {
          key_li,
          ts: snapshot_ts,
          mode: ReadMode::Leader,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      hist.record_duration(begin.elapsed())?;
      if value_li.iter().any(Option::is_none) {
        return Err(Error::Input(String::from(
          "coalesced point get missed a seeded key",
        )));
      }
      done += width;
    } else {
      let begin = Instant::now();
      let value_li = client
        .get(GetReq {
          key_li: vec![key_of(first)],
          ts: snapshot_ts,
          mode: ReadMode::Leader,
          budget: TimeoutBudget::empty(),
          now: Instant::now(),
          request_source: None,
        })
        .await?;
      hist.record_duration(begin.elapsed())?;
      if value_li.first().is_none_or(Option::is_none) {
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
///
/// The instance is assembled over the deterministic simulator through the
/// static generic injection path, so the benchmark never needs a mock feature
/// on the production crates.
async fn sql_point_get(scale: Scale) -> Result<(LatSummary, f64, usize)> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  let client = MockTiKvClient::new(cluster.clone(), codec);
  let engine = EngineCtx::from_backend(client, &AnyDbConfig::default())?;
  let instance: AnyDbInstance<MockTiKvClient, MockCdcFeed, MockCluster> =
    AnyDbInstance::from_engine(
      AnyDbConfig::default(),
      engine,
      &PluginSet::new(),
      Tso::ZERO,
      Rc::new(cluster),
    )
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
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  seed(&cluster, &codec, scale.oltp_key_cnt)?;
  let client = MockTiKvClient::new(cluster.clone(), codec.clone());
  let snapshot_ts = cluster.tso_one();

  let (point_get, point_get_tps) =
    point_get(&client, snapshot_ts, scale.oltp_key_cnt, scale).await?;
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

  let (one_pc, one_pc_tps) = txn_shape(
    &cluster,
    &codec,
    scale,
    CommitKind::OnePc,
    |mut txn| async move {
      let key = key_of(txn.start_ts() as usize % scale.oltp_key_cnt.max(1));
      txn.put(&key, b"value")?;
      let outcome = txn.commit().await?;
      Ok(outcome.kind)
    },
  )
  .await?;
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

  let (two_pc, two_pc_tps) = txn_shape(
    &cluster,
    &codec,
    scale,
    CommitKind::TwoPc,
    |mut txn| async move {
      let key = key_of(txn.start_ts() as usize % scale.oltp_key_cnt.max(1));
      txn.put(&key, b"value")?;
      let flushed = txn.flush_chunk().await?;
      if flushed == 0 {
        return Err(Error::Input(String::from(
          "pipelined shape flushed no mutation",
        )));
      }
      let outcome = txn.commit().await?;
      Ok(outcome.kind)
    },
  )
  .await?;
  report.push(
    DIM,
    "two_pc_p50",
    two_pc.p50_us,
    "us",
    "queue-inclusive, pipelined flush forces 2PC",
  );
  report.push(DIM, "two_pc_p95", two_pc.p95_us, "us", String::new());
  report.push(DIM, "two_pc_p99", two_pc.p99_us, "us", String::new());
  report.push(DIM, "two_pc_tps", two_pc_tps, "txn/s", String::new());

  let mut force_hist = Hist::new()?;
  let mut force_loop = OpenLoop::new(Instant::now(), scale.oltp_rate_per_s)?;
  let force_started = Instant::now();
  for index in 0..scale.oltp_op_cnt {
    let (intended, _) = force_loop.next(Instant::now(), MAX_LAG);
    pace_until(intended);
    let key = key_of(index % scale.oltp_key_cnt.max(1));
    let mut cfg = TxnCfg::new();
    cfg.mode = TxnMode::Pessimistic;
    let mut txn = begin_mock(cluster.clone(), codec.clone(), cfg, TimeoutBudget::empty()).await?;
    txn.ensure_primary(&key);
    txn.lock_key(&key)?;
    let key_li = from_ref(&key);
    let begin = Instant::now();
    txn.lock(key_li, false).await?;
    txn.put(&key, b"value")?;
    txn.commit().await?;
    let end = Instant::now();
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
    "queue-inclusive WakeUpModeForceLock single key",
  );
  report.push(DIM, "force_lock_p95", force.p95_us, "us", String::new());
  report.push(DIM, "force_lock_p99", force.p99_us, "us", String::new());
  report.push(DIM, "force_lock_tps", force_tps, "txn/s", String::new());

  let (batch_unary, batch_unary_key_per_s, batch_unary_call_cnt) =
    batch_get_shape(&client, snapshot_ts, scale.oltp_key_cnt, scale, false).await?;
  let (batch_coalesced, batch_coalesced_key_per_s, batch_coalesced_call_cnt) =
    batch_get_shape(&client, snapshot_ts, scale.oltp_key_cnt, scale, true).await?;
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
    "oltp_samples",
    point_get.count == scale.oltp_op_cnt as u64
      && one_pc.count == scale.oltp_op_cnt as u64
      && two_pc.count == scale.oltp_op_cnt as u64
      && force.count == scale.oltp_op_cnt as u64
      && sql_point_get.count == sql_op_cnt as u64,
    format!("samples per shape: {}", scale.oltp_op_cnt),
  );
  report.check(
    "oltp_percentile_order",
    point_get.p50_us <= point_get.p95_us
      && point_get.p95_us <= point_get.p99_us
      && point_get.p99_us <= point_get.max_us,
    "p50 <= p95 <= p99 <= max",
  );

  Ok(OltpOut {
    point_get,
    point_get_tps,
    one_pc,
    one_pc_tps,
    two_pc,
    two_pc_tps,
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
