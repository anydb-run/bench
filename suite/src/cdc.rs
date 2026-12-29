//! CDC feed to PG 19 row-encoding pipeline.

use std::{collections::BTreeSet, time::Instant};

use anydb_base::Tso;
use anydb_cdc::{CdcChange, CdcPipeline, MutationChange, PipelineCfg, hlc_to_tso};
use anydb_mock_kv::spi::{MockKvCluster, ScopedMemKvStore};
use anydb_spi_kv::{KvStore, KvTxn};
use anydb_spi_type::EngineId;
use itoa::Buffer as IntBuffer;

use crate::{
  error::Result,
  hist::{Hist, LatSummary},
  report::BenchReport,
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "cdc";

/// Encoding and apply results.
#[derive(Debug, Clone)]
pub struct CdcOut {
  /// Poll latency.
  pub poll: LatSummary,
  /// Row encode latency.
  pub encode: LatSummary,
  /// Events observed.
  pub event_cnt: usize,
  /// Events per second of the sustained write loop.
  pub event_per_s: f64,
  /// Highest commit timestamp delivered.
  pub last_commit_ts: u64,
  /// Resolved timestamp of the final batch.
  pub resolved_ts: u64,
}

/// Logical key of one CDC write.
fn key_of(index: usize) -> Vec<u8> {
  format!("cdc:{index:08}").into_bytes()
}

/// Encodes one event in a PG 19 text-like row format.
///
/// The layout is tab-separated with decimal commit timestamps, matching the
/// text encoding `pgoutput` applies before a logical decoder sees the row.
fn encode_row(event: &CdcChange, out: &mut Vec<u8>) {
  out.clear();
  let mut num = IntBuffer::new();
  out.extend_from_slice(num.format(event.commit_ts.get()).as_bytes());
  out.push(b'\t');
  out.extend_from_slice(num.format(event.start_ts.get()).as_bytes());
  out.push(b'\t');
  let (op_tag, value) = match event.mutation_change() {
    MutationChange::Put(val) => (b'I', val),
    MutationChange::Delete => (b'D', &[][..]),
  };
  out.push(op_tag);
  out.push(b'\t');
  out.extend_from_slice(&event.key);
  out.push(b'\t');
  out.extend_from_slice(value);
}

/// Writes one committed row and returns its commit timestamp.
async fn write_one(store: &ScopedMemKvStore, index: usize) -> Result<u64> {
  let mut txn = store.begin(None).await?;
  let key = key_of(index);
  let fence = store.shard_fence(&key)?;
  txn.put(key, b"cdc-payload".to_vec())?;
  let res = txn.commit(&[fence], None).await?;
  Ok(hlc_to_tso(res.commit_ts)?.get())
}

/// Runs sustained writes and consumes the feed after every commit.
///
/// # Errors
///
/// Returns a mock KV, CDC or histogram failure.
pub async fn run(report: &mut BenchReport, scale: Scale) -> Result<CdcOut> {
  let cluster = MockKvCluster::new();
  let store = cluster.scoped_by_name("anydb")?;
  let mut cfg = PipelineCfg::new(EngineId::PG, Tso::ZERO);
  cfg.filter_loop = false;
  // Poll the unscoped physical store so CdcPipeline strips the keyspace prefix once.
  let mut cdc = CdcPipeline::new(cluster.store(), store.codec().clone(), cfg);

  let mut poll_hist = Hist::new()?;
  let mut encode_hist = Hist::new()?;
  let mut event_cnt = 0_usize;
  let mut last_commit_ts = 0_u64;
  let mut resolved_ts = 0_u64;
  let mut ordered = true;
  let mut key_set = BTreeSet::new();
  let mut encoded = Vec::with_capacity(128);
  let started = Instant::now();

  for index in 0..scale.cdc_write_cnt {
    let commit_ts = write_one(&store, index).await?;
    let begin = Instant::now();
    let batch = cdc.poll().await?;
    poll_hist.record_duration(begin.elapsed())?;
    resolved_ts = batch.resolved_ts.get();
    for event in &batch.change_li {
      let ts = event.commit_ts.get();
      if ts < last_commit_ts {
        ordered = false;
      }
      last_commit_ts = last_commit_ts.max(ts);
      key_set.insert(event.key.clone());
      let encode_begin = Instant::now();
      encode_row(event, &mut encoded);
      encode_hist.record_duration(encode_begin.elapsed())?;
      event_cnt += 1;
    }
    last_commit_ts = last_commit_ts.max(commit_ts);
  }

  // Release whatever the resolved watermark still held back.
  for _ in 0..8 {
    let batch = cdc.poll().await?;
    resolved_ts = batch.resolved_ts.get();
    if batch.change_li.is_empty() {
      break;
    }
    for event in &batch.change_li {
      let ts = event.commit_ts.get();
      if ts < last_commit_ts {
        ordered = false;
      }
      last_commit_ts = last_commit_ts.max(ts);
      key_set.insert(event.key.clone());
      let encode_begin = Instant::now();
      encode_row(event, &mut encoded);
      encode_hist.record_duration(encode_begin.elapsed())?;
      event_cnt += 1;
    }
  }

  let elapsed = started.elapsed().as_secs_f64();
  let event_per_s = if elapsed <= f64::EPSILON {
    0.0
  } else {
    event_cnt as f64 / elapsed
  };
  let poll = poll_hist.summary();
  let encode = encode_hist.summary();
  let checkpoint_ts = cdc.checkpoint_ts().get();

  report.push(
    DIM,
    "event_cnt",
    event_cnt as f64,
    "event",
    "delivered changes",
  );
  report.push(
    DIM,
    "event_per_s",
    event_per_s,
    "event/s",
    "sustained write loop",
  );
  report.push(DIM, "poll_p50", poll.p50_us, "us", "CDC poll latency");
  report.push(DIM, "poll_p95", poll.p95_us, "us", String::new());
  report.push(DIM, "poll_p99", poll.p99_us, "us", String::new());
  report.push(DIM, "encode_p50", encode.p50_us, "us", "pgoutput text row");
  report.push(DIM, "encode_p99", encode.p99_us, "us", String::new());
  report.push(
    DIM,
    "last_commit_ts",
    last_commit_ts as f64,
    "ts",
    String::new(),
  );
  report.push(DIM, "resolved_ts", resolved_ts as f64, "ts", String::new());
  report.push(
    DIM,
    "resolved_lag",
    last_commit_ts.saturating_sub(resolved_ts) as f64,
    "ts",
    "commit watermark minus resolved watermark",
  );
  report.push(
    DIM,
    "checkpoint_ts",
    checkpoint_ts as f64,
    "ts",
    "subscriber checkpoint",
  );

  report.check(
    "cdc_event_order",
    ordered,
    "commit timestamps never move backwards",
  );
  report.check(
    "cdc_delivered_every_write",
    event_cnt == scale.cdc_write_cnt && key_set.len() == scale.cdc_write_cnt,
    format!(
      "{event_cnt} events / {} unique keys for {} writes",
      key_set.len(),
      scale.cdc_write_cnt
    ),
  );
  report.check(
    "cdc_checkpoint_advances",
    checkpoint_ts > 0,
    format!("checkpoint {checkpoint_ts}"),
  );

  Ok(CdcOut {
    poll,
    encode,
    event_cnt,
    event_per_s,
    last_commit_ts,
    resolved_ts,
  })
}
