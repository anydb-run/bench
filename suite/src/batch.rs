//! Pipelined DML batch import versus buffered two-phase commit.

use core::{mem::size_of, slice::from_ref};
use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_kv::{KeyspaceCodec, MockCluster, MockTxn, MutationEntry, TxnCfg};
use itoa::Buffer as IntBuffer;

use crate::{
  alloc::{begin_peak, peak_since},
  error::{Error, Result},
  report::{AblationSpec, BenchReport},
  scale::Scale,
};

/// Report dimension name.
pub const DIM: &str = "batch_write";

/// Hard client heap ceiling from the issue.
pub const RSS_LIMIT_BYTE: usize = 256 * 1024 * 1024;

/// Throughput and memory of the two import shapes.
#[derive(Debug, Clone, Copy)]
pub struct BatchOut {
  /// Pipelined rows per second.
  pub pipelined_row_per_s: f64,
  /// Pipelined peak whole-process heap bytes.
  pub pipelined_peak_byte: usize,
  /// Pipelined peak transaction-buffer bytes.
  pub pipelined_buffer_byte: usize,
  /// Buffered rows per second.
  pub buffered_row_per_s: f64,
  /// Buffered peak whole-process heap bytes.
  pub buffered_peak_byte: usize,
  /// Buffered peak transaction-buffer bytes.
  pub buffered_buffer_byte: usize,
  /// Rows imported per shape.
  pub row_cnt: usize,
}

/// One physical batch row.
fn row_of(index: usize) -> (Vec<u8>, Vec<u8>) {
  let mut num = IntBuffer::new();
  let digits = num.format(index);
  let mut key = Vec::with_capacity(24);
  key.extend_from_slice(b"batch:");
  key.extend_from_slice(digits.as_bytes());
  let mut value = Vec::with_capacity(32);
  value.extend_from_slice(b"row-payload-");
  value.extend_from_slice(digits.as_bytes());
  (key, value)
}

/// Bytes retained by one transaction write buffer, excluding the mock store.
fn txn_buffer_byte(txn: &MockTxn) -> usize {
  let buffer = &txn.state().buffer;
  buffer
    .iter()
    .map(|entry| entry.key.capacity() + entry.value.capacity())
    .sum::<usize>()
    .saturating_add(buffer.capacity().saturating_mul(size_of::<MutationEntry>()))
}

/// Verifies read-your-own-writes for the row just written at `index`.
async fn read_back(txn: &MockTxn, index: usize, is_flushed: bool) -> Result<()> {
  let (key, value) = row_of(index);
  let got = if is_flushed {
    txn.buffer_batch_get(from_ref(&key)).await?
  } else {
    txn.batch_get(from_ref(&key)).await?
  };
  if got.first().and_then(Option::as_ref) != Some(&value) {
    return Err(Error::Input(String::from(
      "RYOW read missed the row just written",
    )));
  }
  Ok(())
}

/// Imports every row through pipelined flushes.
async fn pipelined(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  scale: Scale,
) -> Result<(f64, usize, usize)> {
  let base = begin_peak();
  let started = Instant::now();
  let mut txn = MockTxn::begin(
    cluster.clone(),
    codec.clone(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  )
  .await?;
  let chunk = scale.batch_chunk_cnt.max(1);
  let mut buffer_peak = 0_usize;
  let mut chunk_start = 0_usize;
  while chunk_start < scale.batch_row_cnt {
    let chunk_end = (chunk_start + chunk).min(scale.batch_row_cnt);
    for index in chunk_start..chunk_end {
      let (key, value) = row_of(index);
      txn.put(&key, &value)?;
    }
    // The transaction buffer peaks once per chunk, immediately before the
    // flush, so the cost is O(row_cnt) instead of O(row_cnt * chunk).
    buffer_peak = buffer_peak.max(txn_buffer_byte(&txn));
    let flushed = txn.flush_chunk().await?;
    let expected = chunk_end - chunk_start;
    if flushed != expected {
      return Err(Error::Input(String::from(
        "pipelined flush dropped mutations",
      )));
    }
    // Pipelined DML keeps read-your-own-writes across flushed chunks; the
    // per-chunk read-back exercises the same `kv_buffer_batch_get` path as the
    // real client and makes the throughput comparison include that work.
    read_back(&txn, chunk_end - 1, true).await?;
    chunk_start = chunk_end;
  }
  txn.commit().await?;
  let peak = peak_since(base);
  let elapsed = started.elapsed().as_secs_f64();
  Ok((rate(scale.batch_row_cnt, elapsed), peak, buffer_peak))
}

/// Imports every row into one buffered transaction.
async fn buffered(
  cluster: &MockCluster,
  codec: &KeyspaceCodec,
  scale: Scale,
) -> Result<(f64, usize, usize)> {
  let base = begin_peak();
  let started = Instant::now();
  let mut txn = MockTxn::begin(
    cluster.clone(),
    codec.clone(),
    TxnCfg::new(),
    TimeoutBudget::empty(),
  )
  .await?;
  let chunk = scale.batch_chunk_cnt.max(1);
  let mut chunk_start = 0_usize;
  while chunk_start < scale.batch_row_cnt {
    let chunk_end = (chunk_start + chunk).min(scale.batch_row_cnt);
    for index in chunk_start..chunk_end {
      let (key, value) = row_of(index);
      txn.put(&key, &value)?;
    }
    // The same per-chunk read-back as the pipelined shape, so both import
    // shapes pay one RYOW verification per chunk.
    read_back(&txn, chunk_end - 1, false).await?;
    chunk_start = chunk_end;
  }
  let buffer_peak = txn_buffer_byte(&txn);
  txn.commit().await?;
  let peak = peak_since(base);
  let elapsed = started.elapsed().as_secs_f64();
  Ok((rate(scale.batch_row_cnt, elapsed), peak, buffer_peak))
}

/// Rows per second from a completed count and an elapsed duration.
fn rate(row_cnt: usize, elapsed_s: f64) -> f64 {
  if elapsed_s <= f64::EPSILON {
    return 0.0;
  }
  row_cnt as f64 / elapsed_s
}

/// Runs both import shapes and records throughput and heap peaks.
///
/// # Errors
///
/// Returns a mock KV failure or an exhausted heap budget.
pub async fn run(report: &mut BenchReport, scale: Scale) -> Result<BatchOut> {
  let cluster = MockCluster::new();
  let codec = cluster.codec("anydb")?;
  let (pipelined_row_per_s, pipelined_peak_byte, pipelined_buffer_byte) =
    pipelined(&cluster, &codec, scale).await?;

  let buffered_cluster = MockCluster::new();
  let buffered_codec = buffered_cluster.codec("anydb")?;
  let (buffered_row_per_s, buffered_peak_byte, buffered_buffer_byte) =
    buffered(&buffered_cluster, &buffered_codec, scale).await?;

  report.push(
    DIM,
    "pipelined_row_per_s",
    pipelined_row_per_s,
    "row/s",
    "kv_flush chunk + per-chunk buffer_batch_get RYOW",
  );
  report.push(
    DIM,
    "pipelined_peak_heap",
    pipelined_peak_byte as f64,
    "B",
    "thread heap incl. mock store",
  );
  report.push(
    DIM,
    "pipelined_buffer_byte",
    pipelined_buffer_byte as f64,
    "B",
    "transaction buffer only",
  );
  report.push(
    DIM,
    "buffered_row_per_s",
    buffered_row_per_s,
    "row/s",
    "single buffered 2PC + per-chunk local batch_get RYOW",
  );
  report.push(
    DIM,
    "buffered_peak_heap",
    buffered_peak_byte as f64,
    "B",
    "thread heap incl. mock store",
  );
  report.push(
    DIM,
    "buffered_buffer_byte",
    buffered_buffer_byte as f64,
    "B",
    "transaction buffer only",
  );
  report.push(
    DIM,
    "rows_per_shape",
    scale.batch_row_cnt as f64,
    "row",
    String::new(),
  );

  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "pipelined",
    metric: "row_per_s",
    value: pipelined_row_per_s,
    unit: "row/s",
    baseline: pipelined_row_per_s,
    note: "baseline; per-chunk flushed RYOW",
  });
  report.push_ablation(AblationSpec {
    dimension: DIM,
    variant: "buffered_2pc",
    metric: "row_per_s",
    value: buffered_row_per_s,
    unit: "row/s",
    baseline: pipelined_row_per_s,
    note: "single-transaction buffer, same RYOW checks",
  });

  let buffer_max = pipelined_buffer_byte.max(buffered_buffer_byte);
  report.check(
    "batch_buffer_budget",
    buffer_max < RSS_LIMIT_BYTE,
    format!("transaction buffer {buffer_max} B < {RSS_LIMIT_BYTE} B"),
  );
  let peak_max = pipelined_peak_byte.max(buffered_peak_byte);
  report.check(
    "batch_rss_budget",
    peak_max < RSS_LIMIT_BYTE,
    format!("thread heap {peak_max} B < {RSS_LIMIT_BYTE} B"),
  );
  report.check(
    "batch_pipelined_flush",
    pipelined_row_per_s > 0.0 && buffered_row_per_s > 0.0,
    format!(
      "pipelined {} row/s, buffered {} row/s",
      pipelined_row_per_s, buffered_row_per_s
    ),
  );

  Ok(BatchOut {
    pipelined_row_per_s,
    pipelined_peak_byte,
    pipelined_buffer_byte,
    buffered_row_per_s,
    buffered_peak_byte,
    buffered_buffer_byte,
    row_cnt: scale.batch_row_cnt,
  })
}
