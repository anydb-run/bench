//! Cancel-after-first-chunk audit and `O(C * N)` vs `O(C * W)` memory ablation.

use std::{
  hint::black_box,
  result::Result as CoreResult,
  time::{Duration, Instant},
};

use hio::time::sleep;

use crate::{
  alloc::measure_peak,
  error::{Error, Result},
  s3::{
    cleanup::list_all_keys,
    client::{ByteRange, is_success},
    config::{S3BenchConfig, payload_seed},
    report::{CancelAudit, MemoryModelAblation},
    run::client_of,
    sigv4::fill_payload_chunk,
  },
};

/// Settle time after an aborted upload before probing the key.
const SETTLE_MS: u64 = 20;
/// Payload seed of both ablation uploads.
const ABLATION_SEED: u64 = 0xAB1A_7100_0000_0001;
/// Stack prefix of every model buffer that is really written.
const MODEL_TOUCH_BYTE: usize = 4_096;

/// Audits both cancel-after-first-chunk paths and the consistency re-read.
pub(super) async fn cancel_audit(config: &S3BenchConfig, bucket: &str) -> Result<CancelAudit> {
  let mut client = client_of(config, bucket)?;
  let size_idx = config.size_li.len().saturating_sub(1);
  let index = config.class_object_index(size_idx, 0);
  let key_name = config.key_of(index);
  let size = config.size_of(index);
  let seed = payload_seed(index);
  let range = ByteRange {
    start: 0,
    end: size.saturating_sub(1) as u64,
  };
  let range_out = client
    .get_range_aborted_after_first_chunk(&key_name, range, seed)
    .await?;
  let abort_key = format!("aborted/partial-{}.bin", config.obj_cnt);
  let abort_size = size
    .max(config.stream_window_bytes.saturating_mul(2))
    .max(1);
  let put_rec = client
    .put_aborted_after_first_chunk(&abort_key, abort_size, seed)
    .await?;
  // Let the server observe the closed upload socket before probing the key.
  sleep(Duration::from_millis(SETTLE_MS)).await;
  let head = client.head_object(&abort_key).await?;
  let get = client
    .get_object_streamed(&abort_key, abort_size, seed)
    .await?;
  let listed = list_all_keys(&mut client, config.obj_cnt as usize).await?;
  let listed_absent =
    is_success(listed.status) && !listed.key_li.iter().any(|key| key == &abort_key);
  let put_absent_ok = head.record.status == 404 && get.status == 404 && listed_absent;
  let reread = client.get_object_streamed(&key_name, size, seed).await?;
  let reread_ok = is_success(reread.status) && reread.digest_ok && reread.bytes == size as u64;
  let range_ok = matches!(range_out.record.status, 200 | 206)
    && range_out.record.digest_ok
    && range_out.terminal_chunk_absent
    && range_out.record.cancelled;
  let passed = range_ok && put_absent_ok && reread_ok;
  Ok(CancelAudit {
    executed: true,
    key: key_name,
    range_status: range_out.record.status,
    range_prefix_ok: range_out.record.digest_ok,
    range_terminal_chunk_absent: range_out.terminal_chunk_absent,
    range_decoded_byte: range_out.decoded_byte,
    range_content_range: range_out.content_range,
    put_status: put_rec.status,
    put_absent_ok,
    reread_status: reread.status,
    reread_ok,
    passed,
  })
}

/// Measures the `O(C * N)` buffered and `O(C * W)` streamed memory models.
pub(super) async fn memory_ablation(
  config: &S3BenchConfig,
  bucket: &str,
) -> Result<MemoryModelAblation> {
  let client_cnt = config.concurrency_li.iter().copied().max().unwrap_or(1);
  let obj_byte = config.size_li.iter().copied().max().unwrap_or(1);
  let window_byte = config.stream_window_bytes.min(obj_byte).max(1);
  let (_, buffered_peak_byte) = measure_peak(|| -> CoreResult<(), Error> {
    black_box(model_buffers(client_cnt, obj_byte));
    Ok(())
  })?;
  let (_, streamed_peak_byte) = measure_peak(|| -> CoreResult<(), Error> {
    black_box(model_buffers(client_cnt, window_byte));
    Ok(())
  })?;
  let mut client = client_of(config, bucket)?;
  let buffered_key = format!("ablation/buffered-{obj_byte}.bin");
  let start = Instant::now();
  let buffered_rec = client
    .put_object_buffered(&buffered_key, obj_byte, ABLATION_SEED)
    .await?;
  let buffered_time_ns = start.elapsed().as_nanos() as u64;
  let streamed_key = format!("ablation/streamed-{obj_byte}.bin");
  let start = Instant::now();
  let streamed_rec = client
    .put_object_streamed(&streamed_key, obj_byte, ABLATION_SEED, window_byte)
    .await?;
  let streamed_time_ns = start.elapsed().as_nanos() as u64;
  let _ = client.delete_object(&buffered_key).await?;
  let _ = client.delete_object(&streamed_key).await?;
  Ok(MemoryModelAblation {
    client_cnt,
    obj_byte,
    window_byte,
    buffered_peak_byte,
    streamed_peak_byte,
    buffered_time_ns,
    streamed_time_ns,
    buffered_status: buffered_rec.status,
    streamed_status: streamed_rec.status,
  })
}

/// Allocates one retained buffer per concurrent client and touches its front.
fn model_buffers(client_cnt: usize, chunk_byte: usize) -> Vec<Vec<u8>> {
  let mut bufs = Vec::with_capacity(client_cnt);
  for idx in 0..client_cnt {
    let mut buf = vec![0_u8; chunk_byte];
    let touch = chunk_byte.min(MODEL_TOUCH_BYTE);
    fill_payload_chunk(
      ABLATION_SEED,
      (idx as u64).wrapping_mul(chunk_byte as u64),
      &mut buf[..touch],
    );
    bufs.push(buf);
  }
  bufs
}
