//! Orchestration of the independent mixed-object S3 benchmark.
//!
//! One run creates an isolated bucket, seeds the deterministic object set,
//! proves read-your-own-write visibility, sweeps the
//! `(size, distribution, mix, concurrency)` matrix with a cold round, a warm
//! pre-read and the warm rounds, audits the cancel-after-first-chunk paths,
//! measures the `O(C * N)` and `O(C * W)` memory models and releases only the
//! resources it created.

use std::{
  cell::RefCell,
  future::Future,
  hint::black_box,
  io, process,
  rc::Rc,
  result::Result as CoreResult,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use hio::{RuntimeBuilder, spawn_local, time::sleep};
use ihash::{HashSet, HashSetExt};

use crate::{
  alloc::{begin_peak, measure_peak, peak_since},
  error::{Error, Result},
  hist::Hist,
  report::safe_ratio,
  s3::{
    client::{ByteRange, ListOutcome, OpRecord, S3Client, is_success},
    config::{RoundPhase, S3BenchConfig, key_index, payload_seed, preflight_object_budget},
    report::{
      CancelAudit, CleanupInventory, GroupKey, GroupSummary, MemoryModelAblation, RoundSample,
      S3BenchReport,
    },
    sigv4::fill_payload_chunk,
    telemetry::{
      BottleneckKind, ResourceDelta, ResourceSnapshot, SaturationCheck, classify_bottleneck,
      rss_byte_per_obj, snapshot,
    },
  },
};

/// Seed and cleanup workers per run.
const SEED_CONCURRENCY: usize = 32;
/// Warm pre-read workers per group.
const PRE_READ_CONCURRENCY: usize = 4;
/// Smallest operation count of one round before its deadline ends it.
const MIN_OP_PER_WORKER: usize = 1;
/// Sequence stride separating the draws of two workers.
const WORKER_SEQ_STRIDE: u64 = 1_000_003;
/// Settle time after an aborted upload before probing the key.
const SETTLE_MS: u64 = 20;
/// Payload seed of both ablation uploads.
const ABLATION_SEED: u64 = 0xAB1A_7100_0000_0001;
/// Stack prefix of every model buffer that is really written.
const MODEL_TOUCH_BYTE: usize = 4_096;

/// Runs the benchmark on a fresh single-core runtime.
///
/// # Errors
///
/// Returns a runtime, configuration, transport or protocol failure.
pub fn run_in_runtime(config: &S3BenchConfig) -> Result<S3BenchReport> {
  let rt = RuntimeBuilder::new()
    .build()
    .map_err(|err| Error::Wire(format!("s3 runtime: {err}")))?;
  rt.block_on(Box::pin(run(config)))
}

/// Runs the benchmark inside the active runtime.
///
/// # Errors
///
/// Returns a configuration, transport or protocol failure.
pub async fn run(config: &S3BenchConfig) -> Result<S3BenchReport> {
  config.validate()?;
  preflight_object_budget(config)?;
  let bucket = isolated_bucket(&config.bucket);
  let mut admin = client_of(config, &bucket)?;
  let created = admin.create_bucket().await?;
  if !is_success(created.status) {
    return Err(Error::Wire(format!(
      "create isolated bucket {bucket} failed with status {}",
      created.status
    )));
  }
  let before_seed = snapshot();
  let seeded_obj_cnt = seed_objects(config, &bucket).await?;
  let after_seed = snapshot();
  let seed_rss_delta_byte = checked_rss_delta(&before_seed, &after_seed);
  let rss_byte_per_obj = rss_byte_per_obj(seed_rss_delta_byte, seeded_obj_cnt);
  let (ryow_passed, ryow_checked_cnt, ryow_detail) = ryow_check(config, &bucket).await?;
  let group_li = measure_matrix(config, &bucket).await?;
  let cancel = if config.cancel {
    cancel_audit(config, &bucket).await?
  } else {
    CancelAudit::skipped()
  };
  let ablation = memory_ablation(config, &bucket).await?;
  let cleanup = if config.cleanup {
    cleanup_bucket(config, &bucket, seeded_obj_cnt).await?
  } else {
    retained_inventory(&bucket, seeded_obj_cnt)
  };
  let mut report = S3BenchReport::new(config, &bucket, seeded_obj_cnt);
  report.ryow_passed = ryow_passed;
  report.ryow_checked_cnt = ryow_checked_cnt;
  report.ryow_detail = ryow_detail;
  report.seed_rss_delta_byte = seed_rss_delta_byte;
  report.rss_byte_per_obj = rss_byte_per_obj;
  report.group_li = group_li;
  report.ablation = ablation;
  report.cancel = cancel;
  report.cleanup = cleanup;
  Ok(report)
}

/// Builds one client for the configured endpoint and bucket.
fn client_of(config: &S3BenchConfig, bucket: &str) -> Result<S3Client> {
  S3Client::new(
    &config.host,
    config.port,
    bucket,
    &config.region,
    &config.access_key,
    &config.secret_key,
  )
}

/// Isolated bucket name carrying a process and time nonce.
fn isolated_bucket(prefix: &str) -> String {
  let pid = u64::from(process::id());
  let now = SystemTime::now()
    .duration_since(UNIX_EPOCH)
    .map(|dur| dur.as_nanos() as u64)
    .unwrap_or_default();
  let nonce = pid
    .wrapping_mul(0x9E37_79B9)
    .wrapping_add(now & 0xffff_ffff);
  let suffix = format!("-{:08x}", nonce as u32);
  let max_prefix = 63_usize.saturating_sub(suffix.len());
  let trimmed: String = prefix.chars().take(max_prefix).collect();
  format!("{trimmed}{suffix}")
}

/// Largest configured client concurrency.
fn max_concurrency(config: &S3BenchConfig) -> usize {
  config.concurrency_li.iter().copied().max().unwrap_or(1)
}

/// Number of concurrent seeding workers.
fn seed_worker_cnt(config: &S3BenchConfig) -> usize {
  max_concurrency(config).clamp(1, SEED_CONCURRENCY)
}

/// Number of concurrent warm pre-read workers.
fn pre_read_worker_cnt(config: &S3BenchConfig) -> usize {
  max_concurrency(config).clamp(1, PRE_READ_CONCURRENCY)
}

/// Seeds every deterministic object of the configuration.
async fn seed_objects(config: &S3BenchConfig, bucket: &str) -> Result<usize> {
  let workers = seed_worker_cnt(config);
  let mut handle_li = Vec::with_capacity(workers);
  for worker_idx in 0..workers {
    let cfg = config.clone();
    let bucket = bucket.to_owned();
    handle_li.push(spawn_local(async move {
      seed_worker(&cfg, &bucket, worker_idx, workers).await
    }));
  }
  let mut seeded = 0_usize;
  for handle in handle_li {
    let count = handle.await.map_err(join_err)??;
    seeded += count;
  }
  if seeded != config.obj_cnt as usize {
    return Err(Error::Wire(format!(
      "seeded {seeded} objects, expected {}",
      config.obj_cnt
    )));
  }
  Ok(seeded)
}

/// Seeds the objects assigned to one worker.
async fn seed_worker(
  config: &S3BenchConfig,
  bucket: &str,
  worker_idx: usize,
  workers: usize,
) -> Result<usize> {
  let mut client = client_of(config, bucket)?;
  let mut seeded = 0_usize;
  let mut index = worker_idx as u64;
  while index < config.obj_cnt {
    let key = config.key_of(index);
    let size = config.size_of(index);
    let seed = payload_seed(index);
    let record = client
      .put_object_streamed(&key, size, seed, config.stream_window_bytes)
      .await?;
    if !is_success(record.status) || !record.digest_ok {
      return Err(Error::Wire(format!(
        "seed {key} failed with status {} digest_ok={}",
        record.status, record.digest_ok
      )));
    }
    seeded += 1;
    index += workers as u64;
  }
  Ok(seeded)
}

/// Re-reads one object of every size class after seeding.
async fn ryow_check(config: &S3BenchConfig, bucket: &str) -> Result<(bool, usize, String)> {
  let mut client = client_of(config, bucket)?;
  let check_cnt = config.size_li.len().min(config.obj_cnt as usize).max(1);
  let mut checked = 0_usize;
  let mut passed = true;
  let mut detail = String::new();
  for size_idx in 0..check_cnt {
    let index = config.class_object_index(size_idx, 0);
    let key = config.key_of(index);
    let size = config.size_of(index);
    let seed = payload_seed(index);
    let head = client.head_object(&key).await?;
    let head_ok = is_success(head.record.status) && head.content_length == Some(size as u64);
    let get = client.get_object_streamed(&key, size, seed).await?;
    let get_ok = is_success(get.status) && get.digest_ok && get.bytes == size as u64;
    checked += 1;
    if !(head_ok && get_ok) {
      passed = false;
      detail.push_str(&format!(
        "{key} head_ok={head_ok} get_ok={get_ok} status={} length={:?}; ",
        get.status, head.content_length
      ));
    }
  }
  if passed {
    detail = String::from("head length and streamed digest matched");
  }
  Ok((passed, checked, detail))
}

/// Measures every combination of the configured matrix.
async fn measure_matrix(config: &S3BenchConfig, bucket: &str) -> Result<Vec<GroupSummary>> {
  let mut out = Vec::with_capacity(config.group_cnt());
  for (size_idx, &size_byte) in config.size_li.iter().enumerate() {
    for &dist in &config.dist_li {
      for &mix in &config.mix_li {
        for &concurrency in &config.concurrency_li {
          let key = GroupKey {
            size_byte,
            dist,
            mix,
            concurrency,
          };
          let summary = measure_group(config, bucket, &key, size_idx).await?;
          out.push(summary);
        }
      }
    }
  }
  Ok(out)
}

/// Measures one group: cold round, warm pre-read, then the warm rounds.
async fn measure_group(
  config: &S3BenchConfig,
  bucket: &str,
  key: &GroupKey,
  size_idx: usize,
) -> Result<GroupSummary> {
  let cold = measure_round(config, bucket, key, size_idx, RoundPhase::Cold, 0).await?;
  pre_read(config, bucket, size_idx).await?;
  let mut warm_li = Vec::with_capacity(config.round_cnt);
  let mut throughput_li = Vec::with_capacity(config.round_cnt);
  for round_idx in 0..config.round_cnt {
    let sample = measure_round(config, bucket, key, size_idx, RoundPhase::Warm, round_idx).await?;
    throughput_li.push(sample.throughput_byte_s);
    warm_li.push(sample);
  }
  let warm = median_sample(&warm_li);
  let median_throughput_byte_s = warm.throughput_byte_s;
  let min = throughput_li.iter().copied().fold(f64::INFINITY, f64::min);
  let max = throughput_li
    .iter()
    .copied()
    .fold(f64::NEG_INFINITY, f64::max);
  let fluctuation_pct = if median_throughput_byte_s > 0.0 && min.is_finite() && max.is_finite() {
    (max - min) / median_throughput_byte_s * 100.0
  } else {
    0.0
  };
  let cold_vs_warm_ratio = safe_ratio(cold.throughput_byte_s, median_throughput_byte_s);
  let bottleneck = warm.bottleneck;
  let warm_round_cnt = warm_li.len();
  Ok(GroupSummary {
    key: *key,
    cold,
    warm,
    median_throughput_byte_s,
    fluctuation_pct,
    cold_vs_warm_ratio,
    bottleneck,
    warm_round_cnt,
    warm_throughput_li: throughput_li,
  })
}

/// Builds the representative warm sample of a group.
fn median_sample(round_li: &[RoundSample]) -> RoundSample {
  let mut sorted_idx: Vec<usize> = (0..round_li.len()).collect();
  sorted_idx.sort_by(|lhs, rhs| {
    round_li[*lhs]
      .throughput_byte_s
      .total_cmp(&round_li[*rhs].throughput_byte_s)
  });
  let mid = sorted_idx[sorted_idx.len() / 2];
  let mut out = round_li[mid].clone();
  out.round_idx = 0;
  out.op_cnt = round_li.iter().map(|round| round.op_cnt).sum();
  out.err_cnt = round_li.iter().map(|round| round.err_cnt).sum();
  out.socket_error_cnt = round_li.iter().map(|round| round.socket_error_cnt).sum();
  out.byte_cnt = round_li.iter().map(|round| round.byte_cnt).sum();
  out.elapsed_s = round_li
    .iter()
    .map(|round| round.elapsed_s)
    .sum::<f64>()
    .max(1.0e-9);
  out.saturation.socket_error_cnt = out.socket_error_cnt;
  out.saturation.valid = round_li.iter().all(|round| round.saturation.valid);
  if !out.saturation.valid {
    out.bottleneck = if round_li.iter().any(|round| round.saturation.saturated()) {
      BottleneckKind::ClientSaturated
    } else {
      BottleneckKind::Unclassified
    };
  }
  out
}

/// Reads every object of one size class once before the warm rounds.
async fn pre_read(config: &S3BenchConfig, bucket: &str, size_idx: usize) -> Result<()> {
  let workers = pre_read_worker_cnt(config);
  let mut handle_li = Vec::with_capacity(workers);
  for worker_idx in 0..workers {
    let cfg = config.clone();
    let bucket = bucket.to_owned();
    handle_li.push(spawn_local(async move {
      pre_read_worker(&cfg, &bucket, size_idx, worker_idx, workers).await
    }));
  }
  for handle in handle_li {
    handle.await.map_err(join_err)??;
  }
  Ok(())
}

/// Pre-reads the objects assigned to one worker.
async fn pre_read_worker(
  config: &S3BenchConfig,
  bucket: &str,
  size_idx: usize,
  worker_idx: usize,
  workers: usize,
) -> Result<()> {
  let mut client = client_of(config, bucket)?;
  let class_cnt = config.class_cnt();
  let mut ordinal = worker_idx as u64;
  while ordinal < class_cnt {
    let index = config.class_object_index(size_idx, ordinal);
    let key = config.key_of(index);
    let size = config.size_of(index);
    let seed = payload_seed(index);
    let record = client.get_object_streamed(&key, size, seed).await?;
    if !is_success(record.status) || !record.digest_ok {
      return Err(Error::Wire(format!(
        "pre-read {key} failed with status {} digest_ok={}",
        record.status, record.digest_ok
      )));
    }
    ordinal += workers as u64;
  }
  Ok(())
}

/// Measures one round of one group with `key.concurrency` workers.
async fn measure_round(
  config: &S3BenchConfig,
  bucket: &str,
  key: &GroupKey,
  size_idx: usize,
  phase: RoundPhase,
  round_idx: usize,
) -> Result<RoundSample> {
  let before = snapshot();
  let heap_base = begin_peak();
  let start = Instant::now();
  let duration = Duration::from_secs(config.round_secs);
  let workers = key.concurrency;
  let mut handle_li = Vec::with_capacity(workers);
  for worker_idx in 0..workers {
    let cfg = config.clone();
    let bucket = bucket.to_owned();
    let group = *key;
    handle_li.push(spawn_local(async move {
      run_worker(&cfg, &bucket, &group, size_idx, worker_idx, duration).await
    }));
  }
  let mut op_cnt = 0_u64;
  let mut byte_cnt = 0_u64;
  let mut err_cnt = 0_u64;
  let mut socket_error_cnt = 0_u64;
  let mut total_hist = Hist::new()?;
  let mut first_hist = Hist::new()?;
  for handle in handle_li {
    let worker = handle.await.map_err(join_err)??;
    socket_error_cnt += worker.socket_error_cnt;
    for record in &worker.op_li {
      op_cnt += 1;
      byte_cnt += record.bytes;
      if !is_success(record.status) || record.cancelled || !record.digest_ok {
        err_cnt += 1;
      }
      total_hist.record_ns(record.last_byte_ns.max(1))?;
      first_hist.record_ns(record.first_byte_ns.max(1))?;
    }
  }
  let elapsed_s = start.elapsed().as_secs_f64().max(1.0e-9);
  let after = snapshot();
  let mut resource = ResourceDelta::between(&before, &after, elapsed_s);
  resource.heap_peak_byte = peak_since(heap_base);
  let saturation = SaturationCheck::from_delta(&resource, op_cnt, socket_error_cnt);
  let bottleneck = classify_bottleneck(&saturation, &resource);
  let total = total_hist.summary();
  let first = first_hist.summary();
  Ok(RoundSample {
    phase,
    round_idx,
    op_cnt,
    err_cnt,
    socket_error_cnt,
    byte_cnt,
    elapsed_s,
    p50_us: total.p50_us,
    p95_us: total.p95_us,
    p99_us: total.p99_us,
    first_byte_p50_us: first.p50_us,
    first_byte_p99_us: first.p99_us,
    throughput_byte_s: safe_ratio(byte_cnt as f64, elapsed_s),
    saturation,
    bottleneck,
    resource,
  })
}

/// Operations one worker completed in a round.
struct WorkerOut {
  /// Recorded requests.
  op_li: Vec<OpRecord>,
  /// Socket-level failures.
  socket_error_cnt: u64,
}

/// Runs one closed-loop worker until the round deadline passes.
async fn run_worker(
  config: &S3BenchConfig,
  bucket: &str,
  group: &GroupKey,
  size_idx: usize,
  worker_idx: usize,
  duration: Duration,
) -> Result<WorkerOut> {
  let mut client = client_of(config, bucket)?;
  let deadline = Instant::now() + duration;
  let size = group.size_byte;
  let mut seq = worker_idx as u64 * WORKER_SEQ_STRIDE;
  let mut out = WorkerOut {
    op_li: Vec::new(),
    socket_error_cnt: 0,
  };
  loop {
    let ordinal = key_index(config.class_cnt(), group.dist, seq);
    let index = config.class_object_index(size_idx, ordinal);
    let key_name = config.key_of(index);
    let seed = payload_seed(index);
    let result = if group.mix.selects_read(seq) {
      client.get_object_streamed(&key_name, size, seed).await
    } else {
      client
        .put_object_streamed(&key_name, size, seed, config.stream_window_bytes)
        .await
    };
    match result {
      Ok(record) => out.op_li.push(record),
      Err(_) => out.socket_error_cnt += 1,
    }
    seq += 1;
    if Instant::now() >= deadline && out.op_li.len() >= MIN_OP_PER_WORKER {
      break;
    }
  }
  Ok(out)
}

/// One page listing result.
#[derive(Debug, Clone, PartialEq)]
pub struct KeyList {
  /// Listed keys.
  pub key_li: Vec<String>,
  /// Status of the final page request.
  pub status: u16,
}

/// Follows `ListObjectsV2` continuation tokens until the listing ends.
///
/// The page budget scales with `expected_obj_cnt` instead of silently truncating
/// large listings. A missing or repeated continuation token fails closed, as
/// does exceeding the page budget while the server still reports more pages.
///
/// # Errors
///
/// Returns a protocol failure when a page request fails or the continuation
/// chain is inconsistent.
pub async fn collect_listed_pages<F, Fut>(
  expected_obj_cnt: usize,
  mut fetch_page: F,
) -> Result<KeyList>
where
  F: FnMut(Option<String>) -> Fut,
  Fut: Future<Output = Result<ListOutcome>>,
{
  let max_pages = expected_obj_cnt.saturating_mul(2).max(4_096);
  let mut key_li = Vec::new();
  let mut seen_tokens: HashSet<String> = HashSet::new();
  let mut token: Option<String> = None;
  let mut page_cnt = 0_usize;
  loop {
    if page_cnt >= max_pages {
      return Err(Error::Wire(format!(
        "s3 list exceeded {max_pages} pages for {expected_obj_cnt} expected objects"
      )));
    }
    let page = fetch_page(token.take()).await?;
    page_cnt += 1;
    let status = page.record.status;
    if !is_success(status) {
      return Ok(KeyList { key_li, status });
    }
    key_li.extend(page.key_li);
    if !page.truncated {
      return Ok(KeyList { key_li, status });
    }
    let Some(next_token) = page.next_token else {
      return Err(Error::Wire(format!(
        "s3 list marked truncated at page {page_cnt} without continuation token"
      )));
    };
    if !seen_tokens.insert(next_token.clone()) {
      return Err(Error::Wire(format!(
        "s3 list repeated continuation token at page {page_cnt}"
      )));
    }
    token = Some(next_token);
  }
}

/// Follows `ListObjectsV2` continuation tokens for one client bucket.
async fn list_all_keys(client: &mut S3Client, expected_obj_cnt: usize) -> Result<KeyList> {
  let shared = Rc::new(RefCell::new(Some(client)));
  collect_listed_pages(expected_obj_cnt, move |token| {
    let shared = Rc::clone(&shared);
    async move {
      let Some(client) = shared.borrow_mut().take() else {
        return Err(Error::Wire(String::from("s3 list client unavailable")));
      };
      let result = client.list_objects_v2(token.as_deref()).await;
      let _ = shared.borrow_mut().replace(client);
      result
    }
  })
  .await
}

/// Audits both cancel-after-first-chunk paths and the consistency re-read.
async fn cancel_audit(config: &S3BenchConfig, bucket: &str) -> Result<CancelAudit> {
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
async fn memory_ablation(config: &S3BenchConfig, bucket: &str) -> Result<MemoryModelAblation> {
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

/// Releases only the isolated bucket of this run and verifies the inventory.
async fn cleanup_bucket(
  config: &S3BenchConfig,
  bucket: &str,
  seeded_obj_cnt: usize,
) -> Result<CleanupInventory> {
  let mut client = client_of(config, bucket)?;
  let listed = list_all_keys(&mut client, seeded_obj_cnt).await?;
  let listed_obj_cnt = listed.key_li.len();
  let deleted_obj_cnt = delete_keys(config, bucket, &listed.key_li).await?;
  let remaining = list_all_keys(&mut client, seeded_obj_cnt).await?;
  let remaining_obj_cnt = remaining.key_li.len() * usize::from(is_success(remaining.status));
  if deleted_obj_cnt != listed_obj_cnt || remaining_obj_cnt != 0 {
    return Err(Error::Wire(format!(
      "cleanup incomplete: listed {listed_obj_cnt} deleted {deleted_obj_cnt} remaining {remaining_obj_cnt}"
    )));
  }
  let deleted = client.delete_bucket().await?;
  let after_delete = list_all_keys(&mut client, 0).await?;
  let bucket_deleted = is_success(deleted.status) && after_delete.status == 404;
  let clean = bucket_deleted && listed_obj_cnt == seeded_obj_cnt;
  Ok(CleanupInventory {
    bucket: bucket.to_owned(),
    seeded_obj_cnt,
    listed_obj_cnt,
    deleted_obj_cnt,
    remaining_obj_cnt,
    bucket_deleted,
    clean,
  })
}

/// Deletes every listed key across worker shards of one client bucket.
async fn delete_keys(config: &S3BenchConfig, bucket: &str, key_li: &[String]) -> Result<usize> {
  if key_li.is_empty() {
    return Ok(0);
  }
  let workers = seed_worker_cnt(config).min(key_li.len());
  let shared_key_li = Rc::new(key_li.to_vec());
  let mut handle_li = Vec::with_capacity(workers);
  for worker_idx in 0..workers {
    let cfg = config.clone();
    let bucket = bucket.to_owned();
    let shared = Rc::clone(&shared_key_li);
    handle_li.push(spawn_local(async move {
      let mut client = client_of(&cfg, &bucket)?;
      let mut deleted = 0_usize;
      let mut idx = worker_idx;
      while idx < shared.len() {
        let record = client.delete_object(&shared[idx]).await?;
        if is_success(record.status) || record.status == 404 {
          deleted += 1;
        }
        idx += workers;
      }
      Ok::<usize, Error>(deleted)
    }));
  }
  let mut deleted = 0_usize;
  for handle in handle_li {
    deleted += handle.await.map_err(join_err)??;
  }
  Ok(deleted)
}

/// Checked RSS difference of two snapshots, absent when either sample is missing.
fn checked_rss_delta(before: &ResourceSnapshot, after: &ResourceSnapshot) -> Option<i64> {
  let before = i64::try_from(before.rss_byte?).ok()?;
  let after = i64::try_from(after.rss_byte?).ok()?;
  after.checked_sub(before)
}

/// Inventory of a run that keeps its isolated bucket.
fn retained_inventory(bucket: &str, seeded_obj_cnt: usize) -> CleanupInventory {
  CleanupInventory {
    bucket: bucket.to_owned(),
    seeded_obj_cnt,
    remaining_obj_cnt: seeded_obj_cnt,
    ..CleanupInventory::default()
  }
}

/// Wraps a worker join failure.
fn join_err(err: io::Error) -> Error {
  Error::Wire(format!("s3 worker join: {err}"))
}
