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
  io, process,
  rc::Rc,
  time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use hio::{RuntimeBuilder, spawn_local};
use ihash::{HashSet, HashSetExt};

use crate::{
  alloc::{begin_peak, peak_since},
  error::{Error, Result},
  hist::Hist,
  report::safe_ratio,
  s3::{
    audit::{cancel_audit, memory_ablation},
    cleanup::{cleanup_bucket, retained_inventory},
    client::{ListOutcome, OpRecord, S3Client, is_success},
    config::{
      PATTERN_CONTRAST_BYTE, RoundPhase, S3BenchConfig, key_index, payload_seed,
      preflight_object_budget,
    },
    report::{CancelAudit, GroupKey, GroupSummary, RoundSample, S3BenchReport},
    telemetry::{
      BottleneckKind, ResourceDelta, ResourceSnapshot, SaturationCheck, classify_bottleneck,
      rss_byte_per_obj, snapshot,
    },
    tier_amp::{
      PayloadPattern, PlacementTier, S3RunOpt, ServerWriteAmpDelta, TierAmpSample,
      fetch_server_metrics, run_pattern_contrast,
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

/// Target size class, byte pattern, and key prefix for a round worker pass.
#[derive(Debug, Clone, Copy)]
pub(super) struct RoundTarget {
  /// Size class index inside [`S3BenchConfig::size_li`].
  pub(super) size_idx: usize,
  /// Byte pattern generated and verified for each payload.
  pub(super) pattern: PayloadPattern,
  /// Key prefix separating standard (`obj`) and pattern-contrast (`rep`) keys.
  pub(super) prefix: &'static str,
}

/// Exact client logical write totals emitted during a seeding or measurement span.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct WriteTotals {
  /// Successful uploaded payload bytes.
  pub(super) bytes: u64,
  /// Successful uploaded object operations.
  pub(super) ops: u64,
}

impl WriteTotals {
  /// Accumulates `other` into `self`.
  pub(super) fn add(&mut self, other: Self) {
    self.bytes = self.bytes.saturating_add(other.bytes);
    self.ops = self.ops.saturating_add(other.ops);
  }
}

/// Runs the benchmark on a fresh single-core runtime.
///
/// # Errors
///
/// Returns a runtime, configuration, transport or protocol failure.
pub fn run_in_runtime(config: &S3BenchConfig) -> Result<S3BenchReport> {
  run_in_runtime_with_opt(config, &S3RunOpt::for_config(config))
}

/// Runs the benchmark with explicit [`S3RunOpt`] on a fresh single-core runtime.
///
/// # Errors
///
/// Returns a runtime, configuration, transport or protocol failure.
pub fn run_in_runtime_with_opt(config: &S3BenchConfig, opt: &S3RunOpt) -> Result<S3BenchReport> {
  let rt = RuntimeBuilder::new()
    .build()
    .map_err(|err| Error::Wire(format!("s3 runtime: {err}")))?;
  rt.block_on(Box::pin(run_with_opt(config, opt)))
}

/// Runs the benchmark inside the active runtime.
///
/// # Errors
///
/// Returns a configuration, transport or protocol failure.
pub async fn run(config: &S3BenchConfig) -> Result<S3BenchReport> {
  run_with_opt(config, &S3RunOpt::for_config(config)).await
}

/// Runs the benchmark inside the active runtime with explicit [`S3RunOpt`].
///
/// # Errors
///
/// Returns a configuration, transport or protocol failure.
pub async fn run_with_opt(config: &S3BenchConfig, opt: &S3RunOpt) -> Result<S3BenchReport> {
  config.validate()?;
  preflight_object_budget(config)?;
  let run_before = match opt.admin_port {
    Some(port) => Some(fetch_server_metrics(&config.host, port).await?),
    None => None,
  };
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
  let (mut seeded_obj_cnt, mut total_writes) = seed_objects(config, &bucket).await?;
  let after_seed = snapshot();
  let seed_rss_delta_byte = checked_rss_delta(&before_seed, &after_seed);
  let rss_byte_per_obj = rss_byte_per_obj(seed_rss_delta_byte, seeded_obj_cnt);
  let (ryow_passed, ryow_checked_cnt, ryow_detail) = ryow_check(config, &bucket).await?;
  let (group_li, mut tier_amp_li, matrix_writes) =
    measure_matrix_with_opt(config, &bucket, opt).await?;
  total_writes.add(matrix_writes);
  if opt.compare_64k_patterns
    && let Some(idx) = config.size_pos(PATTERN_CONTRAST_BYTE)
  {
    let (extra_seeded, extra_tier_li, contrast_writes) =
      run_pattern_contrast(config, &bucket, opt, idx).await?;
    seeded_obj_cnt += extra_seeded;
    total_writes.add(contrast_writes);
    tier_amp_li.extend(extra_tier_li);
  }
  let server_write_amp = match (opt.admin_port, run_before) {
    (Some(port), Some(ref pre)) => {
      let post = fetch_server_metrics(&config.host, port).await?;
      Some(ServerWriteAmpDelta::from_samples(
        pre,
        &post,
        total_writes.bytes,
        total_writes.ops,
      ))
    }
    _ => None,
  };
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
  report.tier_amp_li = tier_amp_li;
  report.server_write_amp = server_write_amp;
  report.ablation = ablation;
  report.cancel = cancel;
  report.cleanup = cleanup;
  Ok(report)
}

/// Builds one client for the configured endpoint and bucket.
pub(super) fn client_of(config: &S3BenchConfig, bucket: &str) -> Result<S3Client> {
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
pub(super) fn seed_worker_cnt(config: &S3BenchConfig) -> usize {
  max_concurrency(config).clamp(1, SEED_CONCURRENCY)
}

/// Number of concurrent warm pre-read workers.
fn pre_read_worker_cnt(config: &S3BenchConfig) -> usize {
  max_concurrency(config).clamp(1, PRE_READ_CONCURRENCY)
}

/// Seeds every deterministic object of the configuration.
async fn seed_objects(config: &S3BenchConfig, bucket: &str) -> Result<(usize, WriteTotals)> {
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
  let mut writes = WriteTotals::default();
  for handle in handle_li {
    let (count, worker_writes) = handle.await.map_err(join_err)??;
    seeded += count;
    writes.add(worker_writes);
  }
  if seeded != config.obj_cnt as usize {
    return Err(Error::Wire(format!(
      "seeded {seeded} objects, expected {}",
      config.obj_cnt
    )));
  }
  Ok((seeded, writes))
}

/// Seeds the objects assigned to one worker.
async fn seed_worker(
  config: &S3BenchConfig,
  bucket: &str,
  worker_idx: usize,
  workers: usize,
) -> Result<(usize, WriteTotals)> {
  let mut client = client_of(config, bucket)?;
  let mut seeded = 0_usize;
  let mut writes = WriteTotals::default();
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
    writes.bytes = writes.bytes.saturating_add(record.bytes);
    writes.ops = writes.ops.saturating_add(1);
    index += workers as u64;
  }
  Ok((seeded, writes))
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

/// Measures every combination of the configured matrix with optional server `/metrics`.
async fn measure_matrix_with_opt(
  config: &S3BenchConfig,
  bucket: &str,
  opt: &S3RunOpt,
) -> Result<(Vec<GroupSummary>, Vec<TierAmpSample>, WriteTotals)> {
  let collect_tier = opt.admin_port.is_some() || opt.compare_64k_patterns;
  let mut out = Vec::with_capacity(config.group_cnt());
  let mut tier_li = Vec::new();
  let mut matrix_writes = WriteTotals::default();
  for (size_idx, &size_byte) in config.size_li.iter().enumerate() {
    for &dist in &config.dist_li {
      for &mix in &config.mix_li {
        for &concurrency in &config.concurrency_li {
          let before = match opt.admin_port {
            Some(port) => Some(fetch_server_metrics(&config.host, port).await?),
            None => None,
          };
          let key = GroupKey {
            size_byte,
            dist,
            mix,
            concurrency,
          };
          let (summary, group_writes) = measure_group(config, bucket, &key, size_idx).await?;
          matrix_writes.add(group_writes);
          if collect_tier {
            let server_amp = match (opt.admin_port, before) {
              (Some(port), Some(ref pre)) => {
                let post = fetch_server_metrics(&config.host, port).await?;
                Some(ServerWriteAmpDelta::from_samples(
                  pre,
                  &post,
                  group_writes.bytes,
                  group_writes.ops,
                ))
              }
              _ => None,
            };
            tier_li.push(TierAmpSample {
              tier: PlacementTier::for_size(size_byte),
              pattern: PayloadPattern::Uniform,
              summary: summary.clone(),
              server_amp,
            });
          }
          out.push(summary);
        }
      }
    }
  }
  Ok((out, tier_li, matrix_writes))
}

/// Measures one group: cold round, warm pre-read, then the warm rounds.
async fn measure_group(
  config: &S3BenchConfig,
  bucket: &str,
  key: &GroupKey,
  size_idx: usize,
) -> Result<(GroupSummary, WriteTotals)> {
  let target = RoundTarget {
    size_idx,
    pattern: PayloadPattern::Uniform,
    prefix: "obj",
  };
  let (cold, mut writes) =
    measure_round_with_pattern(config, bucket, key, RoundPhase::Cold, 0, target).await?;
  pre_read_with_pattern(config, bucket, target).await?;
  let mut warm_li = Vec::with_capacity(config.round_cnt);
  let mut throughput_li = Vec::with_capacity(config.round_cnt);
  for round_idx in 0..config.round_cnt {
    let (sample, round_writes) =
      measure_round_with_pattern(config, bucket, key, RoundPhase::Warm, round_idx, target).await?;
    writes.add(round_writes);
    throughput_li.push(sample.throughput_byte_s);
    warm_li.push(sample);
  }
  Ok((summarize_group(*key, cold, warm_li, throughput_li), writes))
}

/// Aggregates cold and warm round samples into one [`GroupSummary`].
pub(super) fn summarize_group(
  key: GroupKey,
  cold: RoundSample,
  warm_li: Vec<RoundSample>,
  throughput_li: Vec<f64>,
) -> GroupSummary {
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
  GroupSummary {
    key,
    cold,
    warm,
    median_throughput_byte_s,
    fluctuation_pct,
    cold_vs_warm_ratio,
    bottleneck,
    warm_round_cnt,
    warm_throughput_li: throughput_li,
  }
}

/// Selects the representative warm round of a group without mixing round scopes.
///
/// When every warm round is valid and error-free, returns the median-throughput
/// round verbatim so `op_cnt`, `byte_cnt`, `elapsed_s`, throughput, and
/// percentiles come from the same measurement window. If any round failed or
/// saturated, preserves the worst failing round verbatim instead of hiding it.
fn median_sample(round_li: &[RoundSample]) -> RoundSample {
  let Some(first) = round_li.first() else {
    return RoundSample {
      phase: RoundPhase::Warm,
      round_idx: 0,
      op_cnt: 0,
      err_cnt: 0,
      socket_error_cnt: 0,
      byte_cnt: 0,
      elapsed_s: 0.0,
      p50_us: 0.0,
      p95_us: 0.0,
      p99_us: 0.0,
      first_byte_p50_us: 0.0,
      first_byte_p99_us: 0.0,
      throughput_byte_s: 0.0,
      saturation: SaturationCheck {
        cpu_util: 0.0,
        socket_error_cnt: 0,
        valid: false,
      },
      bottleneck: BottleneckKind::Unclassified,
      resource: ResourceDelta::default(),
    };
  };
  let is_bad = |round: &RoundSample| {
    !round.saturation.valid || round.err_cnt > 0 || round.socket_error_cnt > 0
  };
  if round_li.iter().any(is_bad) {
    let mut worst = first;
    for round in &round_li[1..] {
      let cur_bad = is_bad(round);
      let worst_bad = is_bad(worst);
      let cur_errs = round.err_cnt.saturating_add(round.socket_error_cnt);
      let worst_errs = worst.err_cnt.saturating_add(worst.socket_error_cnt);
      let worse = (cur_bad && !worst_bad)
        || (cur_bad == worst_bad
          && (cur_errs > worst_errs
            || (cur_errs == worst_errs
              && round
                .throughput_byte_s
                .total_cmp(&worst.throughput_byte_s)
                .is_lt())));
      if worse {
        worst = round;
      }
    }
    return worst.clone();
  }
  let mut sorted_idx: Vec<usize> = (0..round_li.len()).collect();
  sorted_idx.sort_by(|lhs, rhs| {
    round_li[*lhs]
      .throughput_byte_s
      .total_cmp(&round_li[*rhs].throughput_byte_s)
  });
  let mid = sorted_idx[sorted_idx.len() / 2];
  round_li[mid].clone()
}

/// Reads every object of one size class once before the warm rounds.
pub(super) async fn pre_read_with_pattern(
  config: &S3BenchConfig,
  bucket: &str,
  target: RoundTarget,
) -> Result<()> {
  let workers = pre_read_worker_cnt(config);
  let mut handle_li = Vec::with_capacity(workers);
  for worker_idx in 0..workers {
    let cfg = config.clone();
    let bucket = bucket.to_owned();
    handle_li.push(spawn_local(async move {
      pre_read_worker(&cfg, &bucket, worker_idx, workers, target).await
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
  worker_idx: usize,
  workers: usize,
  target: RoundTarget,
) -> Result<()> {
  let mut client = client_of(config, bucket)?;
  let class_cnt = config.class_cnt();
  let mut ordinal = worker_idx as u64;
  while ordinal < class_cnt {
    let index = config.class_object_index(target.size_idx, ordinal);
    let size = config.size_of(index);
    let key = format!("{}/{size}/{index:06}.bin", target.prefix);
    let seed = payload_seed(index);
    let record = client
      .get_object_streamed_pattern(&key, size, seed, target.pattern)
      .await?;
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
pub(super) async fn measure_round_with_pattern(
  config: &S3BenchConfig,
  bucket: &str,
  key: &GroupKey,
  phase: RoundPhase,
  round_idx: usize,
  target: RoundTarget,
) -> Result<(RoundSample, WriteTotals)> {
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
      run_worker(&cfg, &bucket, &group, worker_idx, duration, target).await
    }));
  }
  let mut op_cnt = 0_u64;
  let mut byte_cnt = 0_u64;
  let mut err_cnt = 0_u64;
  let mut socket_error_cnt = 0_u64;
  let mut write_totals = WriteTotals::default();
  let mut total_hist = Hist::new()?;
  let mut first_hist = Hist::new()?;
  for handle in handle_li {
    let worker = handle.await.map_err(join_err)??;
    socket_error_cnt += worker.socket_error_cnt;
    for record in &worker.op_li {
      op_cnt += 1;
      let ok = is_success(record.status) && !record.cancelled && record.digest_ok;
      if ok {
        byte_cnt += record.bytes;
        if is_write_op(record.op) {
          write_totals.bytes = write_totals.bytes.saturating_add(record.bytes);
          write_totals.ops = write_totals.ops.saturating_add(1);
        }
      } else {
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
  let sample = RoundSample {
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
  };
  Ok((sample, write_totals))
}

/// Whether `op` is a client write request whose payload adds logical object bytes.
fn is_write_op(op: &str) -> bool {
  op == "put_stream" || op == "put_buffered"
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
  worker_idx: usize,
  duration: Duration,
  target: RoundTarget,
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
    let index = config.class_object_index(target.size_idx, ordinal);
    let key_name = format!("{}/{size}/{index:06}.bin", target.prefix);
    let seed = payload_seed(index);
    let result = if group.mix.selects_read(seq) {
      client
        .get_object_streamed_pattern(&key_name, size, seed, target.pattern)
        .await
    } else {
      client
        .put_object_streamed_pattern(
          &key_name,
          size,
          seed,
          config.stream_window_bytes,
          target.pattern,
        )
        .await
    };
    match result {
      Ok(record) => out.op_li.push(record),
      Err(_) => out.socket_error_cnt += 1,
    }
    seq += 1;
    let attempt_cnt = (out.op_li.len() as u64).saturating_add(out.socket_error_cnt);
    if Instant::now() >= deadline && attempt_cnt >= MIN_OP_PER_WORKER as u64 {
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
pub(super) async fn list_all_keys(
  client: &mut S3Client,
  expected_obj_cnt: usize,
) -> Result<KeyList> {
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

/// Checked RSS difference of two snapshots, absent when either sample is missing.
fn checked_rss_delta(before: &ResourceSnapshot, after: &ResourceSnapshot) -> Option<i64> {
  let before = i64::try_from(before.rss_byte?).ok()?;
  let after = i64::try_from(after.rss_byte?).ok()?;
  after.checked_sub(before)
}

/// Wraps a worker join failure.
pub(super) fn join_err(err: io::Error) -> Error {
  Error::Wire(format!("s3 worker join: {err}"))
}
