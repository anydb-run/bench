//! Workload configuration of the mixed-object S3 benchmark.
//!
//! One configuration drives seeding, the `(size, distribution, mix, concurrency)`
//! matrix and cleanup. Object keys, sizes and payload seeds are pure functions
//! of the object index, so any run is rebuildable from the same configuration.

use std::env;

use crate::{
  error::{Error, Result},
  s3::DEFAULT_STREAM_WINDOW_BYTE,
};

/// Full-run seeded object count.
pub const FULL_OBJ_CNT: u64 = 10_000;
/// Quick-run seeded object count (~105 MiB across all three placement tiers).
pub const QUICK_OBJ_CNT: u64 = 60;
/// Tiered-run seeded object count (~210 MiB across all three placement tiers).
pub const TIERED_OBJ_CNT: u64 = 120;
/// Seconds of one quick-run round.
pub const QUICK_ROUND_SECS: u64 = 3;
/// Seconds of one tiered-run round.
pub const TIERED_ROUND_SECS: u64 = 5;
/// Warm rounds of every group in quick and tiered runs.
pub const LAYERED_ROUND_CNT: usize = 2;
/// Pack tier upper bound in bytes (`1 MiB`).
pub const PACK_THRESHOLD_BYTE: usize = 1024 * 1024;
/// Seeded object count for the tier-boundary adjacent-byte profile.
pub const TIER_BOUNDARY_OBJ_CNT: u64 = 700;
/// Boundary-adjacent byte sizes straddling `16 KiB` inline and `1 MiB` pack edges, plus `64 KiB`.
pub const TIER_BOUNDARY_SIZE_LI: [usize; 7] = [
  16_383, 16_384, 16_385, 65_536, 1_048_575, 1_048_576, 1_048_577,
];
/// Client concurrency levels compared in the tier-boundary profile.
pub const TIER_BOUNDARY_CONCURRENCY_LI: [usize; 2] = [1, 4];
/// Seconds per warm/cold round in the tier-boundary profile.
pub const TIER_BOUNDARY_ROUND_SECS: u64 = 30;
/// Object byte length used for uniform vs repeated compression contrast (`64 KiB`).
pub const PATTERN_CONTRAST_BYTE: usize = 65_536;
/// One-million-object ladder rung.
pub const SMALL_1M_OBJ_CNT: u64 = 1_000_000;
/// Ladder object sizes in bytes, small enough to fit one million objects.
pub const SMALL_1M_SIZE_LI: [usize; 2] = [64, 4_096];
/// Object-count ladder rungs of the scaling report.
pub const S3_LADDER_STEPS: [u64; 3] = [1, FULL_OBJ_CNT, SMALL_1M_OBJ_CNT];
/// Default upper bound of total seeded payload bytes (64 GiB).
pub const DEFAULT_S3_MAX_BYTE: u64 = 64 * 1024 * 1024 * 1024;
/// Smoke seeded object count, small enough for a fast loopback pass.
pub const SMOKE_OBJ_CNT: u64 = 16;
/// Full-run object sizes in bytes.
///
/// `4 KiB` stays below the inline threshold, `64 KiB` crosses it, and
/// `5_200_000` is above the `4 MiB` streaming chunk and spans several stripes.
pub const FULL_SIZE_LI: [usize; 3] = [4_096, 65_536, 5_200_000];
/// Smoke object sizes in bytes, still straddling both thresholds.
pub const SMOKE_SIZE_LI: [usize; 3] = [4_096, 65_536, 4_300_000];
/// Full-run client concurrency list.
pub const FULL_CONCURRENCY_LI: [usize; 3] = [1, 8, 32];
/// Warm rounds of every group in a full run.
pub const FULL_ROUND_CNT: usize = 3;
/// Warm rounds of every group in a smoke run.
pub const SMOKE_ROUND_CNT: usize = 2;
/// Seconds of one full-run round.
pub const FULL_ROUND_SECS: u64 = 60;
/// Seconds of one smoke-run round.
pub const SMOKE_ROUND_SECS: u64 = 1;
/// Default server host.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default S3 gateway port.
pub const DEFAULT_PORT: u16 = 9010;
/// Default signing region.
pub const DEFAULT_REGION: &str = "us-east-1";
/// Default access key identifier.
pub const DEFAULT_ACCESS_KEY: &str = "bench-access";
/// Default secret access key.
pub const DEFAULT_SECRET_KEY: &str = "bench-secret-key";
/// Default isolated bucket prefix.
pub const DEFAULT_BUCKET: &str = "s3-mixed-bench";
/// Share of requests that hits the hot key range.
pub const HOTSPOT_PCT: u64 = 90;
/// Share of the key space that forms the hot range.
pub const HOTSPOT_KEY_PCT: u64 = 10;
/// Mixer salt of the hot key draw.
const HOT_SALT: u64 = 0xA5A5_5A5A_1234_5678;
/// Mixer salt of the cold key draw.
const COLD_SALT: u64 = 0x5A5A_A5A5_8765_4321;
/// Mixer salt of the per-object payload seed.
const SEED_SALT: u64 = 0x5A17_09E0_0000_0001;

/// Key access distribution of one group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AccessDist {
  /// Every key is equally likely.
  Uniform,
  /// Ninety percent of the requests land in the first ten percent of keys.
  Hotspot90,
}

impl AccessDist {
  /// Report and command-line spelling.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Uniform => "uniform",
      Self::Hotspot90 => "hotspot90",
    }
  }

  /// Parses the command-line spelling.
  #[must_use]
  pub fn parse(text: &str) -> Option<Self> {
    match text.trim() {
      "uniform" => Some(Self::Uniform),
      "hotspot90" => Some(Self::Hotspot90),
      _ => None,
    }
  }
}

/// Operation mix of one group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkloadMix {
  /// Every request is a streaming read.
  ReadOnly,
  /// Requests alternate read and streaming write.
  ReadWrite50,
  /// Every request is a streaming write.
  WriteOnly,
}

impl WorkloadMix {
  /// Report and command-line spelling.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::ReadOnly => "read_only",
      Self::ReadWrite50 => "read_write_50",
      Self::WriteOnly => "write_only",
    }
  }

  /// Parses the command-line spelling.
  #[must_use]
  pub fn parse(text: &str) -> Option<Self> {
    match text.trim() {
      "read_only" => Some(Self::ReadOnly),
      "read_write_50" => Some(Self::ReadWrite50),
      "write_only" => Some(Self::WriteOnly),
      _ => None,
    }
  }

  /// Whether the `seq`-th request of this mix reads the object.
  #[must_use]
  pub const fn selects_read(self, seq: u64) -> bool {
    match self {
      Self::ReadOnly => true,
      Self::ReadWrite50 => seq & 1 == 0,
      Self::WriteOnly => false,
    }
  }
}

/// Measured round phase of one group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RoundPhase {
  /// First round after seeding, before any warm pre-read.
  Cold,
  /// Round after the warm pre-read.
  Warm,
}

impl RoundPhase {
  /// Report spelling.
  #[must_use]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Cold => "cold",
      Self::Warm => "warm",
    }
  }
}

/// Every parameter of one mixed-object benchmark run.
#[derive(Debug, Clone, PartialEq)]
pub struct S3BenchConfig {
  /// Result label (`smoke` or `full`).
  pub mode: String,
  /// Server host.
  pub host: String,
  /// Server port.
  pub port: u16,
  /// Signing region.
  pub region: String,
  /// Access key identifier.
  pub access_key: String,
  /// Secret access key.
  pub secret_key: String,
  /// Isolated bucket prefix; the run appends its own nonce.
  pub bucket: String,
  /// Seeded object count.
  pub obj_cnt: u64,
  /// Compared client concurrency, strictly ascending.
  pub concurrency_li: Vec<usize>,
  /// Compared object sizes in bytes.
  pub size_li: Vec<usize>,
  /// Compared key access distributions.
  pub dist_li: Vec<AccessDist>,
  /// Compared operation mixes.
  pub mix_li: Vec<WorkloadMix>,
  /// Warm rounds per group.
  pub round_cnt: usize,
  /// Seconds of every round.
  pub round_secs: u64,
  /// Streaming window budget per in-flight request.
  pub stream_window_bytes: usize,
  /// Whether the cancel-after-first-chunk audit runs.
  pub cancel: bool,
  /// Whether the seeded bucket is released after measurement.
  pub cleanup: bool,
}

impl S3BenchConfig {
  /// Full-run defaults used for the baseline.
  #[must_use]
  pub fn full() -> Self {
    Self {
      mode: String::from("full"),
      host: String::from(DEFAULT_HOST),
      port: DEFAULT_PORT,
      region: String::from(DEFAULT_REGION),
      access_key: String::from(DEFAULT_ACCESS_KEY),
      secret_key: String::from(DEFAULT_SECRET_KEY),
      bucket: String::from(DEFAULT_BUCKET),
      obj_cnt: FULL_OBJ_CNT,
      concurrency_li: FULL_CONCURRENCY_LI.to_vec(),
      size_li: FULL_SIZE_LI.to_vec(),
      dist_li: vec![AccessDist::Uniform, AccessDist::Hotspot90],
      mix_li: vec![
        WorkloadMix::ReadOnly,
        WorkloadMix::ReadWrite50,
        WorkloadMix::WriteOnly,
      ],
      round_cnt: FULL_ROUND_CNT,
      round_secs: FULL_ROUND_SECS,
      stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTE,
      cancel: true,
      cleanup: true,
    }
  }

  /// Quick bounded-scale defaults covering inline, pack, and strip tiers (~105 MiB).
  #[must_use]
  pub fn quick() -> Self {
    Self {
      mode: String::from("quick"),
      host: String::from(DEFAULT_HOST),
      port: DEFAULT_PORT,
      region: String::from(DEFAULT_REGION),
      access_key: String::from(DEFAULT_ACCESS_KEY),
      secret_key: String::from(DEFAULT_SECRET_KEY),
      bucket: String::from(DEFAULT_BUCKET),
      obj_cnt: QUICK_OBJ_CNT,
      concurrency_li: vec![1, 8],
      size_li: FULL_SIZE_LI.to_vec(),
      dist_li: vec![AccessDist::Uniform],
      mix_li: vec![
        WorkloadMix::ReadOnly,
        WorkloadMix::ReadWrite50,
        WorkloadMix::WriteOnly,
      ],
      round_cnt: LAYERED_ROUND_CNT,
      round_secs: QUICK_ROUND_SECS,
      stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTE,
      cancel: true,
      cleanup: true,
    }
  }

  /// Layered multi-concurrency preset covering inline, pack, and strip tiers (~210 MiB).
  #[must_use]
  pub fn tiered() -> Self {
    Self {
      mode: String::from("tiered"),
      host: String::from(DEFAULT_HOST),
      port: DEFAULT_PORT,
      region: String::from(DEFAULT_REGION),
      access_key: String::from(DEFAULT_ACCESS_KEY),
      secret_key: String::from(DEFAULT_SECRET_KEY),
      bucket: String::from(DEFAULT_BUCKET),
      obj_cnt: TIERED_OBJ_CNT,
      concurrency_li: FULL_CONCURRENCY_LI.to_vec(),
      size_li: FULL_SIZE_LI.to_vec(),
      dist_li: vec![AccessDist::Uniform],
      mix_li: vec![
        WorkloadMix::ReadOnly,
        WorkloadMix::ReadWrite50,
        WorkloadMix::WriteOnly,
      ],
      round_cnt: LAYERED_ROUND_CNT,
      round_secs: TIERED_ROUND_SECS,
      stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTE,
      cancel: true,
      cleanup: true,
    }
  }

  /// One-million-object preset with small objects for ladder scaling.
  #[must_use]
  pub fn small_1m() -> Self {
    Self {
      mode: String::from("small-1m"),
      host: String::from(DEFAULT_HOST),
      port: DEFAULT_PORT,
      region: String::from(DEFAULT_REGION),
      access_key: String::from(DEFAULT_ACCESS_KEY),
      secret_key: String::from(DEFAULT_SECRET_KEY),
      bucket: String::from(DEFAULT_BUCKET),
      obj_cnt: SMALL_1M_OBJ_CNT,
      concurrency_li: FULL_CONCURRENCY_LI.to_vec(),
      size_li: SMALL_1M_SIZE_LI.to_vec(),
      dist_li: vec![AccessDist::Uniform, AccessDist::Hotspot90],
      mix_li: vec![
        WorkloadMix::ReadOnly,
        WorkloadMix::ReadWrite50,
        WorkloadMix::WriteOnly,
      ],
      round_cnt: FULL_ROUND_CNT,
      round_secs: FULL_ROUND_SECS,
      stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTE,
      cancel: true,
      cleanup: true,
    }
  }

  /// Tier-boundary preset straddling `16 KiB +/- 1 B`, `1 MiB +/- 1 B`, and `64 KiB`.
  #[must_use]
  pub fn tier_boundary() -> Self {
    Self {
      mode: String::from("tier-boundary"),
      host: String::from(DEFAULT_HOST),
      port: DEFAULT_PORT,
      region: String::from(DEFAULT_REGION),
      access_key: String::from(DEFAULT_ACCESS_KEY),
      secret_key: String::from(DEFAULT_SECRET_KEY),
      bucket: String::from(DEFAULT_BUCKET),
      obj_cnt: TIER_BOUNDARY_OBJ_CNT,
      concurrency_li: TIER_BOUNDARY_CONCURRENCY_LI.to_vec(),
      size_li: TIER_BOUNDARY_SIZE_LI.to_vec(),
      dist_li: vec![AccessDist::Uniform],
      mix_li: vec![WorkloadMix::ReadWrite50, WorkloadMix::WriteOnly],
      round_cnt: FULL_ROUND_CNT,
      round_secs: TIER_BOUNDARY_ROUND_SECS,
      stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTE,
      cancel: true,
      cleanup: true,
    }
  }

  /// Smoke defaults for a fast loopback verification pass.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
      mode: String::from("smoke"),
      host: String::from(DEFAULT_HOST),
      port: DEFAULT_PORT,
      region: String::from(DEFAULT_REGION),
      access_key: String::from(DEFAULT_ACCESS_KEY),
      secret_key: String::from(DEFAULT_SECRET_KEY),
      bucket: String::from(DEFAULT_BUCKET),
      obj_cnt: SMOKE_OBJ_CNT,
      concurrency_li: vec![1, 8],
      size_li: SMOKE_SIZE_LI.to_vec(),
      dist_li: vec![AccessDist::Uniform],
      mix_li: vec![
        WorkloadMix::ReadOnly,
        WorkloadMix::ReadWrite50,
        WorkloadMix::WriteOnly,
      ],
      round_cnt: SMOKE_ROUND_CNT,
      round_secs: SMOKE_ROUND_SECS,
      stream_window_bytes: DEFAULT_STREAM_WINDOW_BYTE,
      cancel: true,
      cleanup: true,
    }
  }

  /// Rejects configurations that cannot produce a comparable measurement.
  ///
  /// # Errors
  ///
  /// Returns an input error naming the first invalid field.
  pub fn validate(&self) -> Result<()> {
    if self.host.trim().is_empty() {
      return Err(input_err("host must not be empty"));
    }
    if self.port == 0 {
      return Err(input_err("port must be positive"));
    }
    for (label, value) in [
      ("region", &self.region),
      ("access_key", &self.access_key),
      ("secret_key", &self.secret_key),
      ("bucket", &self.bucket),
    ] {
      if value.trim().is_empty() {
        return Err(input_err(format!("{label} must not be empty")));
      }
    }
    if !self.bucket_valid() {
      return Err(input_err(format!(
        "bucket {} must contain only ASCII letters, digits, '-' or '.'",
        self.bucket
      )));
    }
    if self.obj_cnt == 0 {
      return Err(input_err("obj_cnt must be positive"));
    }
    if self.size_li.is_empty() {
      return Err(input_err("size_li must not be empty"));
    }
    if self.size_li.contains(&0) {
      return Err(input_err("size_li entries must be positive"));
    }
    if self.obj_cnt < self.size_li.len() as u64 {
      return Err(input_err(format!(
        "obj_cnt {} must cover every one of the {} size classes",
        self.obj_cnt,
        self.size_li.len()
      )));
    }
    if self.concurrency_li.is_empty() {
      return Err(input_err("concurrency_li must not be empty"));
    }
    if self.concurrency_li.contains(&0) {
      return Err(input_err("concurrency_li entries must be positive"));
    }
    if self
      .concurrency_li
      .windows(2)
      .any(|pair| pair[0] >= pair[1])
    {
      return Err(input_err("concurrency_li must be strictly ascending"));
    }
    if self.dist_li.is_empty() {
      return Err(input_err("dist_li must not be empty"));
    }
    if self.mix_li.is_empty() {
      return Err(input_err("mix_li must not be empty"));
    }
    if self.round_cnt == 0 {
      return Err(input_err("round_cnt must be positive"));
    }
    if self.stream_window_bytes == 0 {
      return Err(input_err("stream_window_bytes must be positive"));
    }
    Ok(())
  }

  /// Whether the bucket prefix only uses characters accepted by S3.
  fn bucket_valid(&self) -> bool {
    !self.bucket.is_empty()
      && self.bucket.len() <= 48
      && self
        .bucket
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'.')
  }

  /// Objects seeded per size class.
  #[must_use]
  pub fn class_cnt(&self) -> u64 {
    (self.obj_cnt / self.size_li.len() as u64).max(1)
  }

  /// Size class index of a seeded object index.
  #[must_use]
  pub fn size_index(&self, index: u64) -> usize {
    (index % self.size_li.len() as u64) as usize
  }

  /// Seeded object index of the `ordinal`-th object of size class `size_idx`.
  #[must_use]
  pub fn class_object_index(&self, size_idx: usize, ordinal: u64) -> u64 {
    (ordinal % self.class_cnt()) * self.size_li.len() as u64 + size_idx as u64
  }

  /// Payload length of a seeded object index.
  #[must_use]
  pub fn size_of(&self, index: u64) -> usize {
    self.size_li[self.size_index(index)]
  }

  /// Object key of a seeded object index.
  #[must_use]
  pub fn key_of(&self, index: u64) -> String {
    format!("obj/{}/{index:06}.bin", self.size_of(index))
  }

  /// Position of `size_byte` in [`Self::size_li`].
  #[must_use]
  pub fn size_pos(&self, size_byte: usize) -> Option<usize> {
    self.size_li.iter().position(|size| *size == size_byte)
  }

  /// Number of `(size, distribution, mix, concurrency)` groups.
  #[must_use]
  pub fn group_cnt(&self) -> usize {
    self.size_li.len() * self.dist_li.len() * self.mix_li.len() * self.concurrency_li.len()
  }

  /// Total payload bytes of every seeded object, saturated at `u128::MAX`.
  #[must_use]
  pub fn estimated_total_bytes(&self) -> u128 {
    if self.size_li.is_empty() {
      return 0;
    }
    let class_cnt = self.size_li.len() as u128;
    let obj_cnt = u128::from(self.obj_cnt);
    let full_cycle = obj_cnt / class_cnt;
    let rem = (obj_cnt % class_cnt) as usize;
    let mut class_total = 0_u128;
    for &size in &self.size_li {
      class_total = class_total.saturating_add(size as u128);
    }
    let mut total = full_cycle.saturating_mul(class_total);
    for &size in self.size_li.iter().take(rem) {
      total = total.saturating_add(size as u128);
    }
    total
  }
}

/// Deterministic key index draw of one request sequence number.
///
/// [`AccessDist::Uniform`] spreads every request over the whole key space.
/// [`AccessDist::Hotspot90`] lands ninety percent of the draws in the first ten
/// percent of the keys and the rest in the remaining range.
#[must_use]
pub fn key_index(obj_cnt: u64, dist: AccessDist, seq: u64) -> u64 {
  if obj_cnt <= 1 {
    return 0;
  }
  let uniform = mix64(seq) % obj_cnt;
  match dist {
    AccessDist::Uniform => uniform,
    AccessDist::Hotspot90 => {
      let hot_cnt = (obj_cnt * HOTSPOT_KEY_PCT / 100).max(1);
      if mix64(seq) % 100 < HOTSPOT_PCT {
        mix64(seq ^ HOT_SALT) % hot_cnt
      } else {
        hot_cnt + mix64(seq ^ COLD_SALT) % (obj_cnt - hot_cnt)
      }
    }
  }
}

/// Deterministic payload seed of a seeded object index.
#[must_use]
pub fn payload_seed(index: u64) -> u64 {
  mix64(index ^ SEED_SALT)
}

/// SplitMix64 finalizer shared by every deterministic draw.
fn mix64(seq: u64) -> u64 {
  let mut z = seq.wrapping_add(0x9E37_79B9_7F4A_7C15);
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^ (z >> 31)
}

/// Parses the raw object-payload budget, failing closed on invalid values.
///
/// # Errors
///
/// Returns an input error when the value is non-numeric or zero.
pub fn parse_s3_max_bytes_raw(raw: Option<&str>) -> Result<u64> {
  let Some(raw) = raw else {
    return Ok(DEFAULT_S3_MAX_BYTE);
  };
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Ok(DEFAULT_S3_MAX_BYTE);
  }
  let Ok(parsed) = trimmed.parse::<u64>() else {
    return Err(input_err(format!(
      "ANYDB_BENCH_S3_MAX_BYTES must be a positive integer, got {trimmed}"
    )));
  };
  if parsed == 0 {
    return Err(input_err("ANYDB_BENCH_S3_MAX_BYTES must be positive"));
  }
  Ok(parsed)
}

/// Rejects a configuration whose seeded payload exceeds `max_bytes`.
///
/// # Errors
///
/// Returns an input error when the estimated payload exceeds the budget.
pub fn preflight_object_budget_with_max(config: &S3BenchConfig, max_bytes: u64) -> Result<u64> {
  let total = config.estimated_total_bytes();
  if total > u128::from(max_bytes) {
    return Err(input_err(format!(
      "estimated object payload {total} bytes exceeds S3 budget {max_bytes} bytes; lower --objects or raise ANYDB_BENCH_S3_MAX_BYTES"
    )));
  }
  let budget = u64::try_from(total).map_err(|_| input_err("object payload budget overflow"))?;
  Ok(budget)
}

/// Rejects a configuration whose seeded payload exceeds the environment budget.
///
/// # Errors
///
/// Returns an input error when the environment value is invalid or the
/// estimated payload exceeds it.
pub fn preflight_object_budget(config: &S3BenchConfig) -> Result<u64> {
  let raw = env::var("ANYDB_BENCH_S3_MAX_BYTES").ok();
  let max_bytes = parse_s3_max_bytes_raw(raw.as_deref())?;
  preflight_object_budget_with_max(config, max_bytes)
}

/// Builds one configuration input error.
fn input_err(message: impl Into<String>) -> Error {
  Error::Input(message.into())
}
