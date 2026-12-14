//! Deterministic invocation plan for the Valkey 9 comparison cluster.
//!
//! One [`ValkeyConfig`] feeds `anydbd`, `valkey-server` and `kvrocks`. Every
//! memtier and go-ycsb invocation of one group shares its workload parameters;
//! only the wire port and the measurement path differ, so environment drift
//! hits all three endpoints instead of biasing whichever server ran last.
//!
//! The 100M container invariant is modeled as a logical address space with a
//! bounded materialized prefix: [`SAMPLE_KEY_MAX`] caps the written keys and
//! [`BATCH_MAX`] caps one in-flight batch, so neither the client nor the
//! harness ever holds the whole container.

use core::result::Result as CoreResult;
use std::{
  fs,
  path::{Path, PathBuf},
};

use crate::{
  error::{Error, Result},
  valkey::target::ValkeyTarget,
  ycsb::Workload,
};

/// Upstream `memtier_benchmark` release compiled by `docker/build_memtier.sh`.
pub const MEMTIER_VERSION: &str = "2.6.2";
/// Upstream `go-ycsb` release compiled by `docker/build_go_ycsb.sh`.
pub const GO_YCSB_VERSION: &str = "v1.0.3";
/// Default `memtier_benchmark` binary.
pub const DEFAULT_MEMTIER: &str = "bin/memtier_benchmark";
/// Default upstream `memtier_benchmark` source directory.
pub const DEFAULT_MEMTIER_SRC: &str = "../ref/bench/memtier_benchmark";
/// Default `go-ycsb` binary.
pub const DEFAULT_GO_YCSB: &str = "bin/go-ycsb";
/// Default upstream `go-ycsb` source directory.
pub const DEFAULT_GO_YCSB_SRC: &str = "../ref/bench/go_ycsb";
/// Default upstream workload property directory.
pub const DEFAULT_WORKLOAD_DIR: &str = "../ref/bench/go_ycsb/workloads";
/// Loopback host shared by all three endpoints.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// CPU budget of every container and of the AnyDB daemon.
pub const CPU_CNT: u32 = 8;
/// Lowest compared connection count.
pub const MIN_PARALLEL_CNT: u32 = 1;
/// Highest compared connection count.
pub const MAX_PARALLEL_CNT: u32 = 16;
/// Connection counts of a full run.
pub const FULL_PARALLEL_LI: [u32; 2] = [1, 16];
/// Connection counts of a smoke run.
pub const SMOKE_PARALLEL_LI: [u32; 1] = [1];
/// Logical element count of the 100M container invariant.
pub const FULL_CONTAINER_KEY_CNT: u64 = 100_000_000;
/// Logical element count of a smoke container.
pub const SMOKE_CONTAINER_KEY_CNT: u64 = 1_000_000;
/// Compile-time cap on materialized keys of one invariant container.
pub const SAMPLE_KEY_MAX: u64 = 100_000;
/// Materialized keys of a smoke container.
pub const SMOKE_SAMPLE_KEY_CNT: u64 = 10_000;
/// Compile-time cap on one in-flight write batch.
pub const BATCH_MAX: usize = 1_024;
/// Batch size of a smoke run.
pub const SMOKE_BATCH_SIZE: usize = 256;
/// Compile-time cap on measured operations of one invariant.
pub const OP_CNT_MAX: u64 = 10_000;
/// Measured operations of a full invariant.
pub const FULL_OP_CNT: u64 = 10_000;
/// Measured operations of a smoke invariant.
pub const SMOKE_OP_CNT: u64 = 500;
/// Compile-time cap on simultaneously parked idle connections.
pub const IDLE_CONN_MAX: u32 = 4_096;
/// Idle connections sampled by a full run.
pub const FULL_IDLE_CONN_CNT: u32 = 4_096;
/// Idle connections sampled by a smoke run.
pub const SMOKE_IDLE_CONN_CNT: u32 = 256;
/// Memtier measurement window of a full run.
pub const FULL_MEMTIER_TIME_S: u64 = 30;
/// Memtier measurement window of a smoke run.
pub const SMOKE_MEMTIER_TIME_S: u64 = 3;
/// go-ycsb rows loaded per workload and datatype in a full run.
pub const FULL_YCSB_RECORD_CNT: u64 = 1_000_000;
/// go-ycsb rows loaded in a smoke run.
pub const SMOKE_YCSB_RECORD_CNT: u64 = 2_000;
/// go-ycsb measured operations in a full run.
pub const FULL_YCSB_OP_CNT: u64 = 1_000_000;
/// go-ycsb measured operations in a smoke run.
pub const SMOKE_YCSB_OP_CNT: u64 = 5_000;
/// go-ycsb warm-up of a full run.
pub const FULL_YCSB_WARMUP_S: u64 = 10;
/// go-ycsb warm-up of a smoke run.
pub const SMOKE_YCSB_WARMUP_S: u64 = 1;
/// go-ycsb concurrency of a full run.
pub const FULL_YCSB_THREAD_LI: [u32; 2] = [8, 16];
/// go-ycsb concurrency of a smoke run.
pub const SMOKE_YCSB_THREAD_LI: [u32; 1] = [8];
/// go-ycsb load concurrency.
pub const DEFAULT_LOAD_THREAD_CNT: u32 = 8;
/// Fixed memtier value width in bytes.
pub const DEFAULT_DATA_SIZE: u64 = 100;
/// Largest generated key of a memtier run.
pub const DEFAULT_KEY_MAX: u64 = 1_000_000;
/// go-ycsb table name.
pub const DEFAULT_TABLE: &str = "usertable";
/// Default go-ycsb field count of one record.
pub const DEFAULT_FIELD_CNT: u64 = 10;
/// Default go-ycsb field width in bytes of one record.
pub const DEFAULT_FIELD_LEN: u64 = 100;
/// go-ycsb per-field encoding overhead charged by the record layout check.
pub const GO_YCSB_FIELD_OVERHEAD_BYTE: u64 = 16;
/// anydbd configuration shared by the benchmark and the daemon.
pub const SERVER_CONFIG_FILE: &str = "docker/anydb-valkey.nt";
/// Fixed PD and TiKV release required of a published baseline.
pub const PD_TAG: &str = "v9.0.0-beta.2.pre-c546b9c";
/// TiKV release and source revision of the benchmark image.
pub const TIKV_TAG: &str = "v9.0.0-beta.2.pre-423f4d2";
/// Official Valkey image of the comparison cluster.
pub const VALKEY_IMAGE: &str = "valkey/valkey:9.2.1";
/// Kvrocks image of the comparison cluster.
pub const KVROCKS_IMAGE: &str = "apache/kvrocks:2.17.0";
/// Minimum `perf` samples of one recorded profile.
pub const PERF_SAMPLE_MIN_CNT: u64 = 1_000;
/// go-ycsb request distribution.
pub const DEFAULT_REQUEST_DISTRIBUTION: &str = "uniform";
/// Benchmark-only shared credential of the checked-in Compose cluster.
///
/// anydbd seeds its default Valkey role from `ANYDB_VALKEY_PASSWORD`, and both
/// competitors are started with the same `requirepass`, so one value
/// authenticates all three endpoints. An operator of a non-isolated deployment
/// must override it; an empty value disables `AUTH` everywhere.
pub const DEFAULT_PASSWORD: &str = "anydb-bench";
/// Percentiles requested from every memtier run.
pub const MEMTIER_PERCENTILE_LI: &str = "50,95,99";

/// Every parameter all three endpoints share.
#[derive(Debug, Clone)]
pub struct ValkeyConfig {
  /// `memtier_benchmark` binary.
  pub memtier: PathBuf,
  /// `go-ycsb` binary.
  pub go_ycsb: PathBuf,
  /// Directory holding `workloada` through `workloadc`.
  pub workload_dir: PathBuf,
  /// Shared server host.
  pub host: String,
  /// AnyDB RESP port.
  pub anydb_port: u16,
  /// Official Valkey port.
  pub valkey_port: u16,
  /// Kvrocks port.
  pub kvrocks_port: u16,
  /// Server password; empty disables `AUTH`.
  pub password: String,
  /// memtier value width in bytes.
  pub data_size: u64,
  /// Largest generated memtier key.
  pub key_max: u64,
  /// memtier measurement window in seconds.
  pub test_time_s: u64,
  /// Compared memtier connection counts, strictly ascending.
  pub parallel_li: Vec<u32>,
  /// go-ycsb rows loaded before measurement.
  pub ycsb_record_cnt: u64,
  /// go-ycsb measured operations.
  pub ycsb_op_cnt: u64,
  /// go-ycsb field count of one record.
  pub field_cnt: u64,
  /// go-ycsb field width in bytes.
  pub field_len: u64,
  /// go-ycsb warm-up seconds.
  pub ycsb_warmup_s: u64,
  /// Compared go-ycsb worker counts, strictly ascending.
  pub ycsb_thread_li: Vec<u32>,
  /// go-ycsb load concurrency.
  pub ycsb_load_thread_cnt: u32,
  /// Logical element count of the invariant container.
  pub container_key_cnt: u64,
  /// Materialized keys of the invariant container.
  pub sample_key_cnt: u64,
  /// One in-flight write batch.
  pub batch_size: usize,
  /// Measured operations of one invariant.
  pub op_cnt: u64,
  /// Simultaneously parked idle connections.
  pub idle_conn_cnt: u32,
}

impl ValkeyConfig {
  /// Fast sizes used by `--smoke` and the regression tests.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
      memtier: PathBuf::from(DEFAULT_MEMTIER),
      go_ycsb: PathBuf::from(DEFAULT_GO_YCSB),
      workload_dir: PathBuf::from(DEFAULT_WORKLOAD_DIR),
      host: String::from(DEFAULT_HOST),
      anydb_port: ValkeyTarget::AnyDb.port(),
      valkey_port: ValkeyTarget::Valkey.port(),
      kvrocks_port: ValkeyTarget::Kvrocks.port(),
      password: String::from(DEFAULT_PASSWORD),
      data_size: DEFAULT_DATA_SIZE,
      key_max: DEFAULT_KEY_MAX,
      test_time_s: SMOKE_MEMTIER_TIME_S,
      parallel_li: SMOKE_PARALLEL_LI.to_vec(),
      ycsb_record_cnt: SMOKE_YCSB_RECORD_CNT,
      ycsb_op_cnt: SMOKE_YCSB_OP_CNT,
      field_cnt: DEFAULT_FIELD_CNT,
      field_len: DEFAULT_FIELD_LEN,
      ycsb_warmup_s: SMOKE_YCSB_WARMUP_S,
      ycsb_thread_li: SMOKE_YCSB_THREAD_LI.to_vec(),
      ycsb_load_thread_cnt: DEFAULT_LOAD_THREAD_CNT,
      container_key_cnt: SMOKE_CONTAINER_KEY_CNT,
      sample_key_cnt: SMOKE_SAMPLE_KEY_CNT,
      batch_size: SMOKE_BATCH_SIZE,
      op_cnt: SMOKE_OP_CNT,
      idle_conn_cnt: SMOKE_IDLE_CONN_CNT,
    }
  }

  /// Reproducible comparison sizes used by a full run.
  #[must_use]
  pub fn full() -> Self {
    Self {
      test_time_s: FULL_MEMTIER_TIME_S,
      parallel_li: FULL_PARALLEL_LI.to_vec(),
      ycsb_record_cnt: FULL_YCSB_RECORD_CNT,
      ycsb_op_cnt: FULL_YCSB_OP_CNT,
      ycsb_warmup_s: FULL_YCSB_WARMUP_S,
      ycsb_thread_li: FULL_YCSB_THREAD_LI.to_vec(),
      container_key_cnt: FULL_CONTAINER_KEY_CNT,
      sample_key_cnt: SAMPLE_KEY_MAX,
      batch_size: BATCH_MAX,
      op_cnt: FULL_OP_CNT,
      idle_conn_cnt: FULL_IDLE_CONN_CNT,
      ..Self::smoke()
    }
  }

  /// Wire port of `target`.
  #[inline]
  pub const fn port(&self, target: ValkeyTarget) -> u16 {
    match target {
      ValkeyTarget::AnyDb => self.anydb_port,
      ValkeyTarget::Valkey => self.valkey_port,
      ValkeyTarget::Kvrocks => self.kvrocks_port,
    }
  }

  /// `redis.addr` value of `target`.
  #[must_use]
  pub fn addr(&self, target: ValkeyTarget) -> String {
    format!("{}:{}", self.host, self.port(target))
  }

  /// Upstream property file of `workload`.
  #[inline]
  pub fn workload_path(&self, workload: Workload) -> PathBuf {
    self.workload_dir.join(workload.file())
  }

  /// Requires every sizing field of [`ValkeyConfig::full`].
  ///
  /// The two concurrency lists may add comparison points but must retain every
  /// point of the full plan, so a reduced run can never pass itself off as a
  /// baseline.
  ///
  /// # Errors
  ///
  /// Returns an input error naming the first field that differs.
  pub fn full_parity(&self) -> Result<()> {
    let full = Self::full();
    let mismatch = [
      (self.memtier != full.memtier, "memtier"),
      (self.go_ycsb != full.go_ycsb, "go_ycsb"),
      (self.workload_dir != full.workload_dir, "workload_dir"),
      (self.host != full.host, "host"),
      (self.anydb_port != full.anydb_port, "anydb_port"),
      (self.valkey_port != full.valkey_port, "valkey_port"),
      (self.kvrocks_port != full.kvrocks_port, "kvrocks_port"),
      (self.password != full.password, "password"),
      (self.data_size != full.data_size, "data_size"),
      (self.key_max != full.key_max, "key_max"),
      (self.test_time_s != full.test_time_s, "test_time_s"),
      (
        self.ycsb_record_cnt != full.ycsb_record_cnt,
        "ycsb_record_cnt",
      ),
      (self.ycsb_op_cnt != full.ycsb_op_cnt, "ycsb_op_cnt"),
      (self.field_cnt != full.field_cnt, "field_cnt"),
      (self.field_len != full.field_len, "field_len"),
      (self.ycsb_warmup_s != full.ycsb_warmup_s, "ycsb_warmup_s"),
      (
        self.ycsb_load_thread_cnt != full.ycsb_load_thread_cnt,
        "ycsb_load_thread_cnt",
      ),
      (
        self.container_key_cnt != full.container_key_cnt,
        "container_key_cnt",
      ),
      (self.sample_key_cnt != full.sample_key_cnt, "sample_key_cnt"),
      (self.batch_size != full.batch_size, "batch_size"),
      (self.op_cnt != full.op_cnt, "op_cnt"),
      (self.idle_conn_cnt != full.idle_conn_cnt, "idle_conn_cnt"),
    ]
    .into_iter()
    .find_map(|(differs, field)| differs.then_some(field));
    if let Some(field) = mismatch {
      return Err(Error::Input(format!(
        "baseline plan field {field} differs from ValkeyConfig::full()"
      )));
    }
    require_superset(&self.parallel_li, &FULL_PARALLEL_LI, "parallel")?;
    require_superset(&self.ycsb_thread_li, &FULL_YCSB_THREAD_LI, "ycsb-threads")
  }

  /// Stable fingerprint of every comparison parameter.
  #[must_use]
  pub fn fingerprint(&self) -> String {
    let password = if self.password.is_empty() {
      "empty"
    } else {
      "set"
    };
    format!(
      "memtier={};go_ycsb={};workload_dir={};host={};ports={},{},{};password={password};data_size={};key_max={};test_time_s={};parallel={:?};ycsb_record_cnt={};ycsb_op_cnt={};field_cnt={};field_len={};ycsb_warmup_s={};ycsb_thread={:?};ycsb_load_thread_cnt={};container_key_cnt={};sample_key_cnt={};batch_size={};op_cnt={};idle_conn_cnt={}",
      self.memtier.display(),
      self.go_ycsb.display(),
      self.workload_dir.display(),
      self.host,
      self.anydb_port,
      self.valkey_port,
      self.kvrocks_port,
      self.data_size,
      self.key_max,
      self.test_time_s,
      self.parallel_li,
      self.ycsb_record_cnt,
      self.ycsb_op_cnt,
      self.field_cnt,
      self.field_len,
      self.ycsb_warmup_s,
      self.ycsb_thread_li,
      self.ycsb_load_thread_cnt,
      self.container_key_cnt,
      self.sample_key_cnt,
      self.batch_size,
      self.op_cnt,
      self.idle_conn_cnt
    )
  }

  /// Rejects parameters that would make the comparison meaningless.
  ///
  /// # Errors
  ///
  /// Returns an input error for an empty identifier, a zero size, a count above
  /// a compile-time cap, or an unsorted, duplicated or out-of-range list.
  pub fn validate(&self) -> Result<()> {
    if self.host.is_empty() {
      return Err(Error::Input(String::from("host must not be empty")));
    }
    let port_li = [self.anydb_port, self.valkey_port, self.kvrocks_port];
    if port_li.contains(&0) {
      return Err(Error::Input(String::from("ports must be positive")));
    }
    for (left, right) in [(0, 1), (0, 2), (1, 2)] {
      if port_li[left] == port_li[right] {
        return Err(Error::Input(String::from(
          "the three Valkey endpoints need distinct ports",
        )));
      }
    }
    if self.data_size == 0 || self.key_max == 0 {
      return Err(Error::Input(String::from(
        "data_size and key_max must be positive",
      )));
    }
    if self.test_time_s == 0 {
      return Err(Error::Input(String::from("test_time_s must be positive")));
    }
    validate_u32_li(
      &self.parallel_li,
      MIN_PARALLEL_CNT,
      MAX_PARALLEL_CNT,
      "parallel",
    )?;
    if self.field_cnt == 0 || self.field_len == 0 {
      return Err(Error::Input(String::from(
        "field_cnt and field_len must be positive",
      )));
    }
    if self.ycsb_record_cnt == 0 || self.ycsb_op_cnt == 0 {
      return Err(Error::Input(String::from(
        "ycsb_record_cnt and ycsb_op_cnt must be positive",
      )));
    }
    if self.ycsb_load_thread_cnt == 0 {
      return Err(Error::Input(String::from(
        "ycsb_load_thread_cnt must be positive",
      )));
    }
    if self.ycsb_thread_li.is_empty() {
      return Err(Error::Input(String::from(
        "at least one go-ycsb worker count is required",
      )));
    }
    let mut last = 0;
    for &thread_cnt in &self.ycsb_thread_li {
      if thread_cnt == 0 || thread_cnt <= last {
        return Err(Error::Input(String::from(
          "go-ycsb worker counts must be positive and strictly ascending",
        )));
      }
      last = thread_cnt;
    }
    let max_thread = self
      .ycsb_thread_li
      .iter()
      .copied()
      .max()
      .unwrap_or_default();
    if self.ycsb_op_cnt < u64::from(max_thread) {
      return Err(Error::Input(format!(
        "ycsb_op_cnt {} is smaller than the largest worker count {max_thread}",
        self.ycsb_op_cnt
      )));
    }
    if self.ycsb_record_cnt < u64::from(self.ycsb_load_thread_cnt) {
      return Err(Error::Input(format!(
        "ycsb_record_cnt {} is smaller than the load concurrency {}",
        self.ycsb_record_cnt, self.ycsb_load_thread_cnt
      )));
    }
    if self.sample_key_cnt == 0 || self.sample_key_cnt > SAMPLE_KEY_MAX {
      return Err(Error::Input(format!(
        "sample_key_cnt {} must be in 1..={SAMPLE_KEY_MAX}",
        self.sample_key_cnt
      )));
    }
    if self.sample_key_cnt > self.container_key_cnt {
      return Err(Error::Input(format!(
        "sample_key_cnt {} exceeds the logical container {}",
        self.sample_key_cnt, self.container_key_cnt
      )));
    }
    if self.batch_size == 0 || self.batch_size > BATCH_MAX {
      return Err(Error::Input(format!(
        "batch_size {} must be in 1..={BATCH_MAX}",
        self.batch_size
      )));
    }
    if self.op_cnt == 0 || self.op_cnt > OP_CNT_MAX {
      return Err(Error::Input(format!(
        "op_cnt {} must be in 1..={OP_CNT_MAX}",
        self.op_cnt
      )));
    }
    if self.idle_conn_cnt == 0 || self.idle_conn_cnt > IDLE_CONN_MAX {
      return Err(Error::Input(format!(
        "idle_conn_cnt {} must be in 1..={IDLE_CONN_MAX}",
        self.idle_conn_cnt
      )));
    }
    Ok(())
  }
}

impl Default for ValkeyConfig {
  fn default() -> Self {
    Self::full()
  }
}

/// Requires `value_li` to retain every point of `required_li`.
fn require_superset(value_li: &[u32], required_li: &[u32], label: &str) -> Result<()> {
  for &required in required_li {
    if !value_li.contains(&required) {
      return Err(Error::Input(format!(
        "baseline {label} must retain {required} (got {value_li:?})"
      )));
    }
  }
  Ok(())
}

/// Reads `valkey.inline_value_max_byte` from the daemon configuration.
///
/// The daemon and the benchmark share one file, so the record layout check can
/// never drift from the value the server actually applies.
///
/// # Errors
///
/// Returns an input error when the file cannot be read, has no such member, or
/// carries a non-numeric value.
pub fn read_inline_value_max_byte(path: &Path) -> Result<u64> {
  let text = fs::read_to_string(path)
    .map_err(|err| Error::Input(format!("read {}: {err}", path.display())))?;
  let mut in_valkey = false;
  for line in text.lines() {
    let line = line.split_once('#').map_or(line, |(body, _)| body);
    if line.trim().is_empty() {
      continue;
    }
    let indented = line.starts_with(' ') || line.starts_with('\t');
    let (key, value) = line
      .trim()
      .split_once(':')
      .ok_or_else(|| Error::Input(format!("{}: malformed line {line:?}", path.display())))?;
    if !indented {
      in_valkey = key.trim() == "valkey";
      continue;
    }
    if in_valkey && key.trim() == "inline_value_max_byte" {
      return value
        .trim()
        .parse()
        .map_err(|err| Error::Input(format!("{}: inline_value_max_byte: {err}", path.display())));
    }
  }
  Err(Error::Input(format!(
    "{} has no valkey.inline_value_max_byte",
    path.display()
  )))
}

/// Encoded byte count of one go-ycsb record.
#[must_use]
pub fn record_byte(field_cnt: u64, field_len: u64) -> u64 {
  field_cnt.saturating_mul(field_len.saturating_add(GO_YCSB_FIELD_OVERHEAD_BYTE))
}

/// Whether one record leaves the inline path and exercises chunked storage.
#[must_use]
pub fn record_crosses_inline(field_cnt: u64, field_len: u64, inline_max_byte: u64) -> bool {
  record_byte(field_cnt, field_len) > inline_max_byte
}

/// Requires a fixed release tag instead of a moving `nightly` build.
///
/// # Errors
///
/// Returns an input error naming the variable and the rejected tag.
pub fn require_fixed_image_tag(label: &str, tag: &str) -> Result<()> {
  let expected = match label {
    "PD_TAG" => PD_TAG,
    "TIKV_TAG" => TIKV_TAG,
    _ => return Err(Error::Input(format!("unknown image tag label {label}"))),
  };
  if tag == expected {
    return Ok(());
  }
  Err(Error::Input(format!(
    "baseline requires {label}={expected}, got {tag}"
  )))
}

/// Validates one strictly ascending count list inside `min..`=`max`.
fn validate_u32_li(value_li: &[u32], min: u32, max: u32, label: &str) -> Result<()> {
  if value_li.is_empty() {
    return Err(Error::Input(format!(
      "at least one {label} count is required"
    )));
  }
  let mut last = 0;
  for &value in value_li {
    if !(min..=max).contains(&value) {
      return Err(Error::Input(format!(
        "{label} count {value} is outside {min}..={max}"
      )));
    }
    if value <= last {
      return Err(Error::Input(format!(
        "{label} counts must be strictly ascending"
      )));
    }
    last = value;
  }
  Ok(())
}

/// Facts of the anydbd binary that produced the samples.
#[derive(Debug, Clone)]
pub struct BuildRecord {
  /// Cargo profile directory, `release`, `debug` or `custom`.
  pub build_profile: String,
  /// Canonical binary path.
  pub binary_path: String,
  /// Lowercase SHA-256 of the binary.
  pub binary_sha256: String,
  /// Binary size in bytes.
  pub binary_byte: u64,
  /// `git rev-parse HEAD` of the benchmark repository.
  pub git_head: String,
  /// Whether `git status --porcelain` was empty.
  pub git_status_clean: bool,
  /// Adopted anydbd process, when the run did not own it.
  pub anydbd_pid: Option<u32>,
}

/// Facts of the compared images.
#[derive(Debug, Clone)]
pub struct ImageRecord {
  /// PD image tag.
  pub pd_tag: String,
  /// TiKV image tag.
  pub tikv_tag: String,
  /// Official Valkey image reference.
  pub valkey_image: String,
  /// Kvrocks image reference.
  pub kvrocks_image: String,
  /// `RepoDigests` of the Valkey image.
  pub valkey_digest: String,
  /// `RepoDigests` of the Kvrocks image.
  pub kvrocks_digest: String,
  /// CPU quota shared by every container and the daemon.
  pub cpu_cnt: u32,
}

/// Evidence of one recorded `perf` profile.
#[derive(Debug, Clone)]
pub struct PerfRecord {
  /// Profile label such as `memtier-get-set-1-10-p16`.
  pub label: String,
  /// Samples found in the folded report.
  pub sample_cnt: u64,
  /// Events the kernel dropped while sampling.
  pub lost_sample_cnt: u64,
  /// `/proc/sys/kernel/perf_event_paranoid` at recording time.
  pub perf_event_paranoid: i32,
  /// SHA-256 of the sampled binary.
  pub binary_sha256: String,
  /// Build profile of the sampled binary.
  pub binary_profile: String,
  /// Number of ranked hotspots.
  pub hotspot_cnt: usize,
}

/// Classifies a canonical binary path by its Cargo profile directory.
#[must_use]
pub fn binary_profile(path: &Path) -> &'static str {
  let component_li: Vec<String> = path
    .components()
    .map(|part| part.as_os_str().to_string_lossy().into_owned())
    .collect();
  if component_li
    .windows(2)
    .any(|pair| pair[0] == "target" && pair[1] == "release")
  {
    "release"
  } else if component_li
    .windows(2)
    .any(|pair| pair[0] == "target" && pair[1] == "debug")
  {
    "debug"
  } else {
    "custom"
  }
}

/// Rejects a binary that was not built by `cargo build --release`.
///
/// # Errors
///
/// Returns a structured error naming the observed profile.
pub fn require_release(profile: &str) -> CoreResult<(), String> {
  if profile == "release" {
    return Ok(());
  }
  Err(format!(
    "baseline_rejected: anydbd build_profile={profile} instead of release"
  ))
}

/// Quotes one path for a single `sh -c` invocation.
#[must_use]
pub fn shell_quote(text: &str) -> String {
  let mut out = String::with_capacity(text.len() + 2);
  out.push('\'');
  for ch in text.chars() {
    if ch == '\'' {
      out.push_str("'\\''");
    } else {
      out.push(ch);
    }
  }
  out.push('\'');
  out
}
