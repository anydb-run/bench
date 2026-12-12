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

use std::path::PathBuf;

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
/// Default go-ycsb field count keeping one record inline.
pub const DEFAULT_FIELD_CNT: u64 = 4;
/// Default go-ycsb field width in bytes keeping one record inline.
pub const DEFAULT_FIELD_LEN: u64 = 50;
/// Inline value ceiling of the checked-in anydbd configuration.
pub const INLINE_VALUE_MAX_BYTE: u64 = 1_024;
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
