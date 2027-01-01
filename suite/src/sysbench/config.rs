//! Deterministic sysbench invocation plan shared by both endpoints.
//!
//! One [`SysConfig`] feeds both targets. [`SysPlan::invocation_li`] emits a
//! best-effort cleanup and a schema load on both targets, then, per workload
//! and thread count, an AnyDB warm-up and measured run immediately followed by
//! the TiDB pair. The AnyDB/TiDB adjacency keeps environmental drift symmetric.

use core::slice;
use std::path::{Path, PathBuf};

use crate::{
  error::{Error, Result},
  sysbench::SysWorkload,
  target::Target,
};

/// Default `sysbench` binary built from `../ref/bench/sysbench`.
pub const DEFAULT_SYSBENCH: &str = "bin/sysbench";
/// Default upstream `sysbench` source directory.
pub const DEFAULT_SYSBENCH_SRC: &str = "../ref/bench/sysbench";
/// Default directory holding the bundled `oltp_*.lua` workloads.
pub const DEFAULT_SYSBENCH_LUA_DIR: &str = "../ref/bench/sysbench/src/lua";
/// Lowest compared thread count.
pub const MIN_THREAD_CNT: u32 = 1;
/// Highest compared thread count.
pub const MAX_THREAD_CNT: u32 = 256;
/// Default compared thread counts.
pub const DEFAULT_THREAD_LI: [u32; 3] = [8, 16, 32];
/// Default table count.
pub const DEFAULT_TABLE_CNT: u32 = 1;
/// Full-run rows per table.
pub const FULL_TABLE_SIZE: u64 = 1_000_000;
/// Smoke rows per table.
pub const SMOKE_TABLE_SIZE: u64 = 10_000;
/// Full-run warm-up seconds discarded before every measured invocation.
pub const FULL_WARMUP_S: u64 = 60;
/// Full-run measured seconds per invocation.
pub const FULL_RUN_S: u64 = 300;
/// Smoke warm-up seconds.
pub const SMOKE_WARMUP_S: u64 = 1;
/// Smoke measured seconds.
pub const SMOKE_RUN_S: u64 = 5;
/// Percentile reported by sysbench's own statistics block.
pub const REPORT_PERCENTILE: u32 = 99;
/// Default loopback host shared by both servers.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default `anydbd` database seeded on bootstrap.
pub const DEFAULT_ANYDB_DB: &str = "anydb";
/// Default `anydbd` login role seeded on bootstrap.
pub const DEFAULT_ANYDB_USER: &str = "anydb";
/// Default `anydbd` password when `ANYDB_PASSWORD` is unset.
pub const DEFAULT_ANYDB_PASSWORD: &str = "secret";
/// Default `tidb-server` database present on bootstrap.
pub const DEFAULT_TIDB_DB: &str = "test";
/// Default `tidb-server` login user.
pub const DEFAULT_TIDB_USER: &str = "root";

/// Argument prefixes carrying connection state that must differ between targets.
const CONNECTION_PREFIX_LI: [&str; 3] = ["--db-driver=", "--pgsql-", "--mysql-"];

/// Every parameter both targets share.
#[derive(Debug, Clone)]
pub struct SysConfig {
  /// AnyDB endpoint compared first; either PostgreSQL or MariaDB.
  pub primary: Target,
  /// `sysbench` binary.
  pub sysbench: PathBuf,
  /// Directory holding `oltp_read_write.lua` and `oltp_point_select.lua`.
  pub lua_dir: PathBuf,
  /// Server host shared by both targets.
  pub host: String,
  /// `anydbd` wire port.
  pub anydb_port: u16,
  /// `anydbd` MariaDB wire port.
  pub mariadb_port: u16,
  /// `tidb-server` wire port.
  pub tidb_port: u16,
  /// `anydbd` database name.
  pub anydb_db: String,
  /// `anydbd` MariaDB database name.
  pub mariadb_db: String,
  /// `anydbd` login user.
  pub anydb_user: String,
  /// `anydbd` MariaDB login user.
  pub mariadb_user: String,
  /// `anydbd` login password.
  pub anydb_password: String,
  /// `anydbd` MariaDB login password.
  pub mariadb_password: String,
  /// `tidb-server` database name.
  pub tidb_db: String,
  /// `tidb-server` login user.
  pub tidb_user: String,
  /// `tidb-server` login password.
  pub tidb_password: String,
  /// Optional paired sysbench JSON report whose `tidb` samples replace live runs.
  pub tidb_baseline: Option<PathBuf>,
  /// Number of `sbtest` tables.
  pub table_cnt: u32,
  /// Rows per table.
  pub table_size: u64,
  /// Compared thread counts, strictly ascending.
  pub thread_li: Vec<u32>,
  /// Prepare and cleanup concurrency.
  pub load_thread_cnt: u32,
  /// Warm-up seconds discarded before every measured invocation.
  pub warmup_s: u64,
  /// Measured seconds per invocation.
  pub run_s: u64,
}

impl SysConfig {
  /// Fast sizes used by `--smoke` and the regression tests.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
      primary: Target::AnyDb,
      sysbench: PathBuf::from(DEFAULT_SYSBENCH),
      lua_dir: PathBuf::from(DEFAULT_SYSBENCH_LUA_DIR),
      host: String::from(DEFAULT_HOST),
      anydb_port: Target::AnyDb.port(),
      mariadb_port: Target::AnyDbMariaDb.port(),
      tidb_port: Target::TiDb.port(),
      anydb_db: String::from(DEFAULT_ANYDB_DB),
      mariadb_db: String::from(DEFAULT_ANYDB_DB),
      anydb_user: String::from(DEFAULT_ANYDB_USER),
      mariadb_user: String::from(DEFAULT_ANYDB_USER),
      anydb_password: String::from(DEFAULT_ANYDB_PASSWORD),
      mariadb_password: String::from(DEFAULT_ANYDB_PASSWORD),
      tidb_db: String::from(DEFAULT_TIDB_DB),
      tidb_user: String::from(DEFAULT_TIDB_USER),
      tidb_password: String::new(),
      tidb_baseline: None,
      table_cnt: DEFAULT_TABLE_CNT,
      table_size: SMOKE_TABLE_SIZE,
      thread_li: vec![MIN_THREAD_CNT],
      load_thread_cnt: DEFAULT_TABLE_CNT,
      warmup_s: SMOKE_WARMUP_S,
      run_s: SMOKE_RUN_S,
    }
  }

  /// Reproducible comparison sizes used by a full run.
  #[must_use]
  pub fn full() -> Self {
    Self {
      table_size: FULL_TABLE_SIZE,
      thread_li: DEFAULT_THREAD_LI.to_vec(),
      warmup_s: FULL_WARMUP_S,
      run_s: FULL_RUN_S,
      ..Self::smoke()
    }
  }

  /// Wire port of `target`, allowing an operator to move a server.
  #[inline]
  pub const fn port(&self, target: Target) -> u16 {
    match target {
      Target::AnyDb => self.anydb_port,
      Target::AnyDbMariaDb => self.mariadb_port,
      Target::TiDb => self.tidb_port,
    }
  }

  /// Database name of `target`.
  #[inline]
  pub fn db(&self, target: Target) -> &str {
    match target {
      Target::AnyDb => &self.anydb_db,
      Target::AnyDbMariaDb => &self.mariadb_db,
      Target::TiDb => &self.tidb_db,
    }
  }

  /// Login user of `target`.
  #[inline]
  pub fn user(&self, target: Target) -> &str {
    match target {
      Target::AnyDb => &self.anydb_user,
      Target::AnyDbMariaDb => &self.mariadb_user,
      Target::TiDb => &self.tidb_user,
    }
  }

  /// Login password of `target`.
  #[inline]
  pub fn password(&self, target: Target) -> &str {
    match target {
      Target::AnyDb => &self.anydb_password,
      Target::AnyDbMariaDb => &self.mariadb_password,
      Target::TiDb => &self.tidb_password,
    }
  }

  /// Compared endpoint pair, AnyDB first and TiDB second.
  #[inline]
  pub const fn pair(&self) -> [Target; 2] {
    [self.primary, Target::TiDb]
  }

  /// Rejects parameters that would make the comparison meaningless.
  ///
  /// # Errors
  ///
  /// Returns an input error for an empty identifier, a zero count, or a thread
  /// list outside the accepted range, unsorted or duplicated.
  pub fn validate(&self) -> Result<()> {
    for (name, value) in [
      ("host", self.host.as_str()),
      ("anydb_db", self.anydb_db.as_str()),
      ("mariadb_db", self.mariadb_db.as_str()),
      ("anydb_user", self.anydb_user.as_str()),
      ("mariadb_user", self.mariadb_user.as_str()),
      ("tidb_db", self.tidb_db.as_str()),
      ("tidb_user", self.tidb_user.as_str()),
    ] {
      if value.is_empty() {
        return Err(Error::Input(format!("{name} must not be empty")));
      }
    }
    if !self.primary.is_anydb() {
      return Err(Error::Input(String::from(
        "primary must be an anydbd PostgreSQL or MariaDB endpoint",
      )));
    }
    if self.table_cnt == 0 || self.table_size == 0 {
      return Err(Error::Input(String::from(
        "table_cnt and table_size must be positive",
      )));
    }
    if self.lua_dir.as_os_str().is_empty() {
      return Err(Error::Input(String::from("lua_dir must not be empty")));
    }
    if self.load_thread_cnt == 0 {
      return Err(Error::Input(String::from(
        "load_thread_cnt must be positive",
      )));
    }
    if self.warmup_s == 0 || self.run_s == 0 {
      return Err(Error::Input(String::from(
        "warmup_s and run_s must be positive",
      )));
    }
    if self.thread_li.is_empty() {
      return Err(Error::Input(String::from(
        "at least one compared thread count is required",
      )));
    }
    let mut last = 0;
    for &thread_cnt in &self.thread_li {
      if !(MIN_THREAD_CNT..=MAX_THREAD_CNT).contains(&thread_cnt) {
        return Err(Error::Input(format!(
          "thread count {thread_cnt} is outside {MIN_THREAD_CNT}..={MAX_THREAD_CNT}"
        )));
      }
      if thread_cnt <= last {
        return Err(Error::Input(String::from(
          "thread counts must be strictly ascending",
        )));
      }
      last = thread_cnt;
    }
    Ok(())
  }
}

impl Default for SysConfig {
  fn default() -> Self {
    Self::full()
  }
}

/// One phase of a sysbench invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
  /// Best-effort table drop before a fresh load.
  Cleanup,
  /// Schema creation and row loading.
  Prepare,
  /// Discarded run that warms caches.
  WarmUp,
  /// Measured run.
  Run,
}

impl Phase {
  /// Report and file name spelling.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Cleanup => "cleanup",
      Self::Prepare => "prepare",
      Self::WarmUp => "warmup",
      Self::Run => "run",
    }
  }

  /// sysbench command name.
  #[inline]
  pub const fn command(self) -> &'static str {
    match self {
      Self::Cleanup => "cleanup",
      Self::Prepare => "prepare",
      Self::WarmUp | Self::Run => "run",
    }
  }

  /// Whether the phase records a discardable or measured transaction run.
  #[inline]
  pub const fn is_timed(self) -> bool {
    matches!(self, Self::WarmUp | Self::Run)
  }
}

/// One sysbench process invocation.
#[derive(Debug, Clone)]
pub struct SysInvocation {
  /// Compared endpoint.
  pub target: Target,
  /// Compared workload.
  pub workload: SysWorkload,
  /// Execution phase.
  pub phase: Phase,
  /// Worker count of this process.
  pub thread_cnt: u32,
  /// Arguments excluding the program path.
  pub arg_li: Vec<String>,
}

impl SysInvocation {
  /// Deterministic transcript file name.
  #[must_use]
  pub fn file_name(&self) -> String {
    output_file_name(self.target, self.workload, self.phase, self.thread_cnt)
  }

  /// Command line with the program path, used in logs and failure messages.
  #[must_use]
  pub fn command_line(&self, program: &Path) -> String {
    let mut out = program.display().to_string();
    for arg in &self.arg_li {
      out.push(' ');
      out.push_str(arg);
    }
    out
  }

  /// Parameters that must match across both targets.
  ///
  /// Every argument is a `key=value` pair, so the connection prefixes are the
  /// only permitted difference.
  #[must_use]
  pub fn workload_fingerprint(&self) -> String {
    let mut out = String::new();
    for arg in &self.arg_li {
      if CONNECTION_PREFIX_LI
        .iter()
        .any(|prefix| arg.starts_with(prefix))
      {
        continue;
      }
      out.push_str(arg);
      out.push('\n');
    }
    out
  }
}

/// Ordered process plan for one comparison run.
#[derive(Debug, Clone)]
pub struct SysPlan {
  config: SysConfig,
  workload_li: Vec<SysWorkload>,
}

impl SysPlan {
  /// Builds a validated plan.
  ///
  /// # Errors
  ///
  /// Returns an input error for invalid configuration or no workload.
  pub fn new(config: SysConfig, workload_li: Vec<SysWorkload>) -> Result<Self> {
    config.validate()?;
    if workload_li.is_empty() {
      return Err(Error::Input(String::from(
        "at least one workload is required",
      )));
    }
    let mut workload_li = workload_li;
    workload_li.sort_unstable();
    workload_li.dedup();
    Ok(Self {
      config,
      workload_li,
    })
  }

  /// Shared configuration.
  #[inline]
  pub fn config(&self) -> &SysConfig {
    &self.config
  }

  /// Canonical workload order.
  #[inline]
  pub fn workload_li(&self) -> &[SysWorkload] {
    &self.workload_li
  }

  /// Every process in execution order.
  #[must_use]
  pub fn invocation_li(&self) -> Vec<SysInvocation> {
    let config = &self.config;
    let pair = config.pair();
    let target_li: &[Target] = if config.tidb_baseline.is_some() {
      slice::from_ref(&config.primary)
    } else {
      &pair
    };
    let per_workload = config.phase_count(target_li.len());
    let mut out_li =
      Vec::with_capacity(target_li.len() * 2 + self.workload_li.len() * per_workload);
    for phase in [Phase::Cleanup, Phase::Prepare] {
      for &target in target_li {
        out_li.push(self.invocation(target, self.workload_li[0], phase, config.load_thread_cnt));
      }
    }
    for &workload in &self.workload_li {
      for &thread_cnt in &config.thread_li {
        for phase in [Phase::WarmUp, Phase::Run] {
          for &target in target_li {
            out_li.push(self.invocation(target, workload, phase, thread_cnt));
          }
        }
      }
    }
    out_li
  }

  /// Verifies that every paired invocation shares identical workload, thread
  /// and timing parameters across both targets, or validates single-target
  /// parameters when an offline TiDB baseline is supplied.
  ///
  /// # Errors
  ///
  /// Returns an input error when any pair differs beyond connection flags.
  pub fn verify_pair_parity(&self) -> Result<()> {
    let inv_li = self.invocation_li();
    if self.config.tidb_baseline.is_some() {
      for inv in &inv_li {
        if inv.target != self.config.primary {
          return Err(Error::Input(String::from(
            "baseline plan must target the configured primary only",
          )));
        }
        self.verify_single_fingerprint(inv)?;
      }
      return Ok(());
    }
    let (pair_li, rem) = inv_li.as_chunks::<2>();
    if !rem.is_empty() {
      return Err(Error::Input(String::from("unpaired plan invocation")));
    }
    for [anydb, tidb] in pair_li {
      if anydb.target != self.config.primary || tidb.target != Target::TiDb {
        return Err(Error::Input(String::from(
          "plan pair target order mismatch",
        )));
      }
      if anydb.phase != tidb.phase
        || anydb.workload != tidb.workload
        || anydb.thread_cnt != tidb.thread_cnt
      {
        return Err(Error::Input(format!(
          "plan pair metadata mismatch on {} {}",
          anydb.workload.name(),
          anydb.phase.name()
        )));
      }
      if anydb.workload_fingerprint() != tidb.workload_fingerprint() {
        return Err(Error::Input(format!(
          "plan pair parameters differ on {} {}",
          anydb.workload.name(),
          anydb.phase.name()
        )));
      }
      self.verify_single_fingerprint(anydb)?;
    }
    Ok(())
  }

  fn verify_single_fingerprint(&self, inv: &SysInvocation) -> Result<()> {
    let fingerprint = inv.workload_fingerprint();
    let expected_tables = format!("--tables={}", self.config.table_cnt);
    let expected_table_size = format!("--table-size={}", self.config.table_size);
    let expected_thread = format!("--threads={}", inv.thread_cnt);
    if !fingerprint.contains(&expected_tables)
      || !fingerprint.contains(&expected_table_size)
      || !fingerprint.contains(&expected_thread)
    {
      return Err(Error::Input(format!(
        "plan pair missing table or thread count on {}",
        inv.workload.name()
      )));
    }
    if inv.phase.is_timed() {
      let expected_time = format!("--time={}", self.timed_seconds(inv.phase));
      if !fingerprint.contains(&expected_time) {
        return Err(Error::Input(format!(
          "plan pair missing timing window on {}",
          inv.workload.name()
        )));
      }
    }
    Ok(())
  }

  /// Seconds of one timed phase.
  #[inline]
  const fn timed_seconds(&self, phase: Phase) -> u64 {
    match phase {
      Phase::WarmUp => self.config.warmup_s,
      _ => self.config.run_s,
    }
  }

  /// Builds one invocation.
  fn invocation(
    &self,
    target: Target,
    workload: SysWorkload,
    phase: Phase,
    thread_cnt: u32,
  ) -> SysInvocation {
    SysInvocation {
      target,
      workload,
      phase,
      thread_cnt,
      arg_li: self.arg_li(target, workload, phase, thread_cnt),
    }
  }

  /// Builds the full argument list.
  fn arg_li(
    &self,
    target: Target,
    workload: SysWorkload,
    phase: Phase,
    thread_cnt: u32,
  ) -> Vec<String> {
    let config = &self.config;
    let mut arg_li = Vec::with_capacity(18);
    arg_li.push(String::from(workload.name()));
    arg_li.push(format!("--db-driver={}", driver(target)));
    let prefix = if target.is_pg() { "pgsql" } else { "mysql" };
    arg_li.push(format!("--{prefix}-host={}", config.host));
    arg_li.push(format!("--{prefix}-port={}", config.port(target)));
    arg_li.push(format!("--{prefix}-user={}", config.user(target)));
    arg_li.push(format!("--{prefix}-password={}", config.password(target)));
    arg_li.push(format!("--{prefix}-db={}", config.db(target)));
    arg_li.push(format!("--tables={}", config.table_cnt));
    arg_li.push(format!("--table-size={}", config.table_size));
    arg_li.push(format!("--threads={thread_cnt}"));
    arg_li.push(format!("--percentile={REPORT_PERCENTILE}"));
    arg_li.push(String::from("--histogram=on"));
    arg_li.push(String::from("--report-interval=0"));
    if phase.is_timed() {
      arg_li.push(format!("--time={}", self.timed_seconds(phase)));
    }
    arg_li.push(String::from(phase.command()));
    arg_li
  }
}

impl SysConfig {
  /// Invocation count of one workload across every thread count.
  #[inline]
  const fn phase_count(&self, target_cnt: usize) -> usize {
    self.thread_li.len() * 2 * target_cnt
  }
}

/// sysbench database driver of `target`.
const fn driver(target: Target) -> &'static str {
  if target.is_pg() { "pgsql" } else { "mysql" }
}

/// Transcript file name shared by the plan and the runner.
fn output_file_name(
  target: Target,
  workload: SysWorkload,
  phase: Phase,
  thread_cnt: u32,
) -> String {
  format!(
    "{}-{}-{}-{thread_cnt}t.txt",
    target.name(),
    workload.name(),
    phase.name()
  )
}
