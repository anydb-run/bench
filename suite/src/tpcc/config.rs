//! Deterministic `go-tpc` invocation plan shared by both endpoints.
//!
//! One [`TpccConfig`] feeds both targets. [`TpccPlan::invocation_li`] emits,
//! per warehouse count, a best-effort cleanup and a schema load on both
//! targets, each thread count as an AnyDB warm-up and measured run followed
//! immediately by the TiDB pair, and finally the strict consistency check on
//! both targets. The AnyDB side can be the PostgreSQL listener or the MariaDB
//! listener; `primary` selects it statically. Keeping each AnyDB run next to
//! its TiDB twin keeps environmental drift symmetric.

use core::slice;
use std::path::{Path, PathBuf};

use crate::{
  error::{Error, Result},
  proc_util::{GO_TPC_PKG, build_go_arg_li},
  target::Target,
};

/// Default `go-tpc` binary built from `../ref/bench/go_tpc`.
pub const DEFAULT_GO_TPC: &str = "bin/go-tpc";
/// Default upstream `go-tpc` source directory.
pub const DEFAULT_GO_TPC_SRC: &str = "../ref/bench/go_tpc";
/// Lowest compared thread count.
pub const MIN_THREAD_CNT: u32 = 1;
/// Highest compared thread count.
pub const MAX_THREAD_CNT: u32 = 256;
/// Lowest compared warehouse count.
pub const MIN_WAREHOUSE_CNT: u32 = 1;
/// Highest compared warehouse count.
pub const MAX_WAREHOUSE_CNT: u32 = 1_000;
/// Default compared thread counts.
pub const DEFAULT_THREAD_LI: [u32; 3] = [8, 16, 32];
/// Full-run warehouse counts: the 1W single-node scale and the 10W scale.
pub const DEFAULT_WAREHOUSE_LI: [u32; 2] = [1, 10];
/// Smoke warehouse count.
pub const SMOKE_WAREHOUSE_LI: [u32; 1] = [1];
/// Default load and check concurrency.
pub const DEFAULT_LOAD_THREAD_CNT: u32 = 16;
/// Smoke load and check concurrency.
pub const SMOKE_LOAD_THREAD_CNT: u32 = 1;
/// Full-run warm-up seconds discarded before every measured invocation.
pub const FULL_WARMUP_S: u64 = 60;
/// Full-run measured seconds per invocation.
pub const FULL_RUN_S: u64 = 300;
/// Smoke warm-up seconds.
pub const SMOKE_WARMUP_S: u64 = 1;
/// Smoke measured seconds.
pub const SMOKE_RUN_S: u64 = 5;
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

/// Flags carrying connection state that must differ between targets.
const CONNECTION_FLAG_LI: [&str; 7] = ["-H", "-P", "-U", "-p", "-D", "-d", "--conn-params"];

/// Every parameter both targets share.
#[derive(Debug, Clone)]
pub struct TpccConfig {
  /// AnyDB endpoint compared first; either PostgreSQL or MariaDB.
  pub primary: Target,
  /// `go-tpc` binary.
  pub go_tpc: PathBuf,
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
  /// Optional paired TPC-C JSON report whose `tidb` samples replace live runs.
  pub tidb_baseline: Option<PathBuf>,
  /// Compared warehouse counts, strictly ascending.
  pub warehouse_li: Vec<u32>,
  /// Compared thread counts, strictly ascending.
  pub thread_li: Vec<u32>,
  /// Load and check concurrency.
  pub load_thread_cnt: u32,
  /// Warm-up seconds discarded before every measured invocation.
  pub warmup_s: u64,
  /// Measured seconds per invocation.
  pub run_s: u64,
}

impl TpccConfig {
  /// Fast sizes used by `--smoke` and the regression tests.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
      primary: Target::AnyDb,
      go_tpc: PathBuf::from(DEFAULT_GO_TPC),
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
      warehouse_li: SMOKE_WAREHOUSE_LI.to_vec(),
      thread_li: vec![MIN_THREAD_CNT],
      load_thread_cnt: SMOKE_LOAD_THREAD_CNT,
      warmup_s: SMOKE_WARMUP_S,
      run_s: SMOKE_RUN_S,
    }
  }

  /// Reproducible comparison sizes used by a full run.
  #[must_use]
  pub fn full() -> Self {
    Self {
      warehouse_li: DEFAULT_WAREHOUSE_LI.to_vec(),
      thread_li: DEFAULT_THREAD_LI.to_vec(),
      load_thread_cnt: DEFAULT_LOAD_THREAD_CNT,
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
  /// Returns an input error for an empty identifier, a zero count, or a
  /// warehouse or thread list outside the accepted range, unsorted or
  /// duplicated.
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
    validate_ascending(
      "warehouse",
      &self.warehouse_li,
      MIN_WAREHOUSE_CNT,
      MAX_WAREHOUSE_CNT,
    )?;
    validate_ascending("thread", &self.thread_li, MIN_THREAD_CNT, MAX_THREAD_CNT)
  }
}

/// Validates that `value_li` is non-empty, strictly ascending and in range.
fn validate_ascending(name: &str, value_li: &[u32], min: u32, max: u32) -> Result<()> {
  if value_li.is_empty() {
    return Err(Error::Input(format!(
      "at least one {name} count is required"
    )));
  }
  let mut last = 0;
  for &value in value_li {
    if !(min..=max).contains(&value) {
      return Err(Error::Input(format!(
        "{name} count {value} is outside {min}..={max}"
      )));
    }
    if value <= last {
      return Err(Error::Input(format!(
        "{name} counts must be strictly ascending"
      )));
    }
    last = value;
  }
  Ok(())
}

impl Default for TpccConfig {
  fn default() -> Self {
    Self::full()
  }
}

/// One phase of a `go-tpc` invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Phase {
  /// Best-effort table drop before a fresh load.
  Cleanup,
  /// Schema creation and warehouse loading.
  Prepare,
  /// Discarded run that warms caches.
  WarmUp,
  /// Measured run.
  Run,
  /// Strict `tpcc check` consistency verification.
  Check,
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
      Self::Check => "check",
    }
  }

  /// `go-tpc tpcc` subcommand.
  #[inline]
  pub const fn action(self) -> &'static str {
    match self {
      Self::Cleanup => "cleanup",
      Self::Prepare => "prepare",
      Self::WarmUp | Self::Run => "run",
      Self::Check => "check",
    }
  }

  /// Whether the phase records a discardable or measured transaction run.
  #[inline]
  pub const fn is_timed(self) -> bool {
    matches!(self, Self::WarmUp | Self::Run)
  }
}

/// One `go-tpc` process invocation.
#[derive(Debug, Clone)]
pub struct TpccInvocation {
  /// Compared endpoint.
  pub target: Target,
  /// Warehouse count of the loaded dataset.
  pub warehouse_cnt: u32,
  /// Execution phase.
  pub phase: Phase,
  /// Worker count of this process.
  pub thread_cnt: u32,
  /// Arguments excluding the program path.
  pub arg_li: Vec<String>,
}

impl TpccInvocation {
  /// Deterministic transcript file name.
  #[must_use]
  pub fn file_name(&self) -> String {
    output_file_name(self.target, self.warehouse_cnt, self.phase, self.thread_cnt)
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
  /// The connection tuple is the only permitted difference, so the
  /// fingerprint omits those flags while keeping the action, warehouse count,
  /// worker count and timing window.
  #[must_use]
  pub fn workload_fingerprint(&self) -> String {
    let mut out = String::new();
    let mut idx = 0;
    while idx < self.arg_li.len() {
      let arg = self.arg_li[idx].as_str();
      if CONNECTION_FLAG_LI.contains(&arg) {
        idx += 2;
        continue;
      }
      if arg.starts_with('-')
        && let Some(value) = self.arg_li.get(idx + 1)
        && !value.starts_with('-')
      {
        out.push_str(&format!("{arg}={value}\n"));
        idx += 2;
        continue;
      }
      out.push_str(arg);
      out.push('\n');
      idx += 1;
    }
    out
  }
}

/// Ordered process plan for one comparison run.
#[derive(Debug, Clone)]
pub struct TpccPlan {
  config: TpccConfig,
}

impl TpccPlan {
  /// Builds a validated plan.
  ///
  /// # Errors
  ///
  /// Returns an input error for invalid configuration.
  pub fn new(config: TpccConfig) -> Result<Self> {
    config.validate()?;
    Ok(Self { config })
  }

  /// Shared configuration.
  #[inline]
  pub fn config(&self) -> &TpccConfig {
    &self.config
  }

  /// Every process in execution order.
  #[must_use]
  pub fn invocation_li(&self) -> Vec<TpccInvocation> {
    let config = &self.config;
    let pair = config.pair();
    let target_li: &[Target] = if config.tidb_baseline.is_some() {
      slice::from_ref(&config.primary)
    } else {
      &pair
    };
    let per_warehouse = target_li.len() * (2 + config.thread_li.len() * 2) + target_li.len();
    let mut out_li = Vec::with_capacity(config.warehouse_li.len() * per_warehouse);
    for &warehouse_cnt in &config.warehouse_li {
      for &target in target_li {
        out_li.push(self.invocation(
          target,
          warehouse_cnt,
          Phase::Cleanup,
          config.load_thread_cnt,
        ));
      }
      for &target in target_li {
        out_li.push(self.invocation(
          target,
          warehouse_cnt,
          Phase::Prepare,
          config.load_thread_cnt,
        ));
      }
      for &thread_cnt in &config.thread_li {
        for phase in [Phase::WarmUp, Phase::Run] {
          for &target in target_li {
            out_li.push(self.invocation(target, warehouse_cnt, phase, thread_cnt));
          }
        }
      }
      for &target in target_li {
        out_li.push(self.invocation(target, warehouse_cnt, Phase::Check, config.load_thread_cnt));
      }
    }
    out_li
  }

  /// Verifies that every paired invocation shares identical warehouse, thread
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
        || anydb.warehouse_cnt != tidb.warehouse_cnt
        || anydb.thread_cnt != tidb.thread_cnt
      {
        return Err(Error::Input(format!(
          "plan pair metadata mismatch on {} {}",
          anydb.phase.name(),
          anydb.warehouse_cnt
        )));
      }
      if anydb.workload_fingerprint() != tidb.workload_fingerprint() {
        return Err(Error::Input(format!(
          "plan pair parameters differ on {} {}",
          anydb.phase.name(),
          anydb.warehouse_cnt
        )));
      }
      self.verify_single_fingerprint(anydb)?;
    }
    Ok(())
  }

  fn verify_single_fingerprint(&self, inv: &TpccInvocation) -> Result<()> {
    let fingerprint = inv.workload_fingerprint();
    let expected_warehouse = format!("--warehouses={}", inv.warehouse_cnt);
    let expected_thread = format!("-T={}", inv.thread_cnt);
    if !fingerprint.contains(&expected_warehouse) || !fingerprint.contains(&expected_thread) {
      return Err(Error::Input(format!(
        "plan pair missing warehouse or thread count on {}",
        inv.phase.name()
      )));
    }
    if inv.phase.is_timed() {
      let expected_time = format!("{}s", self.timed_seconds(inv.phase));
      if !fingerprint.contains(&expected_time) {
        return Err(Error::Input(format!(
          "plan pair missing timing window on {}",
          inv.phase.name()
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
    warehouse_cnt: u32,
    phase: Phase,
    thread_cnt: u32,
  ) -> TpccInvocation {
    TpccInvocation {
      target,
      warehouse_cnt,
      phase,
      thread_cnt,
      arg_li: self.arg_li(target, warehouse_cnt, phase, thread_cnt),
    }
  }

  /// Builds the full argument list.
  fn arg_li(
    &self,
    target: Target,
    warehouse_cnt: u32,
    phase: Phase,
    thread_cnt: u32,
  ) -> Vec<String> {
    let config = &self.config;
    let mut arg_li = Vec::with_capacity(28);
    arg_li.push(String::from("tpcc"));
    arg_li.push(String::from("--warehouses"));
    arg_li.push(warehouse_cnt.to_string());
    arg_li.push(String::from(phase.action()));
    if phase == Phase::Check {
      arg_li.push(String::from("--check-all"));
    }
    push_pair(&mut arg_li, "-T", &thread_cnt.to_string());
    push_pair(&mut arg_li, "-d", driver(target));
    push_pair(&mut arg_li, "-H", &config.host);
    push_pair(&mut arg_li, "-P", &config.port(target).to_string());
    push_pair(&mut arg_li, "-U", config.user(target));
    push_pair(&mut arg_li, "-p", config.password(target));
    push_pair(&mut arg_li, "-D", config.db(target));
    if target.is_pg() {
      push_pair(&mut arg_li, "--conn-params", "sslmode=disable");
    }
    push_pair(&mut arg_li, "--output", "json");
    push_pair(&mut arg_li, "--interval", &format!("{}s", config.run_s + 1));
    if phase.is_timed() {
      push_pair(
        &mut arg_li,
        "--time",
        &format!("{}s", self.timed_seconds(phase)),
      );
    }
    arg_li
  }
}

/// `go-tpc` database driver of `target`.
const fn driver(target: Target) -> &'static str {
  if target.is_pg() { "postgres" } else { "mysql" }
}

/// Appends one `flag value` pair.
fn push_pair(arg_li: &mut Vec<String>, flag: &str, value: &str) {
  arg_li.push(String::from(flag));
  arg_li.push(String::from(value));
}

/// Transcript file name shared by the plan and the runner.
fn output_file_name(target: Target, warehouse_cnt: u32, phase: Phase, thread_cnt: u32) -> String {
  format!(
    "{}-{}-{warehouse_cnt}w-{thread_cnt}t.txt",
    target.name(),
    phase.name()
  )
}

/// Builds the `go build` argument list compiling `src_dir` into `out_bin`.
#[must_use]
pub fn build_go_tpc_arg_li(src_dir: &Path, out_bin: &Path) -> Vec<String> {
  build_go_arg_li(src_dir, out_bin, GO_TPC_PKG)
}
