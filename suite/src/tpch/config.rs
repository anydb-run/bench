//! Deterministic `go-tpc tpch` invocation plan shared by both endpoints.
//!
//! One [`TpchConfig`] feeds both targets. Every cold and warm invocation uses
//! `--count` instead of a wall-clock window, so each of the 22 queries gets an
//! exact number of executions and a repeated run reproduces the same plan.
//! Connection flags are the only permitted difference between a pair.

use std::path::{Path, PathBuf};

pub use crate::tpcc::config::{DEFAULT_GO_TPC, DEFAULT_GO_TPC_SRC};
use crate::{
  error::{Error, Result},
  target::Target,
  tpch::query::{QUERY_CNT, QUERY_LI, csv_for_indices, query},
};

/// Default scale factor.
pub const DEFAULT_SCALE_FACTOR: u32 = 1;
/// Smoke warm repetitions per query.
pub const SMOKE_WARM_REPEAT_CNT: u32 = 1;
/// Full warm repetitions per query.
pub const FULL_WARM_REPEAT_CNT: u32 = 3;
/// Default loopback host shared by both servers.
pub const DEFAULT_HOST: &str = "127.0.0.1";
/// Default `anydbd` database.
pub const DEFAULT_ANYDB_DB: &str = "anydb";
/// Default `anydbd` login role.
pub const DEFAULT_ANYDB_USER: &str = "anydb";
/// Default `anydbd` password.
pub const DEFAULT_ANYDB_PASSWORD: &str = "secret";
/// Default `tidb-server` database.
pub const DEFAULT_TIDB_DB: &str = "test";
/// Default `tidb-server` login user.
pub const DEFAULT_TIDB_USER: &str = "root";

/// Flags carrying connection state that must differ between targets.
const CONNECTION_FLAG_LI: [&str; 7] = ["-H", "-P", "-U", "-p", "-D", "-d", "--conn-params"];

/// Every parameter shared by both targets.
#[derive(Debug, Clone)]
pub struct TpchConfig {
  /// `go-tpc` binary.
  pub go_tpc: PathBuf,
  /// Shared server host.
  pub host: String,
  /// `anydbd` wire port.
  pub anydb_port: u16,
  /// `anydbd` MariaDB wire port.
  pub mariadb_port: u16,
  /// `tidb-server` wire port.
  pub tidb_port: u16,
  /// `anydbd` database.
  pub anydb_db: String,
  /// `anydbd` MariaDB database.
  pub mariadb_db: String,
  /// `anydbd` login user.
  pub anydb_user: String,
  /// `anydbd` MariaDB login user.
  pub mariadb_user: String,
  /// `anydbd` login password.
  pub anydb_password: String,
  /// `anydbd` MariaDB login password.
  pub mariadb_password: String,
  /// `tidb-server` database.
  pub tidb_db: String,
  /// `tidb-server` login user.
  pub tidb_user: String,
  /// `tidb-server` login password.
  pub tidb_password: String,
  /// TPC-H scale factor.
  pub scale_factor: u32,
  /// Warm repetitions per query.
  pub warm_repeat_cnt: u32,
  /// Whether the SF1 answer files are checked during the measured runs.
  pub check_output: bool,
  /// Whether the seeded tables are dropped after the run.
  pub cleanup: bool,
  /// Whether existing seeded tables are reused without cleanup or prepare.
  pub reuse_data: bool,
  /// Optional prior paired JSON report supplying offline TiDB timings.
  pub tidb_baseline: Option<PathBuf>,
  /// Optional subset of TPC-H query indices (`1..=22`); empty means all 22.
  pub query_li: Vec<u8>,
}

impl TpchConfig {
  /// Fast sizing used by `--smoke` and the regression tests.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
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
      scale_factor: DEFAULT_SCALE_FACTOR,
      warm_repeat_cnt: SMOKE_WARM_REPEAT_CNT,
      check_output: true,
      cleanup: true,
      reuse_data: false,
      tidb_baseline: None,
      query_li: Vec::new(),
    }
  }

  /// Reproducible comparison sizing used by a full run.
  #[must_use]
  pub fn full() -> Self {
    Self {
      warm_repeat_cnt: FULL_WARM_REPEAT_CNT,
      ..Self::smoke()
    }
  }

  /// Wire port of `target`.
  #[inline]
  pub const fn port(&self, target: Target) -> u16 {
    match target {
      Target::AnyDb => self.anydb_port,
      Target::AnyDbMariaDb => self.mariadb_port,
      Target::TiDb => self.tidb_port,
    }
  }

  /// Database of `target`.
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

  /// Selected TPC-H query indices in execution order.
  #[must_use]
  pub fn selected_query_li(&self) -> Vec<u8> {
    if self.query_li.is_empty() {
      QUERY_LI.iter().map(|q| q.index).collect()
    } else {
      self.query_li.clone()
    }
  }

  /// Whether Q1 is part of the selected query set.
  #[must_use]
  pub fn includes_q1(&self) -> bool {
    self.query_li.is_empty() || self.query_li.contains(&1)
  }

  /// Selected query indices executed via `go-tpc` (excluding Q1).
  #[must_use]
  pub fn go_tpc_query_li(&self) -> Vec<u8> {
    self
      .selected_query_li()
      .into_iter()
      .filter(|&idx| idx != 1)
      .collect()
  }

  /// Cold execution count: one execution of every selected query.
  #[inline]
  pub fn cold_count(&self) -> u64 {
    let cnt = if self.query_li.is_empty() {
      QUERY_CNT
    } else {
      self.query_li.len()
    };
    cnt as u64
  }

  /// Warm execution count: `warm_repeat_cnt` executions of every selected query.
  #[inline]
  pub fn warm_count(&self) -> u64 {
    self.cold_count() * u64::from(self.warm_repeat_cnt)
  }

  /// Query count passed to one `go-tpc` cold invocation.
  #[inline]
  pub fn go_tpc_cold_count(&self) -> u64 {
    self.go_tpc_query_li().len() as u64
  }

  /// Query count passed to one `go-tpc` warm invocation.
  #[inline]
  pub fn go_tpc_warm_count(&self) -> u64 {
    self.go_tpc_cold_count() * u64::from(self.warm_repeat_cnt)
  }

  /// Whether the measured runs can use the SF1 answer files.
  #[inline]
  pub const fn verifies_output(&self) -> bool {
    self.check_output && self.scale_factor == 1
  }

  /// Rejects settings that would make the comparison meaningless.
  ///
  /// # Errors
  ///
  /// Returns an input error for an empty identifier, a zero scale factor or no
  /// warm repetition.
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
    if self.scale_factor == 0 || self.warm_repeat_cnt == 0 {
      return Err(Error::Input(String::from(
        "scale_factor and warm_repeat_cnt must be positive",
      )));
    }
    for &idx in &self.query_li {
      query(idx)?;
    }
    Ok(())
  }
}

impl Default for TpchConfig {
  fn default() -> Self {
    Self::full()
  }
}

/// One phase of the TPC-H comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
  /// Remove stale tables before loading.
  CleanupBefore,
  /// Create and load the SF dataset.
  Prepare,
  /// One cold execution of every query.
  ColdRun,
  /// Repeated warm executions of every query.
  WarmRun,
  /// Remove the seeded tables.
  CleanupAfter,
}

impl Phase {
  /// Report and file name spelling.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::CleanupBefore => "cleanup-before",
      Self::Prepare => "prepare",
      Self::ColdRun => "cold",
      Self::WarmRun => "warm",
      Self::CleanupAfter => "cleanup-after",
    }
  }

  /// `go-tpc tpch` subcommand.
  #[inline]
  pub const fn action(self) -> &'static str {
    match self {
      Self::CleanupBefore | Self::CleanupAfter => "cleanup",
      Self::Prepare => "prepare",
      Self::ColdRun | Self::WarmRun => "run",
    }
  }

  /// Whether the phase executes measured queries.
  #[inline]
  pub const fn is_timed(self) -> bool {
    matches!(self, Self::ColdRun | Self::WarmRun)
  }
}

/// One `go-tpc tpch` process invocation.
#[derive(Debug, Clone)]
pub struct TpchInvocation {
  /// Compared endpoint.
  pub target: Target,
  /// Execution phase.
  pub phase: Phase,
  /// Total executed query count.
  pub count: u64,
  /// Arguments excluding the program path.
  pub arg_li: Vec<String>,
}

impl TpchInvocation {
  /// Deterministic transcript file name.
  #[must_use]
  pub fn file_name(&self) -> String {
    format!("{}-{}.txt", self.target.name(), self.phase.name())
  }

  /// Command line with the program path, used in logs and failures.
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
  /// The connection tuple is the only permitted difference, so the fingerprint
  /// keeps the action, scale factor, execution count and output check.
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
pub struct TpchPlan {
  /// Shared configuration.
  config: TpchConfig,
}

impl TpchPlan {
  /// Builds a validated plan.
  ///
  /// # Errors
  ///
  /// Returns an input error for invalid configuration.
  pub fn new(config: TpchConfig) -> Result<Self> {
    config.validate()?;
    Ok(Self { config })
  }

  /// Shared configuration.
  #[inline]
  pub fn config(&self) -> &TpchConfig {
    &self.config
  }

  /// Every process in execution order.
  #[must_use]
  pub fn invocation_li(&self) -> Vec<TpchInvocation> {
    let target_li: &[Target] = if self.config.tidb_baseline.is_some() {
      &[Target::AnyDb]
    } else {
      &Target::LIST
    };
    let has_go_tpc_query = !self.config.go_tpc_query_li().is_empty();
    let mut out_li = Vec::with_capacity(target_li.len() * 5);
    if !self.config.reuse_data {
      for phase in [Phase::CleanupBefore, Phase::Prepare] {
        for &target in target_li {
          out_li.push(self.invocation(target, phase));
        }
      }
    }
    if has_go_tpc_query {
      for phase in [Phase::ColdRun, Phase::WarmRun] {
        for &target in target_li {
          out_li.push(self.invocation(target, phase));
        }
      }
    }
    if self.config.cleanup && !self.config.reuse_data {
      for &target in target_li {
        out_li.push(self.invocation(target, Phase::CleanupAfter));
      }
    }
    out_li
  }

  /// Verifies that every paired invocation shares identical workload
  /// parameters across both targets, or validates single-target flags when an
  /// offline TiDB baseline is supplied.
  ///
  /// # Errors
  ///
  /// Returns an input error when a pair differs beyond connection flags.
  pub fn verify_pair_parity(&self) -> Result<()> {
    let inv_li = self.invocation_li();
    if self.config.tidb_baseline.is_some() {
      for inv in &inv_li {
        if inv.target != Target::AnyDb {
          return Err(Error::Input(String::from(
            "baseline plan must target anydbd only",
          )));
        }
        let fingerprint = inv.workload_fingerprint();
        let expected_count = format!("--count={}", inv.count);
        if !fingerprint.contains(&expected_count) {
          return Err(Error::Input(format!(
            "plan missing execution count on {}",
            inv.phase.name()
          )));
        }
        if inv.phase.is_timed()
          && self.config.verifies_output()
          && !fingerprint.contains("--check=true")
        {
          return Err(Error::Input(format!(
            "plan missing output check on {}",
            inv.phase.name()
          )));
        }
      }
      return Ok(());
    }
    let (pair_li, rem) = inv_li.as_chunks::<2>();
    if !rem.is_empty() {
      return Err(Error::Input(String::from("unpaired plan invocation")));
    }
    for [anydb, tidb] in pair_li {
      if anydb.target != Target::AnyDb || tidb.target != Target::TiDb {
        return Err(Error::Input(String::from(
          "plan pair target order mismatch",
        )));
      }
      if anydb.phase != tidb.phase || anydb.count != tidb.count {
        return Err(Error::Input(format!(
          "plan pair metadata mismatch on {}",
          anydb.phase.name()
        )));
      }
      if anydb.workload_fingerprint() != tidb.workload_fingerprint() {
        return Err(Error::Input(format!(
          "plan pair parameters differ on {}",
          anydb.phase.name()
        )));
      }
      let fingerprint = anydb.workload_fingerprint();
      let expected_count = format!("--count={}", anydb.count);
      if !fingerprint.contains(&expected_count) {
        return Err(Error::Input(format!(
          "plan pair missing execution count on {}",
          anydb.phase.name()
        )));
      }
      if anydb.phase.is_timed()
        && self.config.verifies_output()
        && !fingerprint.contains("--check=true")
      {
        return Err(Error::Input(format!(
          "plan pair missing output check on {}",
          anydb.phase.name()
        )));
      }
    }
    Ok(())
  }

  /// Builds one invocation.
  fn invocation(&self, target: Target, phase: Phase) -> TpchInvocation {
    let count = match phase {
      Phase::ColdRun => self.config.go_tpc_cold_count(),
      Phase::WarmRun => self.config.go_tpc_warm_count(),
      Phase::CleanupBefore | Phase::Prepare | Phase::CleanupAfter => 1,
    };
    TpchInvocation {
      target,
      phase,
      count,
      arg_li: self.arg_li(target, phase, count),
    }
  }

  /// Builds the full argument list.
  fn arg_li(&self, target: Target, phase: Phase, count: u64) -> Vec<String> {
    let config = &self.config;
    let mut arg_li = Vec::with_capacity(28);
    let go_tpc_q_li = config.go_tpc_query_li();
    let queries_csv = if go_tpc_q_li.is_empty() {
      csv_for_indices(&QUERY_LI.iter().map(|q| q.index).collect::<Vec<_>>())
    } else {
      csv_for_indices(&go_tpc_q_li)
    };
    arg_li.push(String::from("tpch"));
    push_pair(&mut arg_li, "--queries", &queries_csv);
    push_pair(&mut arg_li, "--sf", &config.scale_factor.to_string());
    arg_li.push(String::from(phase.action()));
    if phase == Phase::Prepare {
      arg_li.push(String::from("--analyze"));
      arg_li.push(String::from("--dropdata"));
    }
    if phase.is_timed() && config.verifies_output() {
      arg_li.push(String::from("--check=true"));
    }
    push_pair(&mut arg_li, "-T", "1");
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
    push_pair(&mut arg_li, "--interval", "1h");
    push_pair(&mut arg_li, "--count", &count.to_string());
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

/// Builds the `go build` argument list compiling `src_dir` into `out_bin`.
#[must_use]
pub fn build_go_tpc_arg_li(src_dir: &Path, out_bin: &Path) -> Vec<String> {
  vec![
    String::from("build"),
    String::from("-C"),
    src_dir.to_string_lossy().into_owned(),
    String::from("-o"),
    out_bin.to_string_lossy().into_owned(),
    String::from("./cmd/go-tpc"),
  ]
}
