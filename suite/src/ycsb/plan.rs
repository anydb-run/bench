//! Deterministic invocation plan shared by both endpoints.
//!
//! One [`YcsbConfig`] feeds both targets. [`Plan::invocation_li`] emits, for
//! every workload, the schema load on both targets and then each thread count
//! as an AnyDB run immediately followed by a TiDB run, so environmental drift
//! affects a pair equally instead of biasing whichever target ran later. The
//! AnyDB side is selected by `primary` and may be the PostgreSQL or MariaDB
//! listener.

use core::slice::from_ref;
use std::path::{Path, PathBuf};

use crate::{
  error::{Error, Result},
  target::Target,
  ycsb::Workload,
};

/// Default `go-ycsb` binary built from `../ref/bench/go_ycsb`.
pub const DEFAULT_GO_YCSB: &str = "bin/go-ycsb";
/// Default upstream `go-ycsb` source directory.
pub const DEFAULT_GO_YCSB_SRC: &str = "../ref/bench/go_ycsb";
/// Default upstream workload property directory.
pub const DEFAULT_WORKLOAD_DIR: &str = "../ref/bench/go_ycsb/workloads";
/// Lowest compared thread count.
pub const MIN_THREAD_CNT: u32 = 8;
/// Highest compared thread count.
pub const MAX_THREAD_CNT: u32 = 32;
/// Default compared thread counts.
pub const DEFAULT_THREAD_LI: [u32; 3] = [8, 16, 32];
/// Default load-phase concurrency.
pub const DEFAULT_LOAD_THREAD_CNT: u32 = 32;
/// Full-run rows loaded before measurement.
pub const FULL_RECORD_CNT: u64 = 1_000_000;
/// Full-run measured operations per invocation.
pub const FULL_OP_CNT: u64 = 1_000_000;
/// Full-run warm-up seconds excluded from the histograms.
pub const FULL_WARMUP_S: u64 = 30;
/// Smoke rows loaded before measurement.
pub const SMOKE_RECORD_CNT: u64 = 10_000;
/// Smoke measured operations per invocation.
pub const SMOKE_OP_CNT: u64 = 20_000;
/// Smoke warm-up seconds kept short so warm-up never exhausts `SMOKE_OP_CNT`.
pub const SMOKE_WARMUP_S: u64 = 1;
/// Fixed YCSB field count.
pub const DEFAULT_FIELD_CNT: u64 = 10;
/// Fixed YCSB field width in bytes.
pub const DEFAULT_FIELD_LEN: u64 = 100;
/// Default table name.
pub const DEFAULT_TABLE: &str = "usertable";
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
/// Default request distribution, matching the upstream workload files.
pub const DEFAULT_REQUEST_DISTRIBUTION: &str = "uniform";

/// Every parameter both targets share.
#[derive(Debug, Clone)]
pub struct YcsbConfig {
  /// AnyDB endpoint compared first; either PostgreSQL or MariaDB.
  pub primary: Target,
  /// `go-ycsb` binary.
  pub go_ycsb: PathBuf,
  /// Directory holding `workloada` through `workloadf`.
  pub workload_dir: PathBuf,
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
  /// Table name.
  pub table: String,
  /// Rows loaded before the measured phase.
  pub record_cnt: u64,
  /// Measured operations per run invocation.
  pub op_cnt: u64,
  /// Compared thread counts, strictly ascending.
  pub thread_li: Vec<u32>,
  /// Load-phase concurrency.
  pub load_thread_cnt: u32,
  /// Warm-up seconds excluded from every measured distribution.
  pub warmup_s: u64,
  /// Field count of the fixed schema.
  pub field_cnt: u64,
  /// Field width in bytes.
  pub field_len: u64,
  /// YCSB request distribution.
  pub request_distribution: String,
  /// Open-loop rate per second; zero keeps the closed-loop default.
  pub target_ops_per_s: u64,
  /// Optional prior paired JSON report supplying offline TiDB samples.
  pub tidb_baseline: Option<PathBuf>,
}

impl YcsbConfig {
  /// Fast sizes used by `--smoke` and the regression tests.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
      primary: Target::AnyDb,
      go_ycsb: PathBuf::from(DEFAULT_GO_YCSB),
      workload_dir: PathBuf::from(DEFAULT_WORKLOAD_DIR),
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
      table: String::from(DEFAULT_TABLE),
      record_cnt: SMOKE_RECORD_CNT,
      op_cnt: SMOKE_OP_CNT,
      thread_li: vec![MIN_THREAD_CNT],
      load_thread_cnt: MIN_THREAD_CNT,
      warmup_s: SMOKE_WARMUP_S,
      field_cnt: DEFAULT_FIELD_CNT,
      field_len: DEFAULT_FIELD_LEN,
      request_distribution: String::from(DEFAULT_REQUEST_DISTRIBUTION),
      target_ops_per_s: 0,
      tidb_baseline: None,
    }
  }

  /// Reproducible comparison sizes used by a full run.
  #[must_use]
  pub fn full() -> Self {
    Self {
      record_cnt: FULL_RECORD_CNT,
      op_cnt: FULL_OP_CNT,
      thread_li: DEFAULT_THREAD_LI.to_vec(),
      load_thread_cnt: DEFAULT_LOAD_THREAD_CNT,
      warmup_s: FULL_WARMUP_S,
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

  /// Upstream property file of `workload`.
  #[inline]
  pub fn workload_path(&self, workload: Workload) -> PathBuf {
    self.workload_dir.join(workload.file())
  }

  /// Rejects parameters that would make the comparison meaningless.
  ///
  /// # Errors
  ///
  /// Returns an input error for an empty identifier, a zero count, or a thread
  /// list outside the 8 to 32 range, unsorted, or duplicated.
  pub fn validate(&self) -> Result<()> {
    for (name, value) in [
      ("host", self.host.as_str()),
      ("anydb_db", self.anydb_db.as_str()),
      ("mariadb_db", self.mariadb_db.as_str()),
      ("anydb_user", self.anydb_user.as_str()),
      ("mariadb_user", self.mariadb_user.as_str()),
      ("tidb_db", self.tidb_db.as_str()),
      ("tidb_user", self.tidb_user.as_str()),
      ("table", self.table.as_str()),
      ("request_distribution", self.request_distribution.as_str()),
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
    if self.record_cnt == 0 || self.op_cnt == 0 {
      return Err(Error::Input(String::from(
        "record_cnt and op_cnt must be positive",
      )));
    }
    if self.field_cnt == 0 || self.field_len == 0 {
      return Err(Error::Input(String::from(
        "field_cnt and field_len must be positive",
      )));
    }
    if self.load_thread_cnt == 0 {
      return Err(Error::Input(String::from(
        "load_thread_cnt must be positive",
      )));
    }
    self.validate_thread_li()?;
    // go-ycsb aborts when one worker cannot receive a single operation.
    let max_thread = self.thread_li.iter().copied().max().unwrap_or_default();
    if self.op_cnt < u64::from(max_thread) {
      return Err(Error::Input(format!(
        "op_cnt {} is smaller than the largest thread count {max_thread}",
        self.op_cnt
      )));
    }
    if self.record_cnt < u64::from(self.load_thread_cnt) {
      return Err(Error::Input(format!(
        "record_cnt {} is smaller than load_thread_cnt {}",
        self.record_cnt, self.load_thread_cnt
      )));
    }
    Ok(())
  }

  /// Validates the compared thread counts.
  fn validate_thread_li(&self) -> Result<()> {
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

impl Default for YcsbConfig {
  fn default() -> Self {
    Self::full()
  }
}

/// One phase of a `go-ycsb` invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
  /// Schema creation and record loading.
  Load,
  /// Measured operation run.
  Run,
}

impl Phase {
  /// Positional `go-ycsb` command name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::Load => "load",
      Self::Run => "run",
    }
  }
}

/// One `go-ycsb` process invocation.
#[derive(Debug, Clone)]
pub struct Invocation {
  /// Compared endpoint.
  pub target: Target,
  /// YCSB workload.
  pub workload: Workload,
  /// Load or measured run.
  pub phase: Phase,
  /// Worker count of this process.
  pub thread_cnt: u32,
  /// Arguments excluding the program path.
  pub arg_li: Vec<String>,
}

impl Invocation {
  /// Deterministic measurement file name.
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

  /// Workload properties that must match across both targets.
  ///
  /// The connection tuple and the measurement file path are the only
  /// permitted differences; the fingerprint is empty of both so two targets
  /// can be compared directly.
  #[must_use]
  pub fn workload_fingerprint(&self) -> String {
    let mut skip_li: Vec<&str> = vec!["measurement.output_file"];
    for target in [Target::AnyDb, Target::AnyDbMariaDb, Target::TiDb] {
      skip_li.extend(ycsb_key_li(target));
      skip_li.extend(ycsb_extra_li(target).iter().map(|(key, _)| *key));
    }
    let mut out = String::new();
    let mut idx = 0;
    while idx + 1 < self.arg_li.len() {
      if self.arg_li[idx] == "-p" {
        let prop = &self.arg_li[idx + 1];
        if let Some((key, _)) = prop.split_once('=')
          && !skip_li.contains(&key)
        {
          out.push_str(prop);
          out.push('\n');
        }
        idx += 2;
      } else {
        idx += 1;
      }
    }
    out
  }
}

/// Ordered process plan for one comparison run.
#[derive(Debug, Clone)]
pub struct Plan {
  config: YcsbConfig,
  workload_li: Vec<Workload>,
}

impl Plan {
  /// Builds a validated plan.
  ///
  /// # Errors
  ///
  /// Returns an input error for invalid configuration or no workload.
  pub fn new(config: YcsbConfig, workload_li: Vec<Workload>) -> Result<Self> {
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
  pub fn config(&self) -> &YcsbConfig {
    &self.config
  }

  /// Canonical workload order.
  #[inline]
  pub fn workload_li(&self) -> &[Workload] {
    &self.workload_li
  }

  /// Every process in execution order.
  ///
  /// Each workload starts from its own schema load on both targets, so update
  /// heavy runs cannot leak rows into the next workload. For every thread count
  /// the AnyDB run is immediately followed by the TiDB run. `out_dir` receives
  /// one JSON file per invocation.
  #[must_use]
  pub fn invocation_li(&self, out_dir: &Path) -> Vec<Invocation> {
    let pair = self.config.pair();
    let target_li: &[Target] = if self.config.tidb_baseline.is_some() {
      from_ref(&self.config.primary)
    } else {
      &pair
    };
    let thread_cnt = self.config.thread_li.len();
    let mut out_li =
      Vec::with_capacity(self.workload_li.len() * (target_li.len() + thread_cnt * target_li.len()));
    for &workload in &self.workload_li {
      for &target in target_li {
        out_li.push(self.load_invocation(target, workload, out_dir));
      }
      for &thread_cnt in &self.config.thread_li {
        for &target in target_li {
          out_li.push(self.run_invocation(target, workload, thread_cnt, out_dir));
        }
      }
    }
    out_li
  }

  /// Verifies that every paired invocation shares identical workload, thread,
  /// record, operation and warm-up parameters across both targets, or validates
  /// single-target flags when an offline TiDB baseline is supplied.
  ///
  /// # Errors
  ///
  /// Returns an input error when any pair differs beyond connection keys.
  pub fn verify_pair_parity(&self, out_dir: &Path) -> Result<()> {
    let inv_li = self.invocation_li(out_dir);
    let expected_record = format!("recordcount={}", self.config.record_cnt);
    let expected_op = format!("operationcount={}", self.config.op_cnt);
    let expected_warmup = format!("warmuptime={}", self.config.warmup_s);
    if self.config.tidb_baseline.is_some() {
      for inv in &inv_li {
        if inv.target != self.config.primary {
          return Err(Error::Input(String::from(
            "baseline plan must target the configured primary only",
          )));
        }
        let fp = inv.workload_fingerprint();
        let expected_thread = format!("threadcount={}", inv.thread_cnt);
        if !fp.contains(&expected_record)
          || !fp.contains(&expected_op)
          || !fp.contains(&expected_thread)
        {
          return Err(Error::Input(format!(
            "plan missing record, operation or thread count on {}",
            inv.workload.name()
          )));
        }
        if inv.phase == Phase::Run && !fp.contains(&expected_warmup) {
          return Err(Error::Input(format!(
            "plan missing warm-up window on {}",
            inv.workload.name()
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
      let anydb_fp = anydb.workload_fingerprint();
      let tidb_fp = tidb.workload_fingerprint();
      if anydb_fp != tidb_fp {
        return Err(Error::Input(format!(
          "plan pair workload parameters differ on {} {}",
          anydb.workload.name(),
          anydb.phase.name()
        )));
      }
      let expected_thread = format!("threadcount={}", anydb.thread_cnt);
      if !anydb_fp.contains(&expected_record)
        || !anydb_fp.contains(&expected_op)
        || !anydb_fp.contains(&expected_thread)
      {
        return Err(Error::Input(format!(
          "plan pair missing record, operation or thread count on {}",
          anydb.workload.name()
        )));
      }
      if anydb.phase == Phase::Run && !anydb_fp.contains(&expected_warmup) {
        return Err(Error::Input(format!(
          "plan pair missing warm-up window on {}",
          anydb.workload.name()
        )));
      }
    }
    Ok(())
  }

  /// Builds the schema-load invocation.
  fn load_invocation(&self, target: Target, workload: Workload, out_dir: &Path) -> Invocation {
    let thread_cnt = self.config.load_thread_cnt;
    let arg_li = self.arg_li(target, workload, Phase::Load, thread_cnt, out_dir);
    Invocation {
      target,
      workload,
      phase: Phase::Load,
      thread_cnt,
      arg_li,
    }
  }

  /// Builds the measured-run invocation.
  fn run_invocation(
    &self,
    target: Target,
    workload: Workload,
    thread_cnt: u32,
    out_dir: &Path,
  ) -> Invocation {
    let arg_li = self.arg_li(target, workload, Phase::Run, thread_cnt, out_dir);
    Invocation {
      target,
      workload,
      phase: Phase::Run,
      thread_cnt,
      arg_li,
    }
  }

  /// Builds the full argument list.
  fn arg_li(
    &self,
    target: Target,
    workload: Workload,
    phase: Phase,
    thread_cnt: u32,
    out_dir: &Path,
  ) -> Vec<String> {
    let config = &self.config;
    let mut arg_li = Vec::with_capacity(34);
    arg_li.push(String::from(phase.name()));
    arg_li.push(String::from(ycsb_driver(target)));
    arg_li.push(String::from("-P"));
    arg_li.push(
      config
        .workload_path(workload)
        .to_string_lossy()
        .into_owned(),
    );

    let key_li = ycsb_key_li(target);
    push_prop(&mut arg_li, key_li[0], &config.host);
    push_prop(&mut arg_li, key_li[1], &config.port(target).to_string());
    push_prop(&mut arg_li, key_li[2], config.user(target));
    push_prop(&mut arg_li, key_li[3], config.password(target));
    push_prop(&mut arg_li, key_li[4], config.db(target));
    for &(key, value) in ycsb_extra_li(target) {
      push_prop(&mut arg_li, key, value);
    }

    push_prop(&mut arg_li, "recordcount", &config.record_cnt.to_string());
    push_prop(&mut arg_li, "operationcount", &config.op_cnt.to_string());
    push_prop(&mut arg_li, "fieldcount", &config.field_cnt.to_string());
    push_prop(&mut arg_li, "fieldlength", &config.field_len.to_string());
    push_prop(&mut arg_li, "table", &config.table);
    push_prop(&mut arg_li, "threadcount", &thread_cnt.to_string());
    push_prop(
      &mut arg_li,
      "requestdistribution",
      &config.request_distribution,
    );
    push_prop(&mut arg_li, "measurementtype", "histogram");
    push_prop(&mut arg_li, "outputstyle", "json");
    match phase {
      Phase::Load => push_prop(&mut arg_li, "dropdata", "true"),
      Phase::Run => {
        push_prop(&mut arg_li, "dropdata", "false");
        push_prop(&mut arg_li, "warmuptime", &config.warmup_s.to_string());
        if config.target_ops_per_s > 0 {
          push_prop(&mut arg_li, "target", &config.target_ops_per_s.to_string());
        }
      }
    }
    let output = out_dir.join(output_file_name(target, workload, phase, thread_cnt));
    push_prop(
      &mut arg_li,
      "measurement.output_file",
      &output.to_string_lossy(),
    );
    arg_li
  }
}

/// Measurement file name shared by the argument list and the runner.
fn output_file_name(target: Target, workload: Workload, phase: Phase, thread_cnt: u32) -> String {
  format!(
    "{}-{}-{}-{}t.json",
    target.name(),
    workload.name(),
    phase.name(),
    thread_cnt
  )
}

/// Appends one `-p key=value` pair.
fn push_prop(arg_li: &mut Vec<String>, key: &str, value: &str) {
  arg_li.push(String::from("-p"));
  arg_li.push(format!("{key}={value}"));
}

/// `go-ycsb` database driver of `target`.
const fn ycsb_driver(target: Target) -> &'static str {
  if target.is_pg() { "pg" } else { "mysql" }
}

/// Connection property keys in host, port, user, password, database order.
const fn ycsb_key_li(target: Target) -> [&'static str; 5] {
  if target.is_pg() {
    ["pg.host", "pg.port", "pg.user", "pg.password", "pg.db"]
  } else {
    [
      "mysql.host",
      "mysql.port",
      "mysql.user",
      "mysql.password",
      "mysql.db",
    ]
  }
}

/// Driver properties beyond the connection tuple.
const fn ycsb_extra_li(target: Target) -> &'static [(&'static str, &'static str)] {
  if target.is_pg() {
    &[("pg.sslmode", "disable")]
  } else {
    &[]
  }
}

/// Builds the `go build` argument list compiling `src_dir` into `out_bin`.
#[must_use]
pub fn build_go_ycsb_arg_li(src_dir: &Path, out_bin: &Path) -> Vec<String> {
  vec![
    String::from("build"),
    String::from("-C"),
    src_dir.to_string_lossy().into_owned(),
    String::from("-o"),
    out_bin.to_string_lossy().into_owned(),
    String::from("./cmd/go-ycsb"),
  ]
}
