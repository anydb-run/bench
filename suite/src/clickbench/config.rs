//! Sizing and connection settings of the `ClickBench` comparator.

use std::path::PathBuf;

use crate::{
  clickbench::{client::ClientCfg, query::QUERY_CNT},
  error::{Error, Result},
  target::Target,
  tpcc::config::{
    DEFAULT_ANYDB_DB, DEFAULT_ANYDB_PASSWORD, DEFAULT_ANYDB_USER, DEFAULT_HOST, DEFAULT_TIDB_DB,
    DEFAULT_TIDB_USER,
  },
};

/// Smoke row count, small enough for a fast regression run.
pub const SMOKE_ROW_CNT: u64 = 2_000;
/// Smoke insert batch size.
pub const SMOKE_CHUNK_ROW_CNT: u64 = 200;
/// Smoke warm repetitions per query.
pub const SMOKE_WARM_CNT: u32 = 1;
/// Full row count, large enough for the grouped queries to cross their
/// `HAVING COUNT(*) > 100000` thresholds.
pub const FULL_ROW_CNT: u64 = 600_000;
/// Full insert batch size.
pub const FULL_CHUNK_ROW_CNT: u64 = 1_000;
/// Full warm repetitions per query.
pub const FULL_WARM_CNT: u32 = 3;
/// Default query timeout in seconds.
pub const DEFAULT_TIMEOUT_S: u64 = 600;

/// Every parameter shared by both targets.
#[derive(Debug, Clone)]
pub struct ClickBenchConfig {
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
  /// Seed rows per target.
  pub row_cnt: u64,
  /// Rows per multi-row `INSERT`.
  pub chunk_row_cnt: u64,
  /// Warm repetitions per query.
  pub warm_cnt: u32,
  /// Query timeout in seconds.
  pub timeout_s: u64,
  /// Whether the seeded table is dropped after the run.
  pub cleanup: bool,
  /// Whether an existing seeded `hits` table is reused without reseeding or dropping.
  pub reuse_data: bool,
  /// Optional prior paired JSON report supplying offline TiDB timings and checksums.
  pub tidb_baseline: Option<PathBuf>,
  /// Optional subset of `ClickBench` query indices (`1..=43`); empty means all 43.
  pub query_li: Vec<u8>,
}

impl ClickBenchConfig {
  /// Fast sizing used by `--smoke` and the regression tests.
  #[must_use]
  pub fn smoke() -> Self {
    Self {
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
      row_cnt: SMOKE_ROW_CNT,
      chunk_row_cnt: SMOKE_CHUNK_ROW_CNT,
      warm_cnt: SMOKE_WARM_CNT,
      timeout_s: DEFAULT_TIMEOUT_S,
      cleanup: true,
      reuse_data: false,
      tidb_baseline: None,
      query_li: Vec::new(),
    }
  }

  /// Selected `ClickBench` query indices in execution order.
  #[must_use]
  pub fn selected_query_li(&self) -> Vec<u8> {
    if self.query_li.is_empty() {
      (1..=QUERY_CNT as u8).collect()
    } else {
      self.query_li.clone()
    }
  }

  /// Reproducible comparison sizing used by a full run.
  #[must_use]
  pub fn full() -> Self {
    Self {
      row_cnt: FULL_ROW_CNT,
      chunk_row_cnt: FULL_CHUNK_ROW_CNT,
      warm_cnt: FULL_WARM_CNT,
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

  /// Client settings of `target`.
  #[must_use]
  pub fn client_cfg(&self, target: Target) -> ClientCfg {
    ClientCfg {
      target,
      host: self.host.clone(),
      port: self.port(target),
      db: self.db(target).to_owned(),
      user: self.user(target).to_owned(),
      password: self.password(target).to_owned(),
      timeout_s: self.timeout_s,
    }
  }

  /// Rejects settings that would make the comparison meaningless.
  ///
  /// # Errors
  ///
  /// Returns an input error for an empty identifier, a zero size or a batch
  /// larger than the dataset.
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
    if self.row_cnt == 0 || self.chunk_row_cnt == 0 {
      return Err(Error::Input(String::from(
        "row_cnt and chunk_row_cnt must be positive",
      )));
    }
    if self.warm_cnt == 0 {
      return Err(Error::Input(String::from("warm_cnt must be positive")));
    }
    if self.timeout_s == 0 {
      return Err(Error::Input(String::from("timeout_s must be positive")));
    }
    if self.chunk_row_cnt > self.row_cnt {
      return Err(Error::Input(format!(
        "chunk_row_cnt {} exceeds row_cnt {}",
        self.chunk_row_cnt, self.row_cnt
      )));
    }
    let max = QUERY_CNT as u8;
    for &idx in &self.query_li {
      if !(1..=max).contains(&idx) {
        return Err(Error::Input(format!(
          "ClickBench query Q{idx} is outside 1..={max}"
        )));
      }
    }
    Ok(())
  }
}

impl Default for ClickBenchConfig {
  fn default() -> Self {
    Self::full()
  }
}
