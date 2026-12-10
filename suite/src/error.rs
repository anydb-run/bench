//! Error type shared by every benchmark dimension.

use core::result::Result as CoreResult;
use std::io;

use thiserror::Error;

/// Benchmark failure.
#[derive(Debug, Error)]
pub enum Error {
  /// Histogram construction or recording failure.
  #[error("histogram: {0}")]
  Hist(String),
  /// Mock TiKV failure.
  #[error("kv: {0}")]
  Kv(#[from] anydb_kv::KvError),
  /// Embedded engine failure on the live endpoint path.
  #[error("embed: {0}")]
  Embed(#[from] anydb::Error),
  /// Catalog failure.
  #[error("catalog: {0}")]
  Catalog(#[from] anydb_catalog::Error),
  /// Core primitive failure.
  #[error("base: {0}")]
  Base(#[from] anydb_base::Error),
  /// Tenant control-plane failure.
  #[error("tenant: {0}")]
  Tenant(#[from] anydb_tenant::Error),
  /// hio driver failure.
  #[error("io: {0}")]
  Io(#[from] hio::IoError),
  /// JSON serialization failure.
  #[error("json: {0}")]
  Json(String),
  /// Invalid benchmark input.
  #[error("input: {0}")]
  Input(String),
  /// Idle dehydration pool failure.
  #[error("idle: {0}")]
  Idle(String),
  /// Wire-protocol failure of the analytical client.
  #[error("wire: {0}")]
  Wire(String),
  /// Network failure of the analytical client.
  #[error("net: {0}")]
  Net(#[from] io::Error),
}

impl From<sonic_rs::Error> for Error {
  #[inline]
  fn from(err: sonic_rs::Error) -> Self {
    Self::Json(err.to_string())
  }
}

/// Benchmark result alias.
pub type Result<T> = CoreResult<T, Error>;
