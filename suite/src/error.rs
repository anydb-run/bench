//! Error type shared by every benchmark dimension.

use core::result::Result as CoreResult;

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
  /// hio driver failure.
  #[error("io: {0}")]
  Io(#[from] hio::IoError),
  /// JSON serialization failure.
  #[error("json: {0}")]
  Json(String),
  /// Invalid benchmark input.
  #[error("input: {0}")]
  Input(String),
}

impl From<sonic_rs::Error> for Error {
  #[inline]
  fn from(err: sonic_rs::Error) -> Self {
    Self::Json(err.to_string())
  }
}

/// Benchmark result alias.
pub type Result<T> = CoreResult<T, Error>;
