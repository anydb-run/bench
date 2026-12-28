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
  /// KV storage failure.
  #[error("kv: {0}")]
  Kv(#[from] anydb_spi_kv::KvErr),
  /// CDC pipeline failure.
  #[error("cdc: {0}")]
  Cdc(#[from] anydb_cdc::Error),
  /// Transactional store failure.
  #[error("store: {0}")]
  Store(#[from] anydb_store::Error),
  /// Vectorized executor failure.
  #[error("exec: {0}")]
  Exec(#[from] anydb_exec::Error),
  /// DDL / safe-point queue failure.
  #[error("ddl: {0}")]
  Ddl(#[from] anydb_ddl::Error),
  /// Embedded engine failure.
  #[error("embed: {0}")]
  Embed(#[from] anydb_pg_engine::Error),
  /// Runtime failure.
  #[error("runtime: {0}")]
  Runtime(#[from] anydb_runtime::Error),
  /// Catalog failure.
  #[error("catalog: {0}")]
  Catalog(#[from] anydb_catalog::Error),
  /// Core primitive failure.
  #[error("base: {0}")]
  Base(#[from] anydb_base::Error),
  /// Cache failure.
  #[error("cache: {0}")]
  Cache(#[from] wsieve::Error),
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
