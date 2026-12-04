//! Static-dispatch SQL clients for the two comparison protocols.

pub mod my;
pub mod pg;
pub mod proto;

pub use my::MyClient;
pub use pg::PgClient;

use crate::{error::Result, target::Target};

/// Connection settings of one live endpoint.
#[derive(Debug, Clone)]
pub struct ClientCfg {
  /// Compared endpoint.
  pub target: Target,
  /// Host name or numeric address.
  pub host: String,
  /// Wire port.
  pub port: u16,
  /// Database name.
  pub db: String,
  /// Login user.
  pub user: String,
  /// Login password.
  pub password: String,
  /// Connect, read and write timeout in seconds.
  pub timeout_s: u64,
}

/// One collected result set.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct QueryOut {
  /// Rows in wire order; `None` is SQL NULL.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Command completion tag.
  pub tag: String,
}

/// One authenticated connection, dispatched without a virtual table.
#[derive(Debug)]
pub enum Client {
  /// PostgreSQL v3 endpoint.
  Pg(PgClient),
  /// MySQL text-protocol endpoint.
  My(MyClient),
}

impl Client {
  /// Connects to the endpoint described by `cfg`.
  ///
  /// # Errors
  ///
  /// Returns a network, protocol or authentication failure.
  pub fn connect(cfg: &ClientCfg) -> Result<Self> {
    if cfg.target.is_pg() {
      PgClient::connect(cfg).map(Self::Pg)
    } else {
      MyClient::connect(cfg).map(Self::My)
    }
  }

  /// Runs one statement and collects every row.
  ///
  /// # Errors
  ///
  /// Returns a network or server error.
  pub fn query(&mut self, sql: &str) -> Result<QueryOut> {
    match self {
      Self::Pg(client) => client.query(sql),
      Self::My(client) => client.query(sql),
    }
  }

  /// Runs one statement and discards its rows.
  ///
  /// # Errors
  ///
  /// Returns a network or server error.
  pub fn execute(&mut self, sql: &str) -> Result<QueryOut> {
    match self {
      Self::Pg(client) => client.execute(sql),
      Self::My(client) => client.execute(sql),
    }
  }

  /// Closes the connection.
  pub fn close(&mut self) {
    match self {
      Self::Pg(client) => client.close(),
      Self::My(client) => client.close(),
    }
  }
}
