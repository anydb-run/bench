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
  /// Column descriptors in wire order.
  pub column_li: Vec<ColumnDesc>,
  /// Rows in wire order; `None` is SQL NULL.
  pub row_li: Vec<Vec<Option<Vec<u8>>>>,
  /// Command completion tag.
  pub tag: String,
}

/// One result-set column descriptor carried by the wire protocol.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDesc {
  /// Column name as reported by the server.
  pub name: String,
  /// Wire type code: PostgreSQL OID or MySQL protocol type byte.
  pub type_code: u32,
  /// Engine-specific human-readable type label.
  pub type_name: String,
}

/// Human-readable PostgreSQL type label for `oid`.
#[must_use]
pub fn pg_type_name(oid: u32) -> String {
  let name = match oid {
    16 => "bool",
    17 => "bytea",
    20 => "int8",
    21 => "int2",
    23 => "int4",
    25 => "text",
    700 => "float4",
    701 => "float8",
    1042 => "bpchar",
    1043 => "varchar",
    1082 => "date",
    1114 => "timestamp",
    1184 => "timestamptz",
    1700 => "numeric",
    _ => return format!("oid_{oid}"),
  };
  String::from(name)
}

/// Human-readable MySQL type label for protocol type byte `code`.
#[must_use]
pub fn my_type_name(code: u8) -> String {
  let name = match code {
    0x00 => "decimal",
    0x01 => "tinyint",
    0x02 => "smallint",
    0x03 => "int",
    0x04 => "float",
    0x05 => "double",
    0x07 => "timestamp",
    0x08 => "bigint",
    0x09 => "mediumint",
    0x0a => "date",
    0x0b => "time",
    0x0c => "datetime",
    0x0d => "year",
    0x0f => "varchar",
    0x10 => "bit",
    0xf5 => "json",
    0xf6 => "newdecimal",
    0xf7 => "enum",
    0xf8 => "set",
    0xf9 => "tinyblob",
    0xfa => "mediumblob",
    0xfb => "longblob",
    0xfc => "blob",
    0xfd => "var_string",
    0xfe => "string",
    0xff => "geometry",
    _ => return format!("my_{code}"),
  };
  String::from(name)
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
