//! The live endpoints of every head-to-head comparison.
//!
//! `anydbd` speaks the PostgreSQL wire protocol on 5432 and `tidb-server`
//! speaks the MySQL protocol on 14000. The MariaDB endpoint reuses the same
//! `anydbd` process on 3306 and therefore compares against TiDB over one MySQL
//! wire protocol. Every endpoint runs identical workload settings under equal host limits, so a
//! comparison only swaps the driver and its connection keys while every
//! workload parameter stays equal.

/// One server participating in the head-to-head run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Target {
  /// AnyDB PostgreSQL endpoint.
  AnyDb,
  /// AnyDB MariaDB endpoint.
  AnyDbMariaDb,
  /// TiDB MySQL endpoint.
  TiDb,
}

impl Target {
  /// Default comparison order; the AnyDB PostgreSQL baseline runs first.
  pub const LIST: [Self; 2] = [Self::AnyDb, Self::TiDb];

  /// MariaDB comparison order; the AnyDB MariaDB baseline runs first.
  pub const MARIA_LIST: [Self; 2] = [Self::AnyDbMariaDb, Self::TiDb];

  /// Stable report name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::AnyDb => "anydbd",
      Self::AnyDbMariaDb => "anydbd-mariadb",
      Self::TiDb => "tidb-server",
    }
  }

  /// Default wire port.
  #[inline]
  pub const fn port(self) -> u16 {
    match self {
      Self::AnyDb => 5432,
      Self::AnyDbMariaDb => 3306,
      Self::TiDb => 14000,
    }
  }

  /// Whether this endpoint speaks the PostgreSQL wire protocol.
  #[inline]
  pub const fn is_pg(self) -> bool {
    matches!(self, Self::AnyDb)
  }

  /// Whether this endpoint is one of the AnyDB protocol listeners.
  #[inline]
  pub const fn is_anydb(self) -> bool {
    matches!(self, Self::AnyDb | Self::AnyDbMariaDb)
  }

  /// Parses the command-line spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "anydbd" | "anydb" => Some(Self::AnyDb),
      "anydbd-mariadb" | "mariadb" => Some(Self::AnyDbMariaDb),
      "tidb" | "tidb-server" => Some(Self::TiDb),
      _ => None,
    }
  }
}
