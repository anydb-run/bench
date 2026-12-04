//! The two live endpoints of every head-to-head comparison.
//!
//! `anydbd` speaks the PostgreSQL wire protocol on 5432 and `tidb-server`
//! speaks the MySQL protocol on 14000. Both sit on the same TiKV / PD cluster,
//! so a comparison only swaps the driver and its connection keys while every
//! workload parameter stays equal.

/// One server participating in the head-to-head run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Target {
  /// AnyDB PostgreSQL endpoint.
  AnyDb,
  /// TiDB MySQL endpoint.
  TiDb,
}

impl Target {
  /// Comparison order; the AnyDB baseline runs first in every pair.
  pub const LIST: [Self; 2] = [Self::AnyDb, Self::TiDb];

  /// Stable report name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::AnyDb => "anydbd",
      Self::TiDb => "tidb-server",
    }
  }

  /// Default wire port.
  #[inline]
  pub const fn port(self) -> u16 {
    match self {
      Self::AnyDb => 5432,
      Self::TiDb => 14000,
    }
  }

  /// Whether this endpoint speaks the PostgreSQL wire protocol.
  #[inline]
  pub const fn is_pg(self) -> bool {
    matches!(self, Self::AnyDb)
  }

  /// Parses the command-line spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "anydbd" | "anydb" => Some(Self::AnyDb),
      "tidb" | "tidb-server" => Some(Self::TiDb),
      _ => None,
    }
  }
}
