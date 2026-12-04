//! The two live endpoints of the comparison.

/// One server participating in the head-to-head run.
///
/// `anydbd` exposes the PostgreSQL wire protocol while `tidb-server` exposes
/// the MySQL protocol; both sit on the same TiKV 9 / PD cluster, so the driver
/// and its connection keys differ while every workload parameter stays equal.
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

  /// `go-ycsb` database driver.
  #[inline]
  pub const fn driver(self) -> &'static str {
    match self {
      Self::AnyDb => "pg",
      Self::TiDb => "mysql",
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

  /// Connection property keys in host, port, user, password, database order.
  #[inline]
  pub const fn key_li(self) -> [&'static str; 5] {
    match self {
      Self::AnyDb => ["pg.host", "pg.port", "pg.user", "pg.password", "pg.db"],
      Self::TiDb => [
        "mysql.host",
        "mysql.port",
        "mysql.user",
        "mysql.password",
        "mysql.db",
      ],
    }
  }

  /// Driver properties beyond the connection tuple.
  #[inline]
  pub const fn extra_li(self) -> &'static [(&'static str, &'static str)] {
    match self {
      Self::AnyDb => &[("pg.sslmode", "disable")],
      Self::TiDb => &[],
    }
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
