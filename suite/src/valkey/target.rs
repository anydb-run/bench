//! The three Valkey wire endpoints of the symmetric 8-core comparison.
//!
//! `anydbd` speaks RESP2 on 6379 over the shared TiKV 9 cluster, the official
//! `valkey-server` speaks RESP2 on 16379 as the upstream reference, and
//! `kvrocks` speaks RESP2 on 16666 as the distributed persistent competitor.
//! Every endpoint receives the same keyspace and workload, so only the server
//! changes between two runs.

/// One server participating in the head-to-head comparison.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ValkeyTarget {
  /// AnyDB RESP2 endpoint.
  AnyDb,
  /// Official `valkey-server`.
  Valkey,
  /// Apache Kvrocks.
  Kvrocks,
}

impl ValkeyTarget {
  /// Comparison order; the AnyDB baseline runs first in every group.
  pub const LIST: [Self; 3] = [Self::AnyDb, Self::Valkey, Self::Kvrocks];

  /// Stable report name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::AnyDb => "anydbd",
      Self::Valkey => "valkey-server",
      Self::Kvrocks => "kvrocks",
    }
  }

  /// Default RESP port.
  #[inline]
  pub const fn port(self) -> u16 {
    match self {
      Self::AnyDb => 6379,
      Self::Valkey => 16379,
      Self::Kvrocks => 16666,
    }
  }

  /// Whether this endpoint is the AnyDB daemon.
  #[inline]
  pub const fn is_anydb(self) -> bool {
    matches!(self, Self::AnyDb)
  }

  /// Parses the command-line spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "anydbd" | "anydb" => Some(Self::AnyDb),
      "valkey" | "valkey-server" => Some(Self::Valkey),
      "kvrocks" => Some(Self::Kvrocks),
      _ => None,
    }
  }
}
