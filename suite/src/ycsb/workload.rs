//! The four YCSB core workloads compared head-to-head.

/// One YCSB core workload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Workload {
  /// Update heavy: 50% read, 50% update.
  A,
  /// Read mostly: 95% read, 5% update.
  B,
  /// Read only.
  C,
  /// Read-modify-write: 50% read, 50% read-modify-write.
  F,
}

impl Workload {
  /// Canonical execution order.
  pub const LIST: [Self; 4] = [Self::A, Self::B, Self::C, Self::F];

  /// Single-letter report name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::A => "A",
      Self::B => "B",
      Self::C => "C",
      Self::F => "F",
    }
  }

  /// Upstream property file under the `go-ycsb` workloads directory.
  #[inline]
  pub const fn file(self) -> &'static str {
    match self {
      Self::A => "workloada",
      Self::B => "workloadb",
      Self::C => "workloadc",
      Self::F => "workloadf",
    }
  }

  /// One-line operation mix.
  #[inline]
  pub const fn mix(self) -> &'static str {
    match self {
      Self::A => "50% read / 50% update",
      Self::B => "95% read / 5% update",
      Self::C => "100% read",
      Self::F => "50% read / 50% read-modify-write",
    }
  }

  /// Parses the single-letter spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "A" | "a" => Some(Self::A),
      "B" | "b" => Some(Self::B),
      "C" | "c" => Some(Self::C),
      "F" | "f" => Some(Self::F),
      _ => None,
    }
  }
}
