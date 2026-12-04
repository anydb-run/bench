//! The two sysbench OLTP workloads compared head-to-head.

/// One sysbench OLTP workload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum SysWorkload {
  /// Read/write transaction mixing point selects, range selects and updates.
  OltpReadWrite,
  /// Single point select per event.
  OltpPointSelect,
}

impl SysWorkload {
  /// Canonical execution order.
  pub const LIST: [Self; 2] = [Self::OltpReadWrite, Self::OltpPointSelect];

  /// Bundled Lua script name, which is also the report name.
  #[inline]
  pub const fn name(self) -> &'static str {
    match self {
      Self::OltpReadWrite => "oltp_read_write",
      Self::OltpPointSelect => "oltp_point_select",
    }
  }

  /// One-line operation mix.
  #[inline]
  pub const fn mix(self) -> &'static str {
    match self {
      Self::OltpReadWrite => "point and range reads with index and non-index updates",
      Self::OltpPointSelect => "one primary-key point select per event",
    }
  }

  /// Parses the command-line spelling.
  pub fn parse(text: &str) -> Option<Self> {
    match text {
      "oltp_read_write" | "read_write" => Some(Self::OltpReadWrite),
      "oltp_point_select" | "point_select" => Some(Self::OltpPointSelect),
      _ => None,
    }
  }
}
