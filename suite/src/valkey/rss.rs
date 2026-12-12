//! Resident-memory accounting of the parked Valkey connections.
//!
//! `bill.md` budgets 112 bytes of user-space state per idle connection. The
//! measurement opens two connection batches instead of one: the first batch
//! absorbs fixed allocator and slab growth, and the marginal slope of the
//! second batch is the per-connection figure compared with the budget.

use core::mem::size_of;
use std::fs;

use anydb_valkey_server::{ValkeyIdle, ValkeySession};

use crate::error::{Error, Result};

/// User-space budget of one dehydrated idle connection, from `bill.md`.
pub const IDLE_SLOT_BUDGET_BYTE: u64 = 112;
/// Bytes per kibibyte reported by `/proc/<pid>/status`.
const BYTE_PER_KIB: u64 = 1024;
/// Status member carrying the resident set size.
const VM_RSS_KEY: &str = "VmRSS:";

/// Compile-time size of one parked idle slot.
pub const IDLE_SLOT_BYTE: u64 = size_of::<ValkeyIdle>() as u64;
/// Compile-time size of one active session; an idle slot must never hold it.
pub const ACTIVE_SESSION_BYTE: u64 = size_of::<ValkeySession>() as u64;

/// One two-batch idle-memory measurement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IdleRssOutcome {
  /// Connections opened before the first sample.
  pub warmup_conn_cnt: u32,
  /// Connections opened between the two samples.
  pub measure_conn_cnt: u32,
  /// Resident set before the first connection.
  pub rss_before_byte: u64,
  /// Resident set after the warm-up batch.
  pub rss_warm_byte: u64,
  /// Resident set after the measured batch.
  pub rss_full_byte: u64,
}

impl IdleRssOutcome {
  /// Marginal resident bytes of one connection in the measured batch.
  ///
  /// The slope excludes the fixed growth of the warm-up batch. A shrinking
  /// process reports zero instead of a wrapped unsigned delta.
  #[must_use]
  pub fn marginal_byte(&self) -> f64 {
    let delta = self.rss_full_byte.saturating_sub(self.rss_warm_byte);
    if self.measure_conn_cnt == 0 {
      return 0.0;
    }
    delta as f64 / f64::from(self.measure_conn_cnt)
  }

  /// Bytes per parked connection over both batches.
  #[must_use]
  pub fn mean_byte(&self) -> f64 {
    let conn_cnt = self.warmup_conn_cnt.saturating_add(self.measure_conn_cnt);
    if conn_cnt == 0 {
      return 0.0;
    }
    self.rss_full_byte.saturating_sub(self.rss_before_byte) as f64 / f64::from(conn_cnt)
  }

  /// Whether the marginal slope stays inside the `bill.md` budget.
  #[must_use]
  pub fn within_budget(&self) -> bool {
    self.marginal_byte() <= IDLE_SLOT_BUDGET_BYTE as f64
  }
}

/// Reads `VmRSS` of one process in bytes.
///
/// # Errors
///
/// Returns an input error when the status file cannot be read or carries no
/// `VmRSS` member.
pub fn read_vm_rss_byte(pid: u32) -> Result<u64> {
  let path = format!("/proc/{pid}/status");
  let text =
    fs::read_to_string(&path).map_err(|err| Error::Input(format!("read {path}: {err}")))?;
  parse_vm_rss_byte(&text).ok_or_else(|| Error::Input(format!("{path} has no {VM_RSS_KEY} member")))
}

/// Parses one `/proc/<pid>/status` document.
#[must_use]
pub fn parse_vm_rss_byte(text: &str) -> Option<u64> {
  text.lines().find_map(|line| {
    let rest = line.strip_prefix(VM_RSS_KEY)?;
    let kib: u64 = rest.trim().strip_suffix("kB")?.trim().parse().ok()?;
    Some(kib.saturating_mul(BYTE_PER_KIB))
  })
}
