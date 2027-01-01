//! Strict transcript validation for `go-tpc tpcc check`.
//!
//! Upstream `go-tpc` prints a consistency failure but still exits zero: the
//! check worker reports the error and `executeWorkload` only logs it. The
//! harness therefore treats the transcript as the source of truth. A passing
//! run visits every warehouse under all eleven post-run TPC-C conditions
//! (`3.3.2.1`..`3.3.2.10` and `3.3.2.12`, omitting `3.3.2.11` which only holds
//! immediately after `prepare` before `delivery` runs) and prints `Finished`;
//! any `failed` or `panic` line fails the check.

/// Post-run conditions executed per warehouse by `go-tpc tpcc check` without
/// `--check-all` (`3.3.2.1`..`3.3.2.10` and `3.3.2.12`).
pub const CHECK_ALL_CONDITION_CNT: usize = 11;

/// Transcript prefix of one warehouse check.
pub const CHECK_BEGIN_PREFIX: &str = "begin to check warehouse";

/// Substrings that mark a failed check, load or run.
pub const FAILURE_MARKER_LI: [&str; 2] = ["failed", "panic"];

/// One `tpcc check` transcript.
#[derive(Debug, Clone)]
pub struct TpccCheck {
  /// Warehouse count requested on the command line.
  pub warehouse_cnt: u32,
  /// `begin to check warehouse` lines observed.
  pub begin_cnt: usize,
  /// Whether the process printed `Finished`.
  pub finished: bool,
  /// Lines carrying a failure marker.
  pub failure_li: Vec<String>,
}

impl TpccCheck {
  /// Parses a combined stdout and stderr transcript.
  #[must_use]
  pub fn parse(stdout: &str, stderr: &str, warehouse_cnt: u32) -> Self {
    let mut text = String::from(stdout);
    text.push('\n');
    text.push_str(stderr);
    let begin_cnt = check_begin_cnt(&text);
    let finished = text.lines().any(|line| line.trim() == "Finished");
    Self {
      warehouse_cnt,
      begin_cnt,
      finished,
      failure_li: failure_line_li(&text),
    }
  }

  /// Number of warehouse-condition pairs the strict check must observe.
  #[must_use]
  pub fn expected_begin_cnt(&self) -> usize {
    self.warehouse_cnt as usize * CHECK_ALL_CONDITION_CNT
  }

  /// Whether every warehouse passed every selected condition.
  #[must_use]
  pub fn passed(&self) -> bool {
    self.finished && self.failure_li.is_empty() && self.begin_cnt == self.expected_begin_cnt()
  }

  /// One-line evidence for the report.
  #[must_use]
  pub fn detail(&self) -> String {
    format!(
      "{} warehouses: {}/{} condition checks, finished={}, failures={}",
      self.warehouse_cnt,
      self.begin_cnt,
      self.expected_begin_cnt(),
      self.finished,
      self.failure_li.len()
    )
  }
}

/// Counts `begin to check warehouse` lines.
fn check_begin_cnt(text: &str) -> usize {
  text
    .lines()
    .filter(|line| line.trim_start().starts_with(CHECK_BEGIN_PREFIX))
    .count()
}

/// Collects lines carrying a failure marker.
///
/// The comparison is case-insensitive so both `failed` and upstream's
/// occasional `Failed` spelling are caught.
pub fn failure_line_li(text: &str) -> Vec<String> {
  text
    .lines()
    .filter(|line| {
      let lower = line.to_ascii_lowercase();
      FAILURE_MARKER_LI
        .iter()
        .any(|marker| lower.contains(marker))
    })
    .map(str::to_owned)
    .collect()
}
