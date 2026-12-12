//! Parser for the aggregate statistics block printed by `sysbench`.
//!
//! `sysbench oltp_read_write ... run` writes a general block with the event
//! count, a SQL block with transaction and query rates, a latency block with
//! the configured percentile, and, with `--histogram=on`, a per-bucket latency
//! histogram. [`SysStat`] keeps the transaction and query rates, the error and
//! reconnect counters, and the p50/p95/p99 latencies.

use crate::error::{Error, Result};

/// Header of the latency histogram block.
pub const HISTOGRAM_HEADER: &str = "Latency histogram";

/// Prefixes emitted by `sysbench` for genuine failures.
const FAILURE_PREFIX_LI: [&str; 3] = ["FATAL:", "ALERT:", "ERROR:"];

/// Label of the ignored-error counter in the SQL statistics block.
const IGNORED_ERROR_LABEL: &str = "ignored errors:";

/// Collects transcript lines that report a genuine `sysbench` failure.
///
/// A healthy `prepare` or `warm_up` summary always prints
/// `ignored errors: 0 (0.00 per sec.)`, so that counter only fails a run when
/// it is positive. Driver failures carry a `FATAL:` or `ALERT:` prefix and
/// internal errors an `ERROR:` prefix, while the lowercase statistics label
/// stays harmless.
#[must_use]
pub fn failure_line_li(text: &str) -> Vec<String> {
  text
    .lines()
    .filter(|line| {
      let line = line.trim();
      FAILURE_PREFIX_LI
        .iter()
        .any(|prefix| line.starts_with(prefix))
        || ignored_error_cnt(line).is_some_and(|cnt| cnt > 0)
    })
    .map(str::to_owned)
    .collect()
}

/// Parses the ignored-error count of one statistics line.
fn ignored_error_cnt(line: &str) -> Option<u64> {
  line
    .strip_prefix(IGNORED_ERROR_LABEL)?
    .split_whitespace()
    .next()?
    .parse()
    .ok()
}

/// Aggregate statistics of one sysbench run.
#[derive(Debug, Clone, PartialEq)]
pub struct SysStat {
  /// Measured wall time in seconds.
  pub total_time_s: f64,
  /// Completed events.
  pub event_cnt: u64,
  /// Transactions per second.
  pub txn_per_s: f64,
  /// Executed queries.
  pub query_cnt: u64,
  /// Queries per second.
  pub query_per_s: f64,
  /// Ignored errors.
  pub ignored_error_cnt: u64,
  /// Reconnects.
  pub reconnect_cnt: u64,
  /// Minimum latency in milliseconds.
  pub min_ms: f64,
  /// Mean latency in milliseconds.
  pub avg_ms: f64,
  /// Maximum latency in milliseconds.
  pub max_ms: f64,
  /// Requested percentile latency in milliseconds.
  pub p99_ms: f64,
  /// Median latency estimated from the latency histogram.
  pub p50_ms: Option<f64>,
  /// 95th percentile latency estimated from the latency histogram.
  pub p95_ms: Option<f64>,
}

impl SysStat {
  /// Parses the aggregate statistics of one transcript.
  ///
  /// # Errors
  ///
  /// Returns an input error when a required block or field is missing.
  pub fn parse(text: &str) -> Result<Self> {
    let total_time_s = parse_suffix_f64(text, "total time:", "s")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks total time")))?;
    let event_cnt = parse_u64_after(text, "total number of events:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks total events")))?;
    let (_, txn_per_s) = parse_rate_line(text, "transactions:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks transactions")))?;
    let (query_cnt, query_per_s) = parse_rate_line(text, "queries:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks queries")))?;
    let ignored_error_cnt = parse_u64_after(text, "ignored errors:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks ignored errors")))?;
    let reconnect_cnt = parse_u64_after(text, "reconnects:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks reconnects")))?;
    let min_ms = parse_f64_after(text, "min:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks minimum latency")))?;
    let avg_ms = parse_f64_after(text, "avg:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks average latency")))?;
    let max_ms = parse_f64_after(text, "max:")
      .ok_or_else(|| Error::Input(String::from("sysbench lacks maximum latency")))?;
    let histogram = Histogram::parse(text);
    let p50_ms = histogram.as_ref().and_then(|hist| hist.percentile(50));
    let p95_ms = histogram.as_ref().and_then(|hist| hist.percentile(95));
    let p99_ms = parse_percentile(text)
      .or_else(|| histogram.as_ref().and_then(|hist| hist.percentile(99)))
      .ok_or_else(|| Error::Input(String::from("sysbench lacks percentile latency")))?;
    Ok(Self {
      total_time_s,
      event_cnt,
      txn_per_s,
      query_cnt,
      query_per_s,
      ignored_error_cnt,
      reconnect_cnt,
      min_ms,
      avg_ms,
      max_ms,
      p99_ms,
      p50_ms,
      p95_ms,
    })
  }
}

/// Parses a `label value<suffix>` line.
fn parse_suffix_f64(text: &str, label: &str, suffix: &str) -> Option<f64> {
  text.lines().find_map(|line| {
    let rest = line.trim().strip_prefix(label)?.trim();
    rest.strip_suffix(suffix)?.trim().parse().ok()
  })
}

/// Parses an unsigned value after `label`.
fn parse_u64_after(text: &str, label: &str) -> Option<u64> {
  text.lines().find_map(|line| {
    line
      .trim()
      .strip_prefix(label)?
      .split_whitespace()
      .next()?
      .parse()
      .ok()
  })
}

/// Parses a floating-point value after `label`.
fn parse_f64_after(text: &str, label: &str) -> Option<f64> {
  text.lines().find_map(|line| {
    line
      .trim()
      .strip_prefix(label)?
      .split_whitespace()
      .next()?
      .parse()
      .ok()
  })
}

/// Parses a `label count (rate per sec.)` line and returns count and rate.
fn parse_rate_line(text: &str, label: &str) -> Option<(u64, f64)> {
  text.lines().find_map(|line| {
    let rest = line.trim().strip_prefix(label)?.trim();
    let mut token_iter = rest.split_whitespace();
    let count = token_iter.next()?.parse().ok()?;
    let rate = token_iter.next()?.trim_start_matches('(').parse().ok()?;
    Some((count, rate))
  })
}

/// Parses the requested percentile latency after its `99th percentile:` label.
fn parse_percentile(text: &str) -> Option<f64> {
  text.lines().find_map(|line| {
    let (_, value) = line.trim().rsplit_once("percentile:")?;
    value.trim().parse().ok()
  })
}

/// Parsed per-bucket latency histogram.
///
/// `sysbench` prints one non-cumulative count per bucket, so the total is the
/// sum of every bucket count rather than the last bucket alone. One parse
/// serves every requested percentile.
struct Histogram {
  /// Bucket upper bound in milliseconds and its count.
  sample_li: Vec<(f64, u64)>,
  /// Sum of every bucket count.
  total: u64,
}

impl Histogram {
  /// Parses the histogram block of one transcript.
  fn parse(text: &str) -> Option<Self> {
    let mut in_histogram = false;
    let mut row_seen = false;
    let mut sample_li: Vec<(f64, u64)> = Vec::new();
    for line in text.lines() {
      let trimmed = line.trim();
      if trimmed.starts_with(HISTOGRAM_HEADER) {
        in_histogram = true;
        continue;
      }
      if !in_histogram {
        continue;
      }
      if trimmed.is_empty() {
        if row_seen {
          break;
        }
        continue;
      }
      if trimmed.starts_with("value") {
        continue;
      }
      let mut token_iter = trimmed.split_whitespace();
      let (Some(value), Some(_), Some(count)) =
        (token_iter.next(), token_iter.next(), token_iter.next())
      else {
        continue;
      };
      let (Ok(value), Ok(count)) = (value.parse::<f64>(), count.parse::<u64>()) else {
        continue;
      };
      row_seen = true;
      sample_li.push((value, count));
    }
    let total = sample_li
      .iter()
      .fold(0_u64, |sum, (_, count)| sum.saturating_add(*count));
    (total > 0).then_some(Self { sample_li, total })
  }

  /// Bucket value whose cumulative prefix reaches `percent`.
  ///
  /// The median target `ceil(total / 2)` matches `sysbench`'s own
  /// `floor(total * 50 / 100 + 0.5)`.
  fn percentile(&self, percent: u32) -> Option<f64> {
    let target = self.total.saturating_mul(u64::from(percent)).div_ceil(100);
    let mut cumulative = 0_u64;
    self.sample_li.iter().find_map(|(value, count)| {
      cumulative = cumulative.saturating_add(*count);
      (cumulative >= target).then_some(*value)
    })
  }
}
