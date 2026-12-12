//! Measurement parsing of the Valkey comparison run.
//!
//! `memtier_benchmark --json-out-file` writes one `ALL STATS` object whose
//! `Totals` member carries the aggregate throughput and the latency
//! percentiles requested with `--print-percentiles`. Latencies are already
//! milliseconds in that document; the parser accepts both numeric and quoted
//! fields because the upstream writer quotes strings but not numbers. The
//! folded `perf report` documents of the baseline evidence are parsed here as
//! well.

use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::{
  error::{Error, Result},
  valkey::plan::PERF_SAMPLE_MIN_CNT,
};

/// Fixed aggregate member of the `ALL STATS` object.
pub const MEMTIER_TOTAL: &str = "Totals";
/// Top-level member holding every statistics group.
pub const MEMTIER_ALL_STAT: &str = "ALL STATS";
/// Per-command members inspected by the parser.
const METHOD_KEY_LI: [&str; 5] = ["Sets", "Gets", "HSET", "HGET", "ZADD"];
/// Error counters summed by [`MemtierStat::error_cnt`].
const ERROR_KEY_LI: [&str; 2] = ["Errors", "Connection Errors"];

/// Aggregate measurement of one memtier run.
#[derive(Debug, Clone, PartialEq)]
pub struct MemtierStat {
  /// Completed operations.
  pub count: u64,
  /// Observed operations per second.
  pub ops_sec: f64,
  /// Mean latency in milliseconds.
  pub avg_ms: f64,
  /// Median latency in milliseconds.
  pub p50_ms: f64,
  /// 95th percentile latency in milliseconds.
  pub p95_ms: f64,
  /// 99th percentile latency in milliseconds.
  pub p99_ms: f64,
  /// Failed requests reported by the run.
  pub error_cnt: u64,
}

/// One named command member of a memtier run.
#[derive(Debug, Clone, PartialEq)]
pub struct NamedStat {
  /// Member name such as `Sets` or `Gets`.
  pub name: String,
  /// Parsed aggregate.
  pub stat: MemtierStat,
}

/// Complete measurement block of one memtier run.
#[derive(Debug, Clone)]
pub struct MemtierMeasurement {
  /// Aggregate `Totals` member.
  pub total: MemtierStat,
  /// Present per-command members in report order.
  pub named_li: Vec<NamedStat>,
}

impl MemtierMeasurement {
  /// Parses one `--json-out-file` document.
  ///
  /// # Errors
  ///
  /// Returns an input error for an empty or malformed document, a missing
  /// statistics group, or a missing aggregate percentile.
  pub fn parse(text: &str) -> Result<Self> {
    let text = text.trim();
    if text.is_empty() {
      return Err(Error::Input(String::from(
        "empty memtier measurement output",
      )));
    }
    let value: Value =
      from_str(text).map_err(|err| Error::Input(format!("memtier measurement json: {err}")))?;
    let stat_obj = match value.get(MEMTIER_ALL_STAT) {
      Some(stat) => stat,
      None => first_object(&value)
        .ok_or_else(|| Error::Input(String::from("memtier measurement has no ALL STATS object")))?,
    };
    let total_obj = stat_obj
      .get(MEMTIER_TOTAL)
      .ok_or_else(|| Error::Input(String::from("memtier measurement has no Totals")))?;
    let total = parse_stat(total_obj)?;
    let mut named_li = Vec::with_capacity(METHOD_KEY_LI.len());
    for key in METHOD_KEY_LI {
      if let Some(row) = stat_obj.get(key) {
        named_li.push(NamedStat {
          name: String::from(key),
          stat: parse_stat(row)?,
        });
      }
    }
    Ok(Self { total, named_li })
  }
}

/// Returns the first object member of the document.
fn first_object(value: &Value) -> Option<&Value> {
  value.as_object()?.iter().next().map(|(_, member)| member)
}

/// Parses one statistics member.
fn parse_stat(value: &Value) -> Result<MemtierStat> {
  let mut error_cnt = 0_u64;
  for key in ERROR_KEY_LI {
    if let Some(error) = value.get(key) {
      error_cnt = error_cnt.saturating_add(number(error)?.max(0.0) as u64);
    }
  }
  Ok(MemtierStat {
    count: number(&value["Count"])?.max(0.0) as u64,
    ops_sec: number(&value["Ops/sec"])?,
    avg_ms: number(&value["Average Latency"])?,
    p50_ms: percentile(value, "p50")?,
    p95_ms: percentile(value, "p95")?,
    p99_ms: percentile(value, "p99")?,
    error_cnt,
  })
}

/// Reads one requested percentile from the nested latency member.
///
/// memtier names the member after the requested quantile with its legacy
/// precision (`p50.00`), so an exact lookup is followed by a prefix lookup.
fn percentile(value: &Value, key: &str) -> Result<f64> {
  let latency = value
    .get("Percentile Latencies")
    .ok_or_else(|| Error::Input(format!("memtier measurement lacks the {key} percentile")))?;
  if let Some(raw) = latency.get(key) {
    return number(raw);
  }
  let mut name_li = Vec::new();
  if let Some(object) = latency.as_object() {
    for (name, raw) in object.iter() {
      name_li.push(name.to_owned());
      if name.starts_with(key)
        && name
          .get(key.len()..)
          .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
      {
        return number(raw);
      }
    }
  }
  Err(Error::Input(format!(
    "memtier measurement lacks the {key} percentile (have {name_li:?})"
  )))
}

/// Reads one numeric field written as a JSON number or a decimal string.
fn number(value: &Value) -> Result<f64> {
  if let Some(raw) = value.as_f64() {
    return Ok(raw);
  }
  let text = value
    .as_str()
    .ok_or_else(|| Error::Input(String::from("memtier field is not numeric")))?;
  text
    .parse()
    .map_err(|err| Error::Input(format!("memtier numeric field: {err}")))
}

/// Sums the sample counts of one `perf report -g folded` document.
#[must_use]
pub fn parse_folded_sample_cnt(text: &str) -> u64 {
  text
    .lines()
    .filter_map(|line| line.rsplit_once(' '))
    .filter_map(|(_, count)| count.trim().parse::<u64>().ok())
    .fold(0_u64, u64::saturating_add)
}

/// Reads the lost-event count of one `perf report --header-only` document.
#[must_use]
pub fn parse_lost_sample_cnt(text: &str) -> u64 {
  text
    .lines()
    .filter(|line| line.to_ascii_lowercase().contains("lost"))
    .find_map(|line| line.split_whitespace().find_map(|word| word.parse().ok()))
    .unwrap_or_default()
}

/// Whether one profile carries enough samples to stand as evidence.
#[must_use]
pub const fn perf_sample_ok(sample_cnt: u64) -> bool {
  sample_cnt >= PERF_SAMPLE_MIN_CNT
}
