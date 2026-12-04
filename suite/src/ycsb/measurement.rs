//! Parser for the JSON measurement block emitted by `go-ycsb`.
//!
//! With `measurementtype=histogram` and `outputstyle=json`, `go-ycsb` writes
//! one array of rows. Each row carries the HDR-histogram percentiles in
//! microseconds; `TOTAL` aggregates every database call, while `<op>_ERROR`
//! rows count failed calls and are treated as a harness failure.

use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::error::{Error, Result};

/// Aggregate row written for every database call.
pub const OP_TOTAL: &str = "TOTAL";
/// Suffix of a failed-operation counter row.
pub const OP_ERROR_SUFFIX: &str = "_ERROR";

/// One operation row of the `go-ycsb` measurement block.
#[derive(Debug, Clone, PartialEq)]
pub struct OpLatency {
  /// Operation name such as `READ` or `TOTAL`.
  pub op: String,
  /// Wall time spanned by the samples.
  pub takes_s: f64,
  /// Recorded sample count.
  pub count: u64,
  /// Observed operations per second.
  pub ops: f64,
  /// Mean latency in microseconds.
  pub avg_us: f64,
  /// Minimum latency in microseconds.
  pub min_us: f64,
  /// Maximum latency in microseconds.
  pub max_us: f64,
  /// Median latency in microseconds.
  pub p50_us: f64,
  /// 90th percentile latency in microseconds.
  pub p90_us: f64,
  /// 95th percentile latency in microseconds.
  pub p95_us: f64,
  /// 99th percentile latency in microseconds.
  pub p99_us: f64,
  /// 99.9th percentile latency in microseconds.
  pub p999_us: f64,
  /// 99.99th percentile latency in microseconds.
  pub p9999_us: f64,
}

impl OpLatency {
  /// Whether this row counts failed calls.
  #[must_use]
  pub fn is_error(&self) -> bool {
    self.op.ends_with(OP_ERROR_SUFFIX)
  }
}

/// Complete measurement block of one run invocation.
#[derive(Debug, Clone, Default)]
pub struct Measurement {
  /// Per-operation rows in report order.
  pub op_li: Vec<OpLatency>,
}

impl Measurement {
  /// Parses the measurement block.
  ///
  /// # Errors
  ///
  /// Returns an input error for an empty document, a non-array document, a
  /// missing field, or a field that is not numeric.
  pub fn parse(text: &str) -> Result<Self> {
    let text = text.trim();
    if text.is_empty() {
      return Err(Error::Input(String::from(
        "empty go-ycsb measurement output",
      )));
    }
    let value: Value =
      from_str(text).map_err(|err| Error::Input(format!("go-ycsb measurement json: {err}")))?;
    let array = value
      .as_array()
      .ok_or_else(|| Error::Input(String::from("measurement is not a json array")))?;
    let mut op_li = Vec::with_capacity(array.len());
    for row in array {
      op_li.push(parse_row(row)?);
    }
    if op_li.is_empty() {
      return Err(Error::Input(String::from(
        "go-ycsb measurement block has no row",
      )));
    }
    Ok(Self { op_li })
  }

  /// Aggregate row, when the run recorded at least one database call.
  #[must_use]
  pub fn total(&self) -> Option<&OpLatency> {
    self.op_li.iter().find(|row| row.op == OP_TOTAL)
  }

  /// Aggregate row, or an input error when no call completed.
  ///
  /// # Errors
  ///
  /// Returns an input error when the `TOTAL` row is absent.
  pub fn required_total(&self) -> Result<&OpLatency> {
    self
      .total()
      .ok_or_else(|| Error::Input(String::from("go-ycsb measurement lacks a TOTAL row")))
  }

  /// Failed-operation rows.
  pub fn error_li(&self) -> impl Iterator<Item = &OpLatency> {
    self.op_li.iter().filter(|row| row.is_error())
  }
}

/// Parses one measurement row.
fn parse_row(row: &Value) -> Result<OpLatency> {
  let op = row["Operation"]
    .as_str()
    .ok_or_else(|| Error::Input(String::from("measurement row lacks Operation")))?;
  Ok(OpLatency {
    op: op.to_owned(),
    takes_s: field_f64(row, "Takes(s)")?,
    count: field_u64(row, "Count")?,
    ops: field_f64(row, "OPS")?,
    avg_us: field_f64(row, "Avg(us)")?,
    min_us: field_f64(row, "Min(us)")?,
    max_us: field_f64(row, "Max(us)")?,
    p50_us: field_f64(row, "50th(us)")?,
    p90_us: field_f64(row, "90th(us)")?,
    p95_us: field_f64(row, "95th(us)")?,
    p99_us: field_f64(row, "99th(us)")?,
    p999_us: field_f64(row, "99.9th(us)")?,
    p9999_us: field_f64(row, "99.99th(us)")?,
  })
}

/// Reads one floating-point field.
fn field_f64(row: &Value, key: &'static str) -> Result<f64> {
  let text = row[key]
    .as_str()
    .ok_or_else(|| Error::Input(format!("measurement row lacks {key}")))?;
  text
    .parse()
    .map_err(|err| Error::Input(format!("measurement field {key}: {err}")))
}

/// Reads one unsigned field.
fn field_u64(row: &Value, key: &'static str) -> Result<u64> {
  let text = row[key]
    .as_str()
    .ok_or_else(|| Error::Input(format!("measurement row lacks {key}")))?;
  text
    .parse()
    .map_err(|err| Error::Input(format!("measurement field {key}: {err}")))
}
