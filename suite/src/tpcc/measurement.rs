//! Parser for the JSON measurement blocks emitted by `go-tpc`.
//!
//! With `--output json`, `go-tpc tpcc run` prints one array of operation rows
//! and one summary object per output tick. The harness enlarges `--interval`
//! beyond the measured window, so only the final summary pair is present, but
//! the parser keeps the last array and object anyway and ignores progress
//! lines such as `Finished`.
//!
//! Every row value is a JSON string. Latencies are milliseconds; `TPM` is
//! transactions per minute. `<op>_ERR` rows only exist when a transaction
//! failed, and are reported as harness failures.

use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::error::{Error, Result};

/// TPC-C new-order transaction row.
pub const OP_NEW_ORDER: &str = "NEW_ORDER";
/// TPC-C payment transaction row.
pub const OP_PAYMENT: &str = "PAYMENT";
/// Suffix of a failed-transaction counter row.
pub const OP_ERROR_SUFFIX: &str = "_ERR";

/// One operation row of the `go-tpc` measurement block.
#[derive(Debug, Clone, PartialEq)]
pub struct TpccOp {
  /// Operation name such as `NEW_ORDER` or `PAYMENT`.
  pub op: String,
  /// Wall time spanned by the samples.
  pub takes_s: f64,
  /// Recorded transaction count.
  pub count: u64,
  /// Transactions per minute.
  pub tpm: f64,
  /// Mean latency in milliseconds.
  pub avg_ms: f64,
  /// Median latency in milliseconds.
  pub p50_ms: f64,
  /// 90th percentile latency in milliseconds.
  pub p90_ms: f64,
  /// 95th percentile latency in milliseconds.
  pub p95_ms: f64,
  /// 99th percentile latency in milliseconds.
  pub p99_ms: f64,
  /// 99.9th percentile latency in milliseconds.
  pub p999_ms: f64,
  /// Maximum latency in milliseconds.
  pub max_ms: f64,
}

impl TpccOp {
  /// Whether this row counts failed transactions.
  #[must_use]
  pub fn is_error(&self) -> bool {
    self.op.ends_with(OP_ERROR_SUFFIX)
  }
}

/// TPC-C throughput summary object.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Tpmc {
  /// New-order transactions per minute.
  pub tpm_c: f64,
  /// All transactions per minute.
  pub tpm_total: f64,
  /// Efficiency against the TPC-C warehouse throughput factor.
  pub efficiency_pct: f64,
}

/// Complete measurement block of one measured run.
#[derive(Debug, Clone, Default)]
pub struct TpccMeasurement {
  /// Per-operation rows in transcript order.
  pub op_li: Vec<TpccOp>,
  /// tpmC summary object, when the run recorded a new-order transaction.
  pub tpmc: Option<Tpmc>,
}

impl TpccMeasurement {
  /// Parses every JSON value of a combined stdout transcript.
  ///
  /// # Errors
  ///
  /// Returns an input error when the transcript holds no operation row or a
  /// row lacks a required numeric field.
  pub fn parse(text: &str) -> Result<Self> {
    let mut op_li = Vec::new();
    let mut tpmc = None;
    for line in text.lines() {
      let line = line.trim();
      if !line.starts_with('[') && !line.starts_with('{') {
        continue;
      }
      let Ok(value) = from_str::<Value>(line) else {
        continue;
      };
      if let Some(array) = value.as_array() {
        if array.iter().any(|row| {
          row
            .get("Operation")
            .and_then(JsonValueTrait::as_str)
            .is_some()
        }) {
          // The last operation array is the summary block.
          op_li.clear();
          for row in array {
            op_li.push(parse_op(row)?);
          }
        } else if let Some(row) = array.first()
          && row.get("tpmC").and_then(JsonValueTrait::as_str).is_some()
        {
          // `RenderJson` marshals every summary table as an array of rows,
          // including the one-row tpmC table.
          tpmc = Some(parse_tpmc(row)?);
        }
      } else if value.get("tpmC").and_then(JsonValueTrait::as_str).is_some() {
        // Accept a bare summary object as well, in case upstream stops
        // wrapping the single tpmC row in an array.
        tpmc = Some(parse_tpmc(&value)?);
      }
    }
    if op_li.is_empty() {
      return Err(Error::Input(String::from(
        "go-tpc measurement has no operation row",
      )));
    }
    Ok(Self { op_li, tpmc })
  }

  /// Row of `name`, when the run executed that transaction.
  #[must_use]
  pub fn op(&self, name: &str) -> Option<&TpccOp> {
    self.op_li.iter().find(|row| row.op == name)
  }

  /// Row of `name`, or an input error when the transaction is absent.
  ///
  /// # Errors
  ///
  /// Returns an input error when the operation row is absent.
  pub fn required_op(&self, name: &str) -> Result<&TpccOp> {
    self
      .op(name)
      .ok_or_else(|| Error::Input(format!("go-tpc measurement lacks {name}")))
  }

  /// Failed-transaction rows.
  pub fn error_li(&self) -> impl Iterator<Item = &TpccOp> {
    self.op_li.iter().filter(|row| row.is_error())
  }
}

/// Parses one operation row.
fn parse_op(row: &Value) -> Result<TpccOp> {
  let op = field_str(row, "Operation")?;
  Ok(TpccOp {
    op: op.to_owned(),
    takes_s: field_f64(row, "Takes(s)")?,
    count: field_u64(row, "Count")?,
    tpm: field_f64(row, "TPM")?,
    avg_ms: field_f64(row, "Avg(ms)")?,
    p50_ms: field_f64(row, "50th(ms)")?,
    p90_ms: field_f64(row, "90th(ms)")?,
    p95_ms: field_f64(row, "95th(ms)")?,
    p99_ms: field_f64(row, "99th(ms)")?,
    p999_ms: field_f64(row, "99.9th(ms)")?,
    max_ms: field_f64(row, "Max(ms)")?,
  })
}

/// Parses the tpmC summary object.
fn parse_tpmc(value: &Value) -> Result<Tpmc> {
  let efficiency = field_str(value, "efficiency")?;
  let efficiency_pct = efficiency
    .trim_end_matches('%')
    .parse()
    .map_err(|err| Error::Input(format!("go-tpc efficiency: {err}")))?;
  Ok(Tpmc {
    tpm_c: field_f64(value, "tpmC")?,
    tpm_total: field_f64(value, "tpmTotal")?,
    efficiency_pct,
  })
}

/// Reads one string field.
fn field_str<'a>(row: &'a Value, key: &'static str) -> Result<&'a str> {
  row
    .get(key)
    .and_then(JsonValueTrait::as_str)
    .ok_or_else(|| Error::Input(format!("measurement row lacks {key}")))
}

/// Reads one floating-point field encoded as a string.
fn field_f64(row: &Value, key: &'static str) -> Result<f64> {
  field_str(row, key)?
    .parse()
    .map_err(|err| Error::Input(format!("measurement field {key}: {err}")))
}

/// Reads one unsigned field encoded as a string.
fn field_u64(row: &Value, key: &'static str) -> Result<u64> {
  field_str(row, key)?
    .parse()
    .map_err(|err| Error::Input(format!("measurement field {key}: {err}")))
}
