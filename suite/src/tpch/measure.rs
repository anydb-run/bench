//! Parser for the JSON summary emitted by `go-tpc tpch --output json`.
//!
//! `go-tpc` prints one array of `{Prefix, Operation, Avg(s)}` rows at the end
//! of a run. The harness sets `--interval 1h`, so intermediate `[Current]`
//! arrays never appear; the parser still keeps only the last `[Summary]`
//! array to stay robust if upstream changes the cadence.

use sonic_rs::{JsonContainerTrait, JsonValueTrait, Value, from_str};

use crate::error::{Error, Result};

/// One measured TPC-H query.
#[derive(Debug, Clone, PartialEq)]
pub struct TpchOp {
  /// One-based query number.
  pub query_index: u8,
  /// Mean latency in seconds.
  pub avg_s: f64,
}

/// Summary of one measured TPC-H run.
#[derive(Debug, Clone, Default)]
pub struct TpchMeasurement {
  /// Per-query rows in summary order.
  pub op_li: Vec<TpchOp>,
}

impl TpchMeasurement {
  /// Parses every JSON summary array of a combined transcript.
  ///
  /// # Errors
  ///
  /// Returns an input error when no summary row exists or a row is malformed.
  pub fn parse(text: &str) -> Result<Self> {
    let mut op_li = Vec::new();
    for line in text.lines() {
      let line = line.trim();
      if !line.starts_with('[') {
        continue;
      }
      let Ok(value) = from_str::<Value>(line) else {
        continue;
      };
      let Some(array) = value.as_array() else {
        continue;
      };
      let mut summary_li = Vec::new();
      let mut is_summary = !array.is_empty();
      for row in array {
        let prefix = row.get("Prefix").and_then(JsonValueTrait::as_str);
        let operation = row.get("Operation").and_then(JsonValueTrait::as_str);
        let (Some(prefix), Some(operation)) = (prefix, operation) else {
          is_summary = false;
          break;
        };
        if prefix != "[Summary] " {
          is_summary = false;
          break;
        }
        summary_li.push(parse_op(operation, row)?);
      }
      if is_summary {
        op_li = summary_li;
      }
    }
    if op_li.is_empty() {
      return Err(Error::Input(String::from(
        "go-tpc TPC-H transcript has no summary row",
      )));
    }
    Ok(Self { op_li })
  }

  /// Row of query `index`.
  #[must_use]
  pub fn op(&self, index: u8) -> Option<&TpchOp> {
    self.op_li.iter().find(|op| op.query_index == index)
  }

  /// Row of query `index`, or an input error when it is absent.
  ///
  /// # Errors
  ///
  /// Returns an input error when the query did not run.
  pub fn required_op(&self, index: u8) -> Result<&TpchOp> {
    self
      .op(index)
      .ok_or_else(|| Error::Input(format!("go-tpc TPC-H summary lacks q{index}")))
  }

  /// Inserts one independently measured query row.
  ///
  /// # Errors
  ///
  /// Returns an input error when the query row already exists.
  pub fn insert_op(&mut self, op: TpchOp) -> Result<()> {
    if self.op(op.query_index).is_some() {
      return Err(Error::Input(format!(
        "TPC-H summary already contains q{}",
        op.query_index
      )));
    }
    self.op_li.push(op);
    self.op_li.sort_by_key(|row| row.query_index);
    Ok(())
  }
}

/// Parses one `{Operation, Avg(s)}` row.
fn parse_op(operation: &str, row: &Value) -> Result<TpchOp> {
  let index = operation
    .strip_prefix('Q')
    .or_else(|| operation.strip_prefix('q'))
    .ok_or_else(|| Error::Input(format!("unexpected TPC-H operation `{operation}`")))?
    .parse::<u8>()
    .map_err(|err| Error::Input(format!("TPC-H operation `{operation}`: {err}")))?;
  let avg = row
    .get("Avg(s)")
    .and_then(JsonValueTrait::as_str)
    .ok_or_else(|| Error::Input(String::from("TPC-H row lacks Avg(s)")))?;
  let avg_s = avg
    .strip_suffix('s')
    .unwrap_or(avg)
    .parse::<f64>()
    .map_err(|err| Error::Input(format!("TPC-H Avg(s) `{avg}`: {err}")))?;
  Ok(TpchOp {
    query_index: index,
    avg_s,
  })
}
