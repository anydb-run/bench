//! Independent TPC-H Q1 verification with the official 108-day ship date.
//!
//! Upstream `go-tpc` uses `date '1998-12-01' - interval '1' day` for its
//! PostgreSQL Q1 while its embedded answer file was generated with the
//! official 108-day cutoff. The harness therefore excludes Q1 from
//! `go-tpc --check=true`, measures Q1 directly against both endpoints with the
//! 108-day filter and checks the result against the official answer rows.

use std::time::Instant;

use crate::{
  clickbench::{Client, ClientCfg, QueryOut},
  error::{Error, Result},
  target::Target,
  tpch::config::TpchConfig,
};

/// Official Q1 answer rows from `go-tpc/tpch/output/q1.out`.
pub const Q1_ANSWER_LI: [[&str; 10]; 4] = [
  [
    "A",
    "F",
    "37734107.00",
    "56586554400.73",
    "53758257134.8700",
    "55909065222.827692",
    "25.522006",
    "38273.129735",
    "0.049985",
    "1478493",
  ],
  [
    "N",
    "F",
    "991417.00",
    "1487504710.38",
    "1413082168.0541",
    "1469649223.194375",
    "25.516472",
    "38284.467761",
    "0.050093",
    "38854",
  ],
  [
    "N",
    "O",
    "73533166.00",
    "110287596362.18",
    "104774847005.9449",
    "108969626230.358561",
    "25.502145",
    "38249.003129",
    "0.049996",
    "2883411",
  ],
  [
    "R",
    "F",
    "37719753.00",
    "56568041380.90",
    "53741292684.6040",
    "55889619119.831932",
    "25.505794",
    "38250.854626",
    "0.050009",
    "1478870",
  ],
];

/// Timeout of the independent Q1 connection in seconds.
const Q1_TIMEOUT_S: u64 = 600;

/// SQL of Q1 with the official 108-day ship date for `target`.
#[must_use]
pub const fn q1_query(target: Target) -> &'static str {
  if target.is_pg() {
    "SELECT l_returnflag, l_linestatus, \
     SUM(l_quantity), SUM(l_extendedprice), \
     SUM(l_extendedprice * (1 - l_discount)), \
     SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)), \
     AVG(l_quantity), AVG(l_extendedprice), AVG(l_discount), COUNT(*) \
     FROM lineitem \
     WHERE l_shipdate <= DATE '1998-12-01' - INTERVAL '108' DAY \
     GROUP BY l_returnflag, l_linestatus \
     ORDER BY l_returnflag, l_linestatus"
  } else {
    "SELECT l_returnflag, l_linestatus, \
     SUM(l_quantity), SUM(l_extendedprice), \
     SUM(l_extendedprice * (1 - l_discount)), \
     SUM(l_extendedprice * (1 - l_discount) * (1 + l_tax)), \
     AVG(l_quantity), AVG(l_extendedprice), AVG(l_discount), COUNT(*) \
     FROM lineitem \
     WHERE l_shipdate <= DATE_SUB('1998-12-01', INTERVAL 108 DAY) \
     GROUP BY l_returnflag, l_linestatus \
     ORDER BY l_returnflag, l_linestatus"
  }
}

/// One measured phase of independent Q1 executions.
#[derive(Debug, Clone, PartialEq)]
pub struct Q1PhaseSample {
  /// Mean execution latency in seconds.
  pub avg_s: f64,
  /// Whether every executed result matched the official answer.
  pub passed: bool,
  /// Result verification detail or first mismatch.
  pub detail: String,
}

/// Runs Q1 `count` times on `target` and verifies each result.
///
/// # Errors
///
/// Returns a connection or query error; result mismatches are reported in
/// [`Q1PhaseSample`] so the run can still record timings and diagnostics.
pub fn measure_q1(config: &TpchConfig, target: Target, count: u32) -> Result<Q1PhaseSample> {
  if count == 0 {
    return Err(Error::Input(String::from(
      "Q1 repetition count must be positive",
    )));
  }
  let cfg = ClientCfg {
    target,
    host: config.host.clone(),
    port: config.port(target),
    db: config.db(target).to_owned(),
    user: config.user(target).to_owned(),
    password: config.password(target).to_owned(),
    timeout_s: Q1_TIMEOUT_S,
  };
  let mut client = Client::connect(&cfg)?;
  let mut total_s = 0.0;
  let mut passed = config.verifies_output();
  let mut detail = String::new();
  for rep in 0..count {
    let started = Instant::now();
    let out = client.query(q1_query(target))?;
    total_s += started.elapsed().as_secs_f64();
    if config.verifies_output()
      && let Err(err) = verify_q1_answer(&out)
    {
      passed = false;
      if detail.is_empty() {
        detail = format!("{} rep {rep}: {err}", target.name());
      }
    }
  }
  client.close();
  if !config.verifies_output() {
    detail = format!(
      "{}: {count} run(s) measured, result check skipped (unverified)",
      target.name()
    );
  } else if passed {
    detail = format!(
      "{}: {count} run(s) matched q1.out with 108-day filter",
      target.name()
    );
  }
  Ok(Q1PhaseSample {
    avg_s: total_s / f64::from(count),
    passed,
    detail,
  })
}

/// Verifies one Q1 result against the official answer rows.
///
/// # Errors
///
/// Returns a mismatch description when a row, column or tolerance fails.
pub fn verify_q1_answer(out: &QueryOut) -> Result<()> {
  if out.row_li.len() != Q1_ANSWER_LI.len() {
    return Err(Error::Input(format!(
      "expected {} rows, got {}",
      Q1_ANSWER_LI.len(),
      out.row_li.len()
    )));
  }
  for (row_index, (got_row, expect_row)) in out.row_li.iter().zip(Q1_ANSWER_LI).enumerate() {
    if got_row.len() != expect_row.len() {
      return Err(Error::Input(format!(
        "row {row_index}: expected {} columns, got {}",
        expect_row.len(),
        got_row.len()
      )));
    }
    for (column, (got_cell, expect_cell)) in got_row.iter().zip(expect_row).enumerate() {
      let got = cell_text(got_cell.as_deref());
      match column {
        0 | 1 | 9 => {
          if got != expect_cell {
            return Err(Error::Input(format!(
              "row {row_index} column {column}: expected `{expect_cell}`, got `{got}`"
            )));
          }
        }
        2..=5 => {
          let got_value = parse_number(&got, row_index, column)?;
          let expect_value = parse_number(expect_cell, row_index, column)?;
          if (got_value - expect_value).abs() > 100.0 {
            return Err(Error::Input(format!(
              "row {row_index} column {column}: expected `{expect_cell}`, got `{got}`"
            )));
          }
        }
        _ => {
          let got_value = parse_number(&got, row_index, column)?;
          let expect_value = parse_number(expect_cell, row_index, column)?;
          let got_rounded = (got_value * 1_000.0).round() / 1_000.0;
          let expect_rounded = (expect_value * 1_000.0).round() / 1_000.0;
          if (got_rounded - expect_rounded).abs() > 0.01 {
            return Err(Error::Input(format!(
              "row {row_index} column {column}: expected `{expect_cell}`, got `{got}`"
            )));
          }
        }
      }
    }
  }
  Ok(())
}

/// Decoded cell text with surrounding whitespace trimmed.
fn cell_text(cell: Option<&[u8]>) -> String {
  let Some(bytes) = cell else {
    return String::from("NULL");
  };
  String::from_utf8_lossy(bytes).trim().to_owned()
}

/// Parses one numeric cell with positional context.
fn parse_number(text: &str, row_index: usize, column: usize) -> Result<f64> {
  text.parse::<f64>().map_err(|err| {
    Error::Input(format!(
      "row {row_index} column {column} value `{text}`: {err}"
    ))
  })
}
