//! Canonical TPC-H query metadata.
//!
//! `go-tpc` owns the dialect-specific SQL. This catalog only records the
//! canonical `q1..q22` order and marks the queries whose plans contain a
//! three-way or wider join so the report can highlight them.

use crate::error::{Error, Result};

/// Number of TPC-H queries.
pub const QUERY_CNT: usize = 22;

/// One TPC-H query.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TpchQuery {
  /// One-based query number.
  pub index: u8,
  /// `go-tpc` name such as `q1`.
  pub name: &'static str,
  /// Whether the query joins three or more tables.
  pub multi_way_join: bool,
}

/// Canonical query order.
pub const QUERY_LI: [TpchQuery; QUERY_CNT] = [
  TpchQuery {
    index: 1,
    name: "q1",
    multi_way_join: false,
  },
  TpchQuery {
    index: 2,
    name: "q2",
    multi_way_join: true,
  },
  TpchQuery {
    index: 3,
    name: "q3",
    multi_way_join: true,
  },
  TpchQuery {
    index: 4,
    name: "q4",
    multi_way_join: false,
  },
  TpchQuery {
    index: 5,
    name: "q5",
    multi_way_join: true,
  },
  TpchQuery {
    index: 6,
    name: "q6",
    multi_way_join: false,
  },
  TpchQuery {
    index: 7,
    name: "q7",
    multi_way_join: true,
  },
  TpchQuery {
    index: 8,
    name: "q8",
    multi_way_join: true,
  },
  TpchQuery {
    index: 9,
    name: "q9",
    multi_way_join: true,
  },
  TpchQuery {
    index: 10,
    name: "q10",
    multi_way_join: true,
  },
  TpchQuery {
    index: 11,
    name: "q11",
    multi_way_join: true,
  },
  TpchQuery {
    index: 12,
    name: "q12",
    multi_way_join: false,
  },
  TpchQuery {
    index: 13,
    name: "q13",
    multi_way_join: false,
  },
  TpchQuery {
    index: 14,
    name: "q14",
    multi_way_join: false,
  },
  TpchQuery {
    index: 15,
    name: "q15",
    multi_way_join: false,
  },
  TpchQuery {
    index: 16,
    name: "q16",
    multi_way_join: false,
  },
  TpchQuery {
    index: 17,
    name: "q17",
    multi_way_join: false,
  },
  TpchQuery {
    index: 18,
    name: "q18",
    multi_way_join: true,
  },
  TpchQuery {
    index: 19,
    name: "q19",
    multi_way_join: false,
  },
  TpchQuery {
    index: 20,
    name: "q20",
    multi_way_join: true,
  },
  TpchQuery {
    index: 21,
    name: "q21",
    multi_way_join: true,
  },
  TpchQuery {
    index: 22,
    name: "q22",
    multi_way_join: false,
  },
];

/// Comma-separated `--queries` value in canonical order.
#[must_use]
pub fn query_csv() -> String {
  csv_for(QUERY_LI.iter())
}

/// Comma-separated measured `go-tpc` queries; Q1 is verified independently.
#[must_use]
pub fn measured_query_csv() -> String {
  csv_for(QUERY_LI.iter().filter(|query| query.index != 1))
}

/// Formats selected `go-tpc` query indices as CSV, excluding Q1.
#[must_use]
pub fn csv_for_indices(index_li: &[u8]) -> String {
  let mut out = String::with_capacity(index_li.len() * 3);
  let mut first = true;
  for &index in index_li {
    if index == 1 {
      continue;
    }
    if !first {
      out.push(',');
    }
    first = false;
    out.push('q');
    out.push_str(&index.to_string());
  }
  out
}

/// Parses a comma-separated TPC-H query list such as `q19,q10,q9` or `19,10,9`.
///
/// Duplicates are removed and valid indices are checked against `1..=22`.
///
/// # Errors
///
/// Returns an input error for an empty list or an invalid query identifier.
pub fn parse_query_li(csv: &str) -> Result<Vec<u8>> {
  let mut out_li = Vec::new();
  for raw in csv.split(',') {
    let token = raw.trim();
    if token.is_empty() {
      continue;
    }
    let num = token
      .strip_prefix('q')
      .or_else(|| token.strip_prefix('Q'))
      .unwrap_or(token);
    let idx = num
      .parse::<u8>()
      .map_err(|err| Error::Input(format!("invalid TPC-H query `{token}`: {err}")))?;
    query(idx)?;
    if !out_li.contains(&idx) {
      out_li.push(idx);
    }
  }
  if out_li.is_empty() {
    return Err(Error::Input(String::from(
      "--tpch-queries must name at least one query",
    )));
  }
  Ok(out_li)
}

/// Joins query names with commas.
fn csv_for<'a>(iter: impl Iterator<Item = &'a TpchQuery>) -> String {
  let mut out = String::with_capacity(QUERY_CNT * 3);
  for (index, query) in iter.enumerate() {
    if index != 0 {
      out.push(',');
    }
    out.push_str(query.name);
  }
  out
}

/// Query metadata of `index`.
///
/// # Errors
///
/// Returns an input error when `index` is outside `1..=22`.
pub fn query(index: u8) -> Result<TpchQuery> {
  QUERY_LI
    .iter()
    .copied()
    .find(|query| query.index == index)
    .ok_or_else(|| Error::Input(format!("TPC-H has no q{index}")))
}
