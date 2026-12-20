//! The 43 `ClickBench` queries in PostgreSQL and MySQL dialects.
//!
//! Both files come from the upstream `ClickHouse/ClickBench` repository. The
//! only semantic difference is Q43: PostgreSQL uses `DATE_TRUNC('minute', ...)`
//! while the MySQL translation truncates to the same minute with
//! `DATE_FORMAT(..., '%Y-%m-%d %H:%i:00')`, so both targets group by identical
//! one-minute buckets and their checksums stay comparable.

use crate::{
  error::{Error, Result},
  target::Target,
};

/// Number of benchmarked `ClickBench` queries.
pub const QUERY_CNT: usize = 43;

/// Queries highlighted by the comparator as the heaviest scans.
pub const HIGHLIGHT_LI: [u8; 2] = [24, 29];

/// PostgreSQL query text.
const QUERY_PG: &str = include_str!("query_pg.sql");
/// MySQL query text.
const QUERY_MY: &str = include_str!("query_my.sql");

/// One query of the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClickBenchQuery {
  /// One-based query number.
  pub index: u8,
  /// Query text without the terminating semicolon.
  pub sql: &'static str,
  /// Whether the query is a highlighted heavy scan.
  pub highlight: bool,
}

impl ClickBenchQuery {
  /// Report name such as `Q24`.
  #[must_use]
  pub fn name(self) -> String {
    format!("Q{}", self.index)
  }
}

/// Catalog of `target`, in official query order.
///
/// # Errors
///
/// Returns an input error when the embedded asset holds an unexpected number
/// of statements or an empty statement.
pub fn catalog(target: Target) -> Result<Vec<ClickBenchQuery>> {
  let text = if target.is_pg() { QUERY_PG } else { QUERY_MY };
  let mut query_li = Vec::with_capacity(QUERY_CNT);
  for (index, line) in text
    .lines()
    .map(str::trim)
    .filter(|line| !line.is_empty())
    .enumerate()
  {
    let sql = line.strip_suffix(';').unwrap_or(line).trim_end();
    if !sql
      .get(..6)
      .is_some_and(|prefix| prefix.eq_ignore_ascii_case("SELECT"))
    {
      return Err(Error::Input(format!(
        "{} query {} is not a SELECT",
        target.name(),
        index + 1
      )));
    }
    let number =
      u8::try_from(index + 1).map_err(|err| Error::Input(format!("query number: {err}")))?;
    query_li.push(ClickBenchQuery {
      index: number,
      sql,
      highlight: HIGHLIGHT_LI.contains(&number),
    });
  }
  if query_li.len() != QUERY_CNT {
    return Err(Error::Input(format!(
      "{} catalog has {} queries instead of {QUERY_CNT}",
      target.name(),
      query_li.len()
    )));
  }
  Ok(query_li)
}

/// Query `index` of `target`.
///
/// # Errors
///
/// Returns an input error when `index` is outside `1..=43`.
pub fn query(target: Target, index: u8) -> Result<ClickBenchQuery> {
  catalog(target)?
    .into_iter()
    .find(|query| query.index == index)
    .ok_or_else(|| Error::Input(format!("{} has no Q{index}", target.name())))
}

/// Parses a comma-separated `ClickBench` query list such as `Q29,Q24,Q30` or `29,24,30`.
///
/// Duplicates are removed and valid indices are checked against `1..=43`.
///
/// # Errors
///
/// Returns an input error for an empty list or an invalid query identifier.
pub fn parse_query_li(csv: &str) -> Result<Vec<u8>> {
  let max = QUERY_CNT as u8;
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
      .map_err(|err| Error::Input(format!("invalid ClickBench query `{token}`: {err}")))?;
    if !(1..=max).contains(&idx) {
      return Err(Error::Input(format!(
        "ClickBench query Q{idx} is outside 1..={max}"
      )));
    }
    if !out_li.contains(&idx) {
      out_li.push(idx);
    }
  }
  if out_li.is_empty() {
    return Err(Error::Input(String::from(
      "--clickbench-queries must name at least one query",
    )));
  }
  Ok(out_li)
}
