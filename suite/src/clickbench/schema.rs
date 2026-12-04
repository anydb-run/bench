//! `ClickBench` `hits` schema and deterministic row generation.
//!
//! The official `hits` table has 105 columns. Loading the 100 million row
//! upstream export would make the harness depend on a 14 GiB download, so the
//! harness seeds a deterministic synthetic table with the same schema instead.
//! Every target receives byte-identical rows, which is what the checksum
//! comparison needs; the row count is configurable and defaults to a size at
//! which the grouped queries return non-empty results.

use itoa::Buffer;

use crate::{
  error::{Error, Result},
  target::Target,
};

/// Number of columns of the `hits` table.
pub const COLUMN_CNT: usize = 105;

/// SQL type family of one `hits` column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnKind {
  /// Integer of any width.
  Int,
  /// `TEXT` or `VARCHAR`.
  Text,
  /// `TIMESTAMP`.
  Timestamp,
  /// `Date`.
  Date,
  /// Single character.
  Char,
}

/// Column families in `hits` declaration order.
pub const COLUMN_KIND_LI: [ColumnKind; COLUMN_CNT] = {
  use ColumnKind::{Char, Date, Int, Text, Timestamp};
  [
    Int, Int, Text, Int, Timestamp, Date, Int, Int, Int, Int, Int, Int, Int, Text, Text, Int, Int,
    Int, Int, Int, Int, Int, Int, Int, Int, Text, Int, Int, Int, Text, Int, Int, Int, Int, Text,
    Text, Int, Int, Int, Text, Int, Int, Int, Int, Int, Timestamp, Int, Int, Int, Int, Text, Int,
    Int, Int, Int, Int, Text, Int, Int, Int, Int, Int, Int, Char, Timestamp, Int, Int, Int, Int,
    Int, Int, Int, Int, Int, Text, Text, Text, Text, Int, Int, Int, Int, Int, Int, Int, Int, Text,
    Int, Text, Text, Int, Text, Text, Text, Text, Text, Text, Text, Text, Text, Text, Int, Int,
    Int, Int,
  ]
};

/// PostgreSQL `hits` DDL.
const SCHEMA_PG: &str = include_str!("schema_pg.sql");
/// MySQL `hits` DDL.
const SCHEMA_MY: &str = include_str!("schema_my.sql");

/// Column `index` of a generated row.
#[inline]
fn kind(index: usize) -> ColumnKind {
  // The const array has exactly `COLUMN_CNT` entries; the caller enumerates it.
  COLUMN_KIND_LI[index]
}

/// DDL of `target`.
#[inline]
pub fn schema_sql(target: Target) -> &'static str {
  if target.is_pg() { SCHEMA_PG } else { SCHEMA_MY }
}

/// Statement that removes the seeded table.
#[inline]
pub const fn cleanup_sql() -> &'static str {
  "DROP TABLE IF EXISTS hits"
}

/// Builds one multi-row `INSERT` covering `row_start..row_start + row_cnt`.
#[must_use]
pub fn insert_sql(row_start: u64, row_cnt: u64) -> String {
  let mut out = String::with_capacity(64 + row_cnt as usize * 512);
  out.push_str("INSERT INTO hits VALUES ");
  for offset in 0..row_cnt {
    if offset != 0 {
      out.push(',');
    }
    push_row(&mut out, row_start + offset);
  }
  out
}

/// Appends one parenthesized row of 105 literals.
fn push_row(out: &mut String, row: u64) {
  out.push('(');
  for index in 0..COLUMN_CNT {
    if index != 0 {
      out.push(',');
    }
    match kind(index) {
      ColumnKind::Int => push_int(out, int_value(row, index)),
      ColumnKind::Text => push_text(out, &text_value(row, index)),
      ColumnKind::Timestamp => push_timestamp(out, row),
      // Keep every event on the same partition date; queries filter the date
      // range and group the unique timestamp instead.
      ColumnKind::Date => out.push_str("'2013-07-14'"),
      ColumnKind::Char => out.push_str("'G'"),
    }
  }
  out.push(')');
}

/// Appends one signed integer literal.
fn push_int(out: &mut String, value: i64) {
  let mut buffer = Buffer::new();
  out.push_str(buffer.format(value));
}

/// Appends one single-quoted text literal.
///
/// Every generated value is ASCII without quotes, so no escaping is needed.
fn push_text(out: &mut String, value: &str) {
  out.push('\'');
  out.push_str(value);
  out.push('\'');
}

/// Days from 1970-01-01 to the synthetic dataset's first day.
const BASE_DAY_CNT: i64 = 15_900;

/// Appends one quoted timestamp, unique for every row.
fn push_timestamp(out: &mut String, row: u64) {
  let (year, month, day, hour, minute, second) = timestamp_parts(row);
  out.push('\'');
  let mut buffer = Buffer::new();
  out.push_str(buffer.format(year));
  out.push('-');
  push_pad2(out, month);
  out.push('-');
  push_pad2(out, day);
  out.push(' ');
  push_pad2(out, hour);
  out.push(':');
  push_pad2(out, minute);
  out.push(':');
  push_pad2(out, second);
  out.push('\'');
}

/// Appends a zero-padded two-digit value.
fn push_pad2(out: &mut String, value: u32) {
  if value < 10 {
    out.push('0');
  }
  let mut buffer = Buffer::new();
  out.push_str(buffer.format(value));
}

/// Calendar and clock parts of `row`.
fn timestamp_parts(row: u64) -> (i32, u32, u32, u32, u32, u32) {
  let seconds = row % 86_400;
  let days = row / 86_400;
  let (year, month, day) = civil_from_days(BASE_DAY_CNT + days as i64);
  (
    year,
    month,
    day,
    (seconds / 3_600) as u32,
    ((seconds / 60) % 60) as u32,
    (seconds % 60) as u32,
  )
}

/// Converts days since 1970-01-01 into a civil date.
fn civil_from_days(days: i64) -> (i32, u32, u32) {
  let z = days + 719_468;
  let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
  let doe = z - era * 146_097;
  let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
  let year = yoe + era * 400;
  let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
  let mp = (5 * doy + 2) / 153;
  let day = doy - (153 * mp + 2) / 5 + 1;
  let month = if mp < 10 { mp + 3 } else { mp - 9 };
  (
    (year + i64::from(month <= 2)) as i32,
    month as u32,
    day as u32,
  )
}

/// Triangular bucket of `row`.
///
/// Bucket `b` holds `b + 1` consecutive rows, so every bucket has a distinct
/// row count. Grouped queries that order by `COUNT(*)` therefore have a
/// deterministic top-N even without a secondary sort key.
fn bucket(row: u64) -> u64 {
  let root = (8.0 * row as f64 + 1.0).sqrt();
  ((root - 1.0) / 2.0) as u64
}

/// Integer literal of `index` in `row`.
fn int_value(row: u64, index: usize) -> i64 {
  let bucket = bucket(row);
  match index {
    0 => bucket as i64,
    6 => 62,
    7 => bucket as i64,
    8 => bucket as i64,
    9 => user_id(row),
    15 | 53 | 54 | 61 => 0,
    20 => 800 + (bucket % 1_000) as i64,
    21 => 600 + (bucket % 500) as i64,
    33 => (bucket % 10) as i64,
    37 => {
      if row == 0 {
        -1
      } else {
        6
      }
    }
    38 => bucket as i64,
    40 => bucket as i64,
    42 => 320 + (bucket % 1_000) as i64,
    43 => 200 + (bucket % 800) as i64,
    44 => (bucket % 13) as i64 - 6,
    52 => 1,
    62 => (bucket % 2) as i64,
    102 => referer_hash(row),
    103 => url_hash(row),
    _ => ((bucket as i64) * 31 + (index as i64) * 7) % 1_000,
  }
}

/// `UserID` of `row`; the first row matches ClickBench Q20.
fn user_id(row: u64) -> i64 {
  if row == 0 {
    435_090_932_899_640_449
  } else {
    1_000_000 + bucket(row) as i64
  }
}

/// `RefererHash` of `row`; the first row matches ClickBench Q41.
fn referer_hash(row: u64) -> i64 {
  if row.is_multiple_of(1_000) {
    3_594_120_000_172_545_465
  } else {
    1_000 + bucket(row) as i64
  }
}

/// `URLHash` of `row`; the second row matches ClickBench Q42.
fn url_hash(row: u64) -> i64 {
  if row % 1_000 == 1 {
    2_868_770_270_353_813_622
  } else {
    (bucket(row) as i64) * 17 + 3
  }
}

/// Text literal of `index` in `row`.
fn text_value(row: u64, index: usize) -> String {
  let bucket = bucket(row);
  match index {
    2 => {
      if bucket.is_multiple_of(2) {
        format!("Google Search {bucket}")
      } else {
        format!("Page title {bucket}")
      }
    }
    13 => {
      if bucket.is_multiple_of(2) {
        format!("https://example.com/google/{bucket}")
      } else {
        format!("https://www.google.com/search?q={bucket}")
      }
    }
    14 => format!("https://ref.example.com/{bucket}"),
    29 => String::from("0"),
    34 => format!("model {bucket}"),
    39 => format!("phrase {bucket}"),
    _ => String::from("x"),
  }
}

/// Chunk count needed to seed `row_cnt` rows with `chunk_row_cnt` per statement.
///
/// # Errors
///
/// Returns an input error when either size is zero.
pub fn chunk_cnt(row_cnt: u64, chunk_row_cnt: u64) -> Result<u64> {
  if row_cnt == 0 || chunk_row_cnt == 0 {
    return Err(Error::Input(String::from(
      "row_cnt and chunk_row_cnt must be positive",
    )));
  }
  Ok(row_cnt.div_ceil(chunk_row_cnt))
}
