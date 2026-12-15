//! Raw-cell and column-type diagnostics for mismatched `ClickBench` results.
//!
//! Only the first [`DIAG_ROW_CNT`] rows of each failed query are kept, so a
//! full run pays a bounded cost while still recording per-column raw wire
//! bytes, decoded server types and canonical checksum encodings.

use sonic_rs::{Array, Object, Value};

use crate::{
  clickbench::{
    checksum::{canonical_cell_display, hex_lower},
    client::{ColumnDesc, QueryOut},
  },
  target::Target,
};

/// Maximum rows captured per target for one failed query.
pub const DIAG_ROW_CNT: usize = 10;

/// One result-set column recorded in a diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnDiag {
  /// Column name as reported by the server.
  pub name: String,
  /// Wire type code: PostgreSQL OID or MySQL protocol type byte.
  pub type_code: u32,
  /// Engine-specific human-readable type label.
  pub type_name: String,
}

impl From<&ColumnDesc> for ColumnDiag {
  fn from(desc: &ColumnDesc) -> Self {
    Self {
      name: desc.name.clone(),
      type_code: desc.type_code,
      type_name: desc.type_name.clone(),
    }
  }
}

/// One raw result cell recorded in a diagnostic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CellDiag {
  /// Raw cell text decoded lossily as UTF-8; `None` is SQL NULL.
  pub raw: Option<String>,
  /// Lowercase hexadecimal of the exact raw wire bytes.
  pub raw_hex: String,
  /// Human-readable canonical checksum encoding.
  pub canonical: String,
}

impl CellDiag {
  /// Captures one raw wire cell.
  #[must_use]
  pub fn from_cell(cell: Option<&[u8]>) -> Self {
    let raw = cell.map(|bytes| String::from_utf8_lossy(bytes).into_owned());
    let raw_hex = cell.map_or_else(String::new, hex_lower);
    let canonical = canonical_cell_display(cell);
    Self {
      raw,
      raw_hex,
      canonical,
    }
  }

  /// Builds the JSON object of one cell.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    if let Some(raw) = &self.raw {
      obj.insert("raw", raw.as_str());
    } else {
      obj.insert("raw", Value::new_null());
    }
    obj.insert("raw_hex", self.raw_hex.as_str());
    obj.insert("canonical", self.canonical.as_str());
    obj.into_value()
  }
}

/// Result columns and the first rows of one cold execution.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResultDiag {
  /// Column descriptors in wire order.
  pub column_li: Vec<ColumnDiag>,
  /// First [`DIAG_ROW_CNT`] rows in wire order.
  pub row_li: Vec<Vec<CellDiag>>,
}

impl ResultDiag {
  /// Captures the columns and bounded row prefix of one result set.
  #[must_use]
  pub fn from_query(out: &QueryOut) -> Self {
    let column_li = out.column_li.iter().map(ColumnDiag::from).collect();
    let row_li = out
      .row_li
      .iter()
      .take(DIAG_ROW_CNT)
      .map(|row| {
        row
          .iter()
          .map(|cell| CellDiag::from_cell(cell.as_deref()))
          .collect()
      })
      .collect();
    Self { column_li, row_li }
  }
}

/// Diagnostics of one target for a failed query.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TargetDiag {
  /// Failed endpoint.
  pub target: Target,
  /// Total rows returned by the cold execution.
  pub row_cnt: u64,
  /// Checksum of the cold execution.
  pub checksum: String,
  /// Column descriptors in wire order.
  pub column_li: Vec<ColumnDiag>,
  /// First [`DIAG_ROW_CNT`] rows in wire order.
  pub row_li: Vec<Vec<CellDiag>>,
}

impl TargetDiag {
  /// Builds a target diagnostic from one captured result.
  #[must_use]
  pub fn new(target: Target, row_cnt: u64, checksum: String, result: &ResultDiag) -> Self {
    Self {
      target,
      row_cnt,
      checksum,
      column_li: result.column_li.clone(),
      row_li: result.row_li.clone(),
    }
  }

  /// Builds the JSON object of one target diagnostic.
  fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("target", self.target.name());
    obj.insert("row_cnt", self.row_cnt);
    obj.insert("checksum", self.checksum.as_str());
    let mut column_li = Array::new();
    for column in &self.column_li {
      let mut col = Object::new();
      col.insert("name", column.name.as_str());
      col.insert("type_code", u64::from(column.type_code));
      col.insert("type_name", column.type_name.as_str());
      column_li.push(col);
    }
    obj.insert("column_li", column_li);
    obj.insert("row_li", row_value_li(&self.row_li));
    obj.into_value()
  }

  /// Renders the Markdown section of one target diagnostic.
  fn to_markdown(&self) -> String {
    let mut out = format!(
      "#### {} ({} rows, checksum `{}`)\n\n",
      self.target.name(),
      self.row_cnt,
      self.checksum
    );
    if self.column_li.is_empty() {
      out.push_str("- columns: none reported\n\n");
    } else {
      let column_text = self
        .column_li
        .iter()
        .enumerate()
        .map(|(index, column)| {
          format!(
            "`{index}:{} {} ({})`",
            escape_md(&column.name),
            escape_md(&column.type_name),
            column.type_code
          )
        })
        .collect::<Vec<_>>()
        .join(", ");
      out.push_str(&format!("- columns: {column_text}\n\n"));
    }
    if self.row_li.is_empty() {
      out.push_str("No rows returned.\n\n");
      return out;
    }
    out.push_str("| row | col | raw | canonical | raw_hex |\n|---:|---:|---|---|---|\n");
    for (row_index, row) in self.row_li.iter().enumerate() {
      for (column_index, cell) in row.iter().enumerate() {
        let raw = cell.raw.as_deref().map_or_else(
          || String::from("NULL"),
          |text| format!("`{}`", escape_md(text)),
        );
        out.push_str(&format!(
          "| {row_index} | {column_index} | {raw} | `{}` | `{}` |\n",
          escape_md(&cell.canonical),
          cell.raw_hex
        ));
      }
    }
    out.push('\n');
    out
  }
}

/// Diagnostics of one failed query across both targets.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryDiag {
  /// One-based query number.
  pub query_index: u8,
  /// AnyDB endpoint diagnostic.
  pub anydb: TargetDiag,
  /// TiDB endpoint diagnostic.
  pub tidb: TargetDiag,
}

impl QueryDiag {
  /// Builds the JSON object of one query diagnostic.
  pub(crate) fn to_value(&self) -> Value {
    let mut obj = Object::new();
    obj.insert("query_index", u64::from(self.query_index));
    obj.insert("anydb", self.anydb.to_value());
    obj.insert("tidb", self.tidb.to_value());
    obj.into_value()
  }

  /// Renders the Markdown section of one query diagnostic.
  pub(crate) fn to_markdown(&self) -> String {
    let mut out = format!("### Q{}\n\n", self.query_index);
    out.push_str(&self.anydb.to_markdown());
    out.push_str(&self.tidb.to_markdown());
    out
  }
}

/// Builds the JSON array of diagnostic rows.
fn row_value_li(row_li: &[Vec<CellDiag>]) -> Value {
  let mut out = Array::new();
  for row in row_li {
    let mut cells = Array::new();
    for cell in row {
      cells.push(cell.to_value());
    }
    out.push(cells);
  }
  out.into_value()
}

/// Escapes one Markdown table cell.
fn escape_md(text: &str) -> String {
  text
    .replace('\\', "\\\\")
    .replace('|', "\\|")
    .replace('\n', "\\n")
    .replace('\r', "\\r")
}
